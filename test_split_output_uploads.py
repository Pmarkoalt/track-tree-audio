"""Split PUT acknowledgements with real worker/state/WAV and controlled HTTP only."""

from copy import deepcopy
import hashlib
import io

import pytest
import requests

from src import demucs_runner as runner
from test_split_execution_fencing import execution  # noqa: F401


class UnreadBody(io.BytesIO):
    """An arbitrary response body must be closed without buffering or parsing."""

    def read(self, *_args, **_kwargs):
        pytest.fail("split output PUT must not consume the response body")

    def stream(self, *_args, **_kwargs):
        pytest.fail("split output PUT must not stream the response body")

    def release_conn(self):
        pass


def upload_response(status):
    response = requests.Response()
    response.status_code = status
    response.url = "https://media.example.test/output.wav?grant=test"
    response.headers["Location"] = "https://unapproved.example.test/redirect"
    response.raw = UnreadBody(b"arbitrary provider body")
    return response


@pytest.mark.parametrize("status", [100, 202, 205, 206, 301, 302, 303, 304, 307, 308,
                                  400, 403, 404, 409, 500])
def test_unacknowledged_upload_never_publishes_completed_output(execution, monkeypatch, status):
    response = upload_response(status)
    uploads = []

    def upload(*_args, **kwargs):
        uploads.append(kwargs["data"])
        return response

    monkeypatch.setattr(runner.requests, "put", upload)
    runner.process_audio_split.run(execution.job_id)
    terminal = execution.store.load(execution.job_id)
    assert terminal["status"] == "callback_pending"
    assert terminal["callback"]["status"] == "failed"
    assert terminal["callback"]["stems"] == []
    assert "provider" not in terminal["callback"]["error"]
    assert "grant=" not in terminal["callback"]["error"]
    assert response.raw.closed
    assert uploads[0].closed
    assert len(execution.scheduled) == 1

    # Redelivery is callback-only; a rejected PUT must not restart inference.
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id) == terminal
    assert len(uploads) == 1
    assert len(execution.inferences) == 1
    assert len(execution.scheduled) == 2


@pytest.mark.parametrize("status", [200, 201, 204])
def test_acknowledged_upload_preserves_exact_wav_metadata_and_closes_response(execution, monkeypatch, status):
    response = upload_response(status)
    sent = []

    def upload(url, **kwargs):
        sent.append((url, kwargs, kwargs["data"].read()))
        return response

    monkeypatch.setattr(runner.requests, "put", upload)
    runner.process_audio_split.run(execution.job_id)
    terminal = execution.store.load(execution.job_id)
    assert terminal["status"] == "callback_pending"
    assert terminal["callback"]["status"] == "completed"
    assert len(sent) == 1
    url, options, wav = sent[0]
    assert url == execution.request["outputs"][0]["uploadUrl"]
    assert options["headers"] == {"Content-Type": "audio/wav"}
    assert options["allow_redirects"] is False
    assert options.get("stream") is True
    assert options["timeout"] == (5, 120)
    assert wav == (b"RIFF4\x00\x00\x00WAVEfmt \x10\x00\x00\x00\x01\x00\x01\x00"
                   b"@\x1f\x00\x00\x80>\x00\x00\x02\x00\x10\x00data\x10\x00\x00\x00" + b"\x00" * 16)
    assert terminal["callback"]["stems"] == [{
        "type": "vocals", "fileKey": execution.request["outputs"][0]["fileKey"],
        "sizeBytes": 60, "durationMs": 1, "checksumSha256": hashlib.sha256(wav).hexdigest(),
    }]
    assert response.raw.closed
    assert options["data"].closed
    assert len(execution.scheduled) == 1


@pytest.mark.parametrize("status", [307, 500])
def test_later_rejected_upload_discards_prior_acknowledged_stem(execution, monkeypatch, status):
    row = execution.store.load(execution.job_id)
    request = deepcopy(row["request"])
    request["outputs"].append({**request["outputs"][0], "type": "drums",
                               "fileKey": "jobs/" + execution.job_id + "/drums.wav"})
    execution.request.update(request)
    execution.store.save(execution.job_id, {**row, "request": request})
    responses = [upload_response(201), upload_response(status)]
    remaining = iter(responses)
    monkeypatch.setattr(runner.requests, "put", lambda *_a, **_k: next(remaining))
    runner.process_audio_split.run(execution.job_id)
    terminal = execution.store.load(execution.job_id)
    assert terminal["status"] == "callback_pending"
    assert terminal["callback"]["status"] == "failed"
    assert terminal["callback"]["stems"] == []
    assert all(response.raw.closed for response in responses)
    assert len(execution.scheduled) == 1


@pytest.mark.parametrize("status", [200, 307, 500])
def test_upload_response_cannot_overwrite_successor_cancel(execution, monkeypatch, status):
    response = upload_response(status)
    successors = []

    def upload(*_args, **_kwargs):
        successors.append(execution.replace("canceled"))
        return response

    monkeypatch.setattr(runner.requests, "put", upload)
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id) == successors[0]
    assert execution.scheduled == []
    assert response.raw.closed


def test_canceled_response_processing_closes_response_without_callback(execution, monkeypatch):
    response = upload_response(200)

    def canceled():
        raise runner.JobCanceled()

    monkeypatch.setattr(response, "raise_for_status", canceled)
    monkeypatch.setattr(runner.requests, "put", lambda *_a, **_k: response)
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id)["status"] == "canceled"
    assert execution.scheduled == []
    assert response.raw.closed


@pytest.mark.parametrize("when", ["put", "response_close", "final_transition"])
def test_local_cancellation_during_successful_upload_never_publishes_completed(execution, monkeypatch, when):
    response = upload_response(200)
    events, sources = [], []
    original_infer = runner.infer_stems

    def infer(request, source, directory, canceled, **kwargs):
        events.append(canceled)
        return original_infer(request, source, directory, canceled, **kwargs)

    def upload(*_args, **kwargs):
        sources.append(kwargs["data"])
        if when == "put":
            events[0].set()
        return response

    original_close = response.close

    def close():
        original_close()
        if when == "response_close":
            events[0].set()

    original_transition = execution.store.transition

    def transition(*args, **kwargs):
        result = original_transition(*args, **kwargs)
        if when == "final_transition" and response.raw.closed:
            events[0].set()
        return result

    monkeypatch.setattr(runner, "infer_stems", infer)
    monkeypatch.setattr(runner.requests, "put", upload)
    monkeypatch.setattr(response, "close", close)
    # worker_store creates a fresh facade; retain this actual store so the
    # controlled final CAS boundary can signal local cancellation afterward.
    monkeypatch.setattr(runner.state, "worker_store", lambda _: execution.store)
    monkeypatch.setattr(execution.store, "transition", transition)
    runner.process_audio_split.run(execution.job_id)
    terminal = execution.store.load(execution.job_id)
    assert terminal["status"] == "canceled"
    assert "callback" not in terminal
    assert terminal["inferenceAttempts"] == 1
    assert execution.scheduled == []
    assert response.raw.closed
    assert sources[0].closed
