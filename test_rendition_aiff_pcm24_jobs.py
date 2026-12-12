"""V6 HTTP and Celery boundaries with controlled state and transfers."""

import base64
from dataclasses import replace
import hashlib
import json

import pytest
from fastapi.testclient import TestClient

from src import rendition_jobs as jobs
from src import rendition_models as models
from src import rendition_service
from src.audio_transfer import TransferResult
from src.env import Settings, settings
from src.main import app
from test_fixture_paths import CONTRACTS
from test_rendition_aiff_pcm24 import payload
from test_rendition_jobs import harness, iso, signed


@pytest.fixture
def admitted_request(harness, monkeypatch):
    template = payload("enqueue")["identity"]
    harness.identity.update(protocolVersion="6", profile=template["profile"], source=template["source"])
    monkeypatch.setattr(settings, "renditions_enabled", True)
    monkeypatch.setattr(settings, "renditions_aiff_enabled", False)
    monkeypatch.setattr(settings, "renditions_aiff_pcm24_enabled", True)
    return harness.enqueue


def accept(harness, request):
    result = jobs.accept_rendition(*signed(harness, request), runtime=harness.runtime,
                                   enabled=True, aiff_pcm24_enabled=True)
    assert result == {"kind": "rendition", "jobId": harness.identity["jobId"], "status": "accepted"}
    return result["jobId"]


def test_pcm24_aiff_settings_use_a_separate_default_off_environment_flag(monkeypatch):
    monkeypatch.setenv("RENDITIONS_AIFF_ENABLED", "true")
    monkeypatch.delenv("RENDITIONS_AIFF_PCM24_ENABLED", raising=False)
    assert Settings(_env_file=None).renditions_aiff_pcm24_enabled is False
    monkeypatch.setenv("RENDITIONS_AIFF_PCM24_ENABLED", "true")
    assert Settings(_env_file=None).renditions_aiff_pcm24_enabled is True


def test_pcm24_aiff_http_requires_own_flag_and_allows_cancel_after_disablement(harness, admitted_request, monkeypatch):
    monkeypatch.setattr(rendition_service, "rendition_runtime", lambda: harness.runtime)
    with TestClient(app) as client:
        def post(path, request):
            raw, signature, timestamp = signed(harness, request)
            return client.post(path, content=raw, headers={"X-Signature": signature, "X-Timestamp": timestamp})

        monkeypatch.setattr(settings, "renditions_aiff_enabled", True)
        monkeypatch.setattr(settings, "renditions_aiff_pcm24_enabled", False)
        refused = post("/renditions", admitted_request)
        assert refused.status_code == 503
        assert refused.json()["code"] == "RENDITION_SERVICE_UNAVAILABLE"
        assert not harness.db.store.rows and not harness.queued

        monkeypatch.setattr(settings, "renditions_aiff_pcm24_enabled", True)
        monkeypatch.setattr(settings, "renditions_enabled", False)
        assert post("/renditions", admitted_request).status_code == 503
        monkeypatch.setattr(settings, "renditions_enabled", True)
        monkeypatch.setattr(settings, "renditions_aiff_enabled", False)
        response = post("/renditions", admitted_request)
        assert response.status_code == 202
        job_id = response.json()["jobId"]
        assert harness.queued == [job_id]

        monkeypatch.setattr(settings, "renditions_aiff_pcm24_enabled", False)
        monkeypatch.setattr(settings, "renditions_enabled", False)
        canceled = post(f"/renditions/{job_id}/cancel", {"action": "cancel", "identity": harness.identity})
        assert canceled.status_code == 200 and canceled.json()["status"] == "canceled"
    assert harness.db.store.load(job_id)["status"] == "canceled"
    assert not list(harness.runtime.work_root.iterdir())


def test_pcm24_aiff_installed_manifest_and_schema_match_canonical_bytes():
    assert models.V6_SCHEMA_PATH.read_bytes() == (CONTRACTS / "openapi/rendition-protocol-v6.schema.json").read_bytes()
    assert models.V6_MANIFEST_PATH.read_bytes() == (CONTRACTS / "docs/releases/RND-6-v1.manifest.json").read_bytes()
    models.verify_aiff_release("6")


@pytest.mark.parametrize("artifact", ["V6_SCHEMA_PATH", "V6_MANIFEST_PATH"])
@pytest.mark.parametrize("fault", ["changed", "missing", "symlink", "directory"])
def test_pcm24_aiff_rechecks_both_installed_pins_after_caching(harness, admitted_request, monkeypatch, tmp_path, artifact, fault):
    models.validate_identity(harness.identity)
    actual = getattr(models, artifact)
    candidate = tmp_path / "changed"
    if fault == "changed":
        candidate.write_bytes(actual.read_bytes() + b" ")
    elif fault == "symlink":
        candidate.symlink_to(actual)
    elif fault == "directory":
        candidate.mkdir()
    monkeypatch.setattr(models, artifact, candidate)
    raw, signature, timestamp = signed(harness, admitted_request)
    with pytest.raises(jobs.RenditionJobError) as unauthenticated:
        jobs.accept_rendition(raw, "sha256=wrong", timestamp, runtime=harness.runtime, enabled=True, aiff_pcm24_enabled=True)
    assert unauthenticated.value.code == "RENDITION_SIGNATURE_INVALID"
    with pytest.raises(jobs.RenditionJobError) as unavailable:
        jobs.accept_rendition(raw, signature, timestamp, runtime=harness.runtime, enabled=True, aiff_pcm24_enabled=True)
    assert unavailable.value.code == "RENDITION_SERVICE_UNAVAILABLE"
    assert not harness.db.store.rows and not harness.queued


@pytest.mark.parametrize("field", ["protocol", "source-origin", "output-origin", "callback-path", "deadline", "allocation", "grant-window"])
def test_pcm24_aiff_authentic_invalid_admission_has_no_durable_work(harness, admitted_request, field):
    identity = admitted_request["identity"]
    if field == "protocol":
        identity["protocolVersion"] = "7"
    elif field == "source-origin":
        admitted_request["grants"]["source"]["url"] = "https://foreign.example.test/object.aiff"
    elif field == "output-origin":
        admitted_request["grants"]["output"]["url"] = "https://foreign.example.test/object.flac"
    elif field == "callback-path":
        identity["callbackUrl"] = "https://api.example.test/webhooks/foreign"
    elif field == "deadline":
        identity["deadlineAt"] = iso(models.timestamp_ms(identity["deadlineAt"]) + 1)
    elif field == "allocation":
        identity["output"]["fileKey"] = "detached/../foreign.flac"
    elif field == "grant-window":
        admitted_request["grants"]["output"]["expiresAt"] = identity["deadlineAt"]
    with pytest.raises(jobs.RenditionJobError) as refused:
        jobs.accept_rendition(*signed(harness, admitted_request), runtime=harness.runtime,
                              enabled=True, aiff_enabled=True, aiff_pcm24_enabled=True)
    assert refused.value.code == "RENDITION_PAYLOAD_INVALID"
    assert not harness.db.store.rows and not harness.queued


@pytest.mark.parametrize("disabled", ["renditions_aiff_pcm24_enabled", "renditions_enabled"])
def test_pcm24_aiff_accepted_queue_disablement_preserves_execution_expiry(harness, admitted_request, monkeypatch, disabled):
    job_id = accept(harness, admitted_request)
    fresh = replace(harness.runtime)
    monkeypatch.setattr(rendition_service, "rendition_runtime", lambda: fresh)
    monkeypatch.setattr(settings, disabled, False)
    rendition_service.execute_task.run(job_id)
    row = fresh.store.load(job_id)
    assert row["status"] == "queued" and row["executionAttempts"] == 0
    assert row["identity"] == harness.identity
    assert harness.counts == {"encode": 0, "upload": 0, "download": 0}
    assert not harness.posts and not harness.callbacks and not harness.db.leases
    assert not list(fresh.work_root.iterdir())

    harness.clock[0] = models.timestamp_ms(harness.identity["deadlineAt"]) / 1000
    jobs.recover_renditions(runtime=fresh)
    row = fresh.store.load(job_id)
    assert row["status"] == "canceled" and row["stopCode"] == "RENDITION_EXPIRED"
    assert row["identity"] == harness.identity and row["executionAttempts"] == 0


@pytest.mark.parametrize("outcome", ["completed", "failed"])
@pytest.mark.parametrize("disabled", ["renditions_aiff_pcm24_enabled", "renditions_enabled"])
def test_pcm24_aiff_disabled_delivery_preserves_success_and_allows_failure_cleanup(harness, admitted_request, monkeypatch, outcome, disabled):
    job_id = accept(harness, admitted_request)
    now = int(harness.clock[0] * 1000)
    terminal = payload(outcome)
    terminal.update(identity=harness.identity, finishedAt=iso(now), processingTimeMs=0)
    if outcome == "completed":
        terminal["output"].update(allocationId=harness.identity["output"]["id"], fileKey=harness.identity["output"]["fileKey"])
    raw = models.wire_bytes(models.validate_model("RenditionCallback", terminal))
    sha = hashlib.sha256(raw).hexdigest()
    end = now + 120000
    harness.db.store.rows[job_id].update(status="callback_pending", terminalBodyBase64=base64.b64encode(raw).decode(),
        terminalSha256=sha, deliveryDeadlineMs=end, nextCallbackAtMs=now)
    monkeypatch.setattr(rendition_service, "rendition_runtime", lambda: replace(harness.runtime))
    monkeypatch.setattr(settings, disabled, False)
    rendition_service.callback_task.run(job_id)
    row = harness.db.store.load(job_id)
    assert row["terminalSha256"] == sha and base64.b64decode(row["terminalBodyBase64"]) == raw
    assert row["deliveryDeadlineMs"] == end and not harness.db.leases
    if outcome == "failed":
        assert row["status"] == "failed" and row["delivered"] and row["callbackAttempts"] == 1
        assert [body for _, body in harness.posts] == [raw]
    else:
        assert row["status"] == "callback_pending" and row["callbackAttempts"] == 0 and not harness.posts
        harness.clock[0] = end / 1000
        jobs.recover_renditions(runtime=harness.runtime)
        row = harness.db.store.load(job_id)
        assert row["status"] == "delivery_exhausted" and not harness.posts
        assert row["deliveryDeadlineMs"] == end and base64.b64decode(row["terminalBodyBase64"]) == raw
    assert not list(harness.runtime.work_root.iterdir())


@pytest.mark.parametrize("fault", [None, "refresh-identity", "refresh-output-origin", "heartbeat-deadline"])
def test_pcm24_aiff_controls_bind_exact_accepted_identity_and_retry_callback_bytes(harness, admitted_request, monkeypatch, fault):
    job_id = accept(harness, admitted_request)
    # Exercise the real state transitions and protocol. The stand-ins below
    # represent only the remote controls and downloaded bytes/codec.
    controlled_post, controlled_encode, controlled_upload = harness.runtime.post, harness.runtime.encode, harness.runtime.upload

    def post(url, body, **options):
        response = controlled_post(url, body, **options)
        value = json.loads(response.body) if response.status_code == 200 else {}
        if fault == "refresh-identity" and value.get("action") == "refresh":
            value["identity"]["output"]["id"] = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
        elif fault == "refresh-output-origin" and value.get("action") == "refresh":
            value["grants"]["output"]["url"] = "https://foreign.example.test/object.flac"
        elif fault == "heartbeat-deadline" and value.get("action") == "heartbeat":
            value["deadlineAt"] = iso(models.timestamp_ms(value["deadlineAt"]) + 1)
        else:
            return response
        return TransferResult(200, models.wire_bytes(value))

    def download(url, path, *, context, max_bytes):
        assert url == admitted_request["grants"]["source"]["url"]
        assert path.name == "source.aiff" and context.work_directory == path.parent
        assert max_bytes == harness.identity["source"]["sizeBytes"]
        harness.counts["download"] += 1
        path.touch(mode=0o600)
        return TransferResult(200, size_bytes=max_bytes, checksum_sha256=harness.identity["source"]["checksumSha256"])

    def encode(identity, source_path, destination, **options):
        assert identity == harness.identity and source_path.is_file()
        result = controlled_encode(identity, source_path, destination, **options)
        result.metadata["bitDepth"] = 24
        return result

    def upload(url, path, *, content_type, max_bytes, **options):
        assert url == admitted_request["grants"]["output"]["url"]
        assert path.name == "output.flac" and content_type == "audio/flac"
        assert max_bytes == harness.identity["output"]["maxSizeBytes"]
        return controlled_upload(url, path, **options)

    runtime = replace(harness.runtime, post=post, download=download, encode=encode, upload=upload)
    monkeypatch.setattr(rendition_service, "rendition_runtime", lambda: runtime)
    rendition_service.execute_task.run(job_id)
    row = runtime.store.load(job_id)
    if fault:
        assert row["status"] == "canceled" and not harness.callbacks
        assert harness.counts == {"encode": 0, "upload": 0, "download": 0}
    else:
        assert row["status"] == "callback_pending" and row["executionAttempts"] == 1
        assert harness.counts == {"encode": 1, "upload": 1, "download": 1}
        raw = base64.b64decode(row["terminalBodyBase64"])
        terminal = models.parse_model("RenditionCallback", raw)
        assert terminal["identity"] == harness.identity and terminal["status"] == "completed"
        assert terminal["output"]["allocationId"] == harness.identity["output"]["id"]
        assert [json.loads(body)["phase"] for _, body in harness.posts if json.loads(body)["action"] == "heartbeat"] == [
            "downloading", "encoding", "uploading",
        ]
        rendition_service.execute_task.run(job_id)
        assert harness.counts == {"encode": 1, "upload": 1, "download": 1}
        harness.fail_callback.append(TransferResult(503, b"{}"))
        rendition_service.callback_task.run(job_id)
        assert runtime.store.load(job_id)["callbackAttempts"] == 1
        harness.clock[0] += 1.1
        rendition_service.callback_task.run(job_id)
        completed = runtime.store.load(job_id)
        assert completed["status"] == "completed" and completed["callbackAttempts"] == 2
        assert [body for _, body in harness.posts if json.loads(body)["action"] == "callback"] == [raw, raw]
    assert not harness.db.leases and not list(runtime.work_root.iterdir())
