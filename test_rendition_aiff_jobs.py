"""RND-5 admission/control through real handlers, with controlled state only."""

import copy
import base64
import hashlib
from dataclasses import replace

import pytest

from src import rendition_jobs as jobs
from src import rendition_models as models
from src.env import settings
from test_rendition_aiff import vector
from test_rendition_jobs import harness, signed


def select_aiff(harness):
    template = vector("enqueue")["payload"]["identity"]
    harness.identity.update(protocolVersion="5", profile=template["profile"], source=template["source"])
    return harness.enqueue


def test_aiff_requires_its_own_explicit_gate_before_any_durable_work(harness):
    request = select_aiff(harness)
    with pytest.raises(jobs.RenditionJobError) as refused:
        jobs.accept_rendition(*signed(harness, request), runtime=harness.runtime, enabled=True)
    assert refused.value.status_code == 503
    assert not harness.db.store.rows and not harness.queued
    with pytest.raises(jobs.RenditionJobError) as overall_off:
        jobs.accept_rendition(*signed(harness, request), runtime=harness.runtime, aiff_enabled=True)
    assert overall_off.value.status_code == 503
    accepted = jobs.accept_rendition(*signed(harness, request), runtime=harness.runtime, enabled=True, aiff_enabled=True)
    assert accepted == {"kind": "rendition", "jobId": harness.identity["jobId"], "status": "accepted"}
    assert len(harness.db.store.rows) == 1
    assert harness.db.store.load(accepted["jobId"])["identity"]["source"]["mimeType"] == "audio/aiff"
    assert not list(harness.runtime.work_root.iterdir())


def test_aiff_cancel_before_enqueue_is_durable_while_processing_is_disabled(harness):
    request = select_aiff(harness)
    identity = request["identity"]
    response = jobs.cancel_rendition(*signed(harness, {"action": "cancel", "identity": identity}),
                                    path_job_id=identity["jobId"], runtime=harness.runtime)
    assert response["status"] == "canceled"
    with pytest.raises(jobs.RenditionJobError) as refused:
        jobs.accept_rendition(*signed(harness, request), runtime=harness.runtime, enabled=True, aiff_enabled=True)
    assert refused.value.code == "RENDITION_CANCELED"
    assert harness.db.store.load(identity["jobId"])["status"] == "canceled"
    assert not harness.queued and not list(harness.runtime.work_root.iterdir())


def test_aiff_expired_queued_execution_cannot_consume_work_or_extend_its_deadline(harness):
    request = select_aiff(harness)
    job_id = jobs.accept_rendition(*signed(harness, request), runtime=harness.runtime, enabled=True, aiff_enabled=True)["jobId"]
    harness.clock[0] = models.timestamp_ms(harness.identity["deadlineAt"]) / 1000 + 0.001
    jobs.execute_rendition(job_id, runtime=harness.runtime)
    row = harness.db.store.load(job_id)
    assert row["status"] == "canceled" and row["stopCode"] == "RENDITION_EXPIRED"
    assert row["executionAttempts"] == 0
    assert harness.counts == {"encode": 0, "upload": 0, "download": 0}
    assert not harness.db.leases and not list(harness.runtime.work_root.iterdir())


@pytest.mark.parametrize("artifact", ["V5_SCHEMA_PATH", "V5_MANIFEST_PATH"])
@pytest.mark.parametrize("fault", ["corrupt", "missing", "symlink", "directory"])
def test_aiff_installed_release_is_reverified_after_schema_was_cached(harness, tmp_path, monkeypatch, artifact, fault):
    request = select_aiff(harness)
    models.validate_identity(request["identity"])
    original = getattr(models, artifact)
    replacement = tmp_path / "changed-release"
    if fault == "corrupt": replacement.write_bytes(original.read_bytes() + b" ")
    elif fault == "symlink": replacement.symlink_to(original)
    elif fault == "directory": replacement.mkdir()
    monkeypatch.setattr(models, artifact, replacement)
    try:
        with pytest.raises(jobs.RenditionJobError) as refused:
            jobs.accept_rendition(*signed(harness, request), runtime=harness.runtime, enabled=True, aiff_enabled=True)
        assert refused.value.code == "RENDITION_SERVICE_UNAVAILABLE"
        assert refused.value.status_code == 503
        assert not harness.db.store.rows and not harness.queued
    finally:
        models._definitions.cache_clear()


def test_aiff_authentication_precedes_unavailable_installed_release(harness, tmp_path, monkeypatch):
    request = select_aiff(harness)
    monkeypatch.setattr(models, "V5_SCHEMA_PATH", tmp_path / "missing-release")
    models._definitions.cache_clear()
    raw, signature, timestamp = signed(harness, request)
    try:
        with pytest.raises(jobs.RenditionJobError) as unauthenticated:
            jobs.accept_rendition(raw, "sha256=wrong", timestamp, runtime=harness.runtime, enabled=True, aiff_enabled=True)
        assert unauthenticated.value.status_code == 401
        with pytest.raises(jobs.RenditionJobError) as unavailable:
            jobs.accept_rendition(raw, signature, timestamp, runtime=harness.runtime, enabled=True, aiff_enabled=True)
        assert unavailable.value.status_code == 503
        assert not harness.db.store.rows and not harness.queued
    finally:
        models._definitions.cache_clear()


def test_aiff_actual_http_flag_and_cancel_survive_profile_disablement(harness, monkeypatch):
    from fastapi.testclient import TestClient
    from src.main import app
    from src import rendition_service

    request = select_aiff(harness)
    monkeypatch.setattr(settings, "renditions_enabled", True)
    monkeypatch.setattr(settings, "renditions_aiff_enabled", False)
    monkeypatch.setattr(rendition_service, "rendition_runtime", lambda: harness.runtime)
    client = TestClient(app)
    def post(path, payload):
        raw, signature, timestamp = signed(harness, payload)
        return client.post(path, content=raw, headers={"X-Signature": signature, "X-Timestamp": timestamp})
    assert post("/renditions", request).status_code == 503
    assert not harness.db.store.rows
    monkeypatch.setattr(settings, "renditions_aiff_enabled", True)
    assert post("/renditions", request).status_code == 202
    monkeypatch.setattr(settings, "renditions_aiff_enabled", False)
    monkeypatch.setattr(settings, "renditions_enabled", False)
    canceled = post(f"/renditions/{harness.identity['jobId']}/cancel", {"action": "cancel", "identity": copy.deepcopy(harness.identity)})
    assert canceled.status_code == 200
    assert canceled.json()["status"] == "canceled"
    assert not list(harness.runtime.work_root.iterdir())


@pytest.mark.parametrize("disabled", ["renditions_enabled", "renditions_aiff_enabled"])
def test_aiff_recreated_celery_worker_refuses_accepted_work_before_io(harness, monkeypatch, disabled):
    from src import rendition_service
    request = select_aiff(harness)
    monkeypatch.setattr(settings, "renditions_enabled", True)
    monkeypatch.setattr(settings, "renditions_aiff_enabled", True)
    job_id = jobs.accept_rendition(*signed(harness, request), runtime=harness.runtime,
                                  enabled=True, aiff_enabled=True)["jobId"]
    # A newly constructed execution runtime reads the same durable namespace.
    fresh = replace(harness.runtime)
    monkeypatch.setattr(rendition_service, "rendition_runtime", lambda: fresh)
    monkeypatch.setattr(settings, disabled, False)
    rendition_service.execute_task.run(job_id)
    assert harness.counts == {"encode": 0, "upload": 0, "download": 0}
    assert not harness.posts and not harness.callbacks and not harness.db.leases
    row = fresh.store.load(job_id)
    assert row["status"] == "queued" and row["executionAttempts"] == 0
    assert row["identity"] == harness.identity
    assert not list(fresh.work_root.iterdir())
    # Disablement never creates a new execution window or prevents expiry.
    harness.clock[0] = models.timestamp_ms(harness.identity["deadlineAt"]) / 1000 + .001
    jobs.recover_renditions(runtime=fresh)
    row = fresh.store.load(job_id)
    assert row["status"] == "canceled" and row["stopCode"] == "RENDITION_EXPIRED"
    assert row["identity"] == harness.identity and row["executionAttempts"] == 0
    assert not harness.posts and not harness.db.leases


@pytest.mark.parametrize("disabled", ["renditions_enabled", "renditions_aiff_enabled"])
@pytest.mark.parametrize("outcome", ["completed", "failed"])
def test_aiff_disabled_callback_worker_preserves_success_bytes_and_allows_failure_cleanup(harness, monkeypatch, disabled, outcome):
    from src import rendition_service
    from test_rendition_jobs import iso
    request = select_aiff(harness)
    monkeypatch.setattr(settings, "renditions_enabled", True)
    monkeypatch.setattr(settings, "renditions_aiff_enabled", True)
    job_id = jobs.accept_rendition(*signed(harness, request), runtime=harness.runtime,
                                  enabled=True, aiff_enabled=True)["jobId"]
    payload = vector(outcome)["payload"]
    payload["identity"] = copy.deepcopy(harness.identity)
    payload["finishedAt"] = iso(int(harness.clock[0] * 1000))
    payload["processingTimeMs"] = 0
    if outcome == "completed":
        payload["output"]["allocationId"] = harness.identity["output"]["id"]
        payload["output"]["fileKey"] = harness.identity["output"]["fileKey"]
    models.validate_model("RenditionCallback", payload, protocol_version="5")
    raw = models.wire_bytes(payload)
    deadline = min(models.timestamp_ms(harness.identity["deliveryDeadlineAt"]),
                   int(harness.clock[0] * 1000) + harness.identity["policy"]["callbackPostFinishHorizonMs"])
    harness.db.store.rows[job_id].update(status="callback_pending", terminalBodyBase64=base64.b64encode(raw).decode(),
        terminalSha256=hashlib.sha256(raw).hexdigest(), deliveryDeadlineMs=deadline, nextCallbackAtMs=int(harness.clock[0] * 1000))
    fresh = replace(harness.runtime)
    monkeypatch.setattr(rendition_service, "rendition_runtime", lambda: fresh)
    monkeypatch.setattr(settings, disabled, False)
    rendition_service.callback_task.run(job_id)
    row = fresh.store.load(job_id)
    assert base64.b64decode(row["terminalBodyBase64"]) == raw and row["terminalSha256"] == hashlib.sha256(raw).hexdigest()
    assert row["deliveryDeadlineMs"] == deadline and not harness.db.leases
    if outcome == "failed":
        assert row["status"] == "failed" and row["delivered"] is True and row["callbackAttempts"] == 1
        assert [body for _, body in harness.posts] == [raw]
    else:
        assert not harness.posts and row["callbackAttempts"] == 0 and row.get("delivered") is not True
        assert row["status"] == "callback_pending"
        harness.clock[0] = deadline / 1000 + .001
        jobs.recover_renditions(runtime=fresh)
        row = fresh.store.load(job_id)
        assert row["status"] == "delivery_exhausted" and row["deliveryDeadlineMs"] == deadline
        assert base64.b64decode(row["terminalBodyBase64"]) == raw and not harness.posts
    assert harness.counts == {"encode": 0, "upload": 0, "download": 0} and not list(fresh.work_root.iterdir())
