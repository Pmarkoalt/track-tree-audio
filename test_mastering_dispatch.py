from base64 import b64encode
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from uuid import uuid4

import pytest

from src import mastering_service as service, state
from src.audio_transfer import TransferError, TransferResult
from src.env import settings
from src.security import create_hmac_signature


class Store:
    def __init__(self):
        self.rows = {}

    def save_new(self, job_id, value, *, identity_hash, retention_seconds):
        if job_id in self.rows:
            if self.rows[job_id]["identityHash"] != identity_hash:
                raise state.StateConflict()
            return False, deepcopy(self.rows[job_id])
        self.rows[job_id] = {**deepcopy(value), "identityHash": identity_hash}
        return True, deepcopy(self.rows[job_id])

    def transition(self, job_id, *, expected_statuses, changes, retention_seconds):
        row = self.rows.get(job_id)
        if not row or row["status"] not in expected_statuses:
            raise state.StateConflict()
        row.update(changes)
        return deepcopy(row)


@pytest.fixture
def witness(tmp_path, monkeypatch):
    tmp_path.chmod(0o700)
    monkeypatch.setattr(settings, "demucssvc_token", "owned-mastering-test-token")
    now = 1_798_502_400.0
    iso = lambda seconds: datetime.fromtimestamp(seconds, timezone.utc).isoformat().replace("+00:00", "Z")
    job, version, dispatch, nonce = [str(uuid4()) for _ in range(4)]
    original = b"\0" * (48_000 * 6 * 8 + 44)
    output = b"\0" * (48_000 * 6 * 6 + 44)
    checksum = sha256(output).hexdigest()
    identity = {"id": job, "versionId": version, "profileRevision": 1, "sourceVersionRevision": 1}
    source = {
        "checksumSha256": sha256(original).hexdigest(), "mimeType": "audio/wav",
        "codec": "pcm_s32le", "bitDepth": 32, "channels": 2, "sampleRateHz": 48_000,
        "durationMs": 6_000, "sizeBytes": len(original),
    }
    rendered = {
        **identity, "kind": "mastering-audition-render-result-v1",
        "sourceChecksumSha256": source["checksumSha256"], "mode": "linear",
        "output": {"checksumSha256": checksum, "pcmChecksumSha256": sha256(output[44:]).hexdigest(),
                   "sizeBytes": len(output), "sampleCount": 48_000 * 6, "sampleRateHz": 48_000,
                   "bitDepth": 24, "mimeType": "audio/wav", "channels": 2,
                   "integratedLufs": -16, "truePeakDbtp": -1.5},
    }
    claim = {
        "kind": "mastering-audition-dispatch-v1", "dispatchId": dispatch,
        "claimedAt": iso(now), "deadlineAt": iso(now + 60),
        "render": {**identity, "kind": "mastering-audition-render-v1", "source": source},
    }
    actions = {"download": 0, "render": 0, "upload": 0, "callbacks": [], "runs": [], "deliveries": []}
    grant_headers = {
        "Content-Type": "audio/wav", "Content-Length": str(len(output)), "If-None-Match": "*",
        "x-amz-meta-mastering-audition-nonce": nonce, "x-amz-meta-mastering-audition-sha256": checksum,
        "x-amz-checksum-sha256": b64encode(bytes.fromhex(checksum)).decode("ascii"),
    }

    def post(url, body, *, context, destination_allowed):
        assert destination_allowed(url) and not destination_allowed("https://example.invalid")
        data = json.loads(body)
        reply = {"auditionId": job, "dispatchId": dispatch}
        match url.rsplit("/", 1)[-1]:
            case "source":
                assert data["kind"] == "mastering-audition-source-request-v1"
                reply |= {"kind": "mastering-audition-source-grant-v1",
                          "grant": {"method": "GET", "url": "https://media.example.test/source",
                                    "expiresAt": claim["deadlineAt"], "headers": {"If-Match": '"original"'}}}
            case "output":
                if actions.get("revoked"):
                    return TransferResult(409)
                assert data["completion"]["render"] == rendered
                reply |= {"kind": "mastering-audition-output-grant-v1",
                          "grant": {"method": "PUT", "url": "https://media.example.test/output",
                                    "expiresAt": claim["deadlineAt"], "headers": grant_headers}}
            case "complete":
                actions["callbacks"].append(body)
                if len(actions["callbacks"]) == 1:
                    return TransferResult(503)
                reply |= {"kind": "mastering-audition-dispatch-completed-v1", "status": "ready"}
            case _:
                pytest.fail("Unexpected mastering control path")
        return TransferResult(200, json.dumps(reply).encode())

    def download(url, target, *, context, max_bytes, expected_etag):
        assert url == "https://media.example.test/source" and max_bytes == len(original) and expected_etag == '"original"'
        actions["download"] += 1
        target.write_bytes(original)
        return TransferResult(200, size_bytes=len(original), checksum_sha256=source["checksumSha256"])

    def render(payload, directory, engine, *, deadline, canceled):
        actions["render"] += 1
        assert payload == claim["render"] and directory.joinpath("source.wav").read_bytes() == original
        directory.joinpath("audition.wav").write_bytes(output)
        return rendered

    def upload(url, file, *, conditional_headers, expected_checksum_sha256, **kwargs):
        actions["upload"] += 1
        assert url == "https://media.example.test/output"
        assert conditional_headers == grant_headers and sha256(file.read_bytes()).hexdigest() == expected_checksum_sha256
        raise TransferError("transfer_failed")

    runtime = service.MasteringRuntime(
        tmp_path, Path("/fixture/ffmpeg"), "https://api.example.test", Store(),
        actions["runs"].append, lambda job_id, delay: actions["deliveries"].append((job_id, delay)),
        render=render, post=post, download=download, upload=upload, clock=lambda: now,
    )
    return runtime, actions, claim, str(int(now))


def dispatch(runtime, claim, timestamp):
    raw = json.dumps(claim).encode()
    return service.accept_mastering(raw, "sha256=" + create_hmac_signature(raw, timestamp), timestamp, runtime)


def test_signed_claim_can_render_once_and_retry_only_its_readback(witness):
    runtime, actions, claim, timestamp = witness
    accepted = dispatch(runtime, claim, timestamp)
    assert dispatch(runtime, claim, timestamp) == accepted
    job = accepted["auditionId"]
    assert service.execute_mastering(job, runtime) == "callback_pending"
    assert service.execute_mastering(job, runtime) == "ignored"
    assert (actions["download"], actions["render"], actions["upload"]) == (1, 1, 1)
    assert service.deliver_mastering(job, runtime) == "callback_pending"
    assert actions["deliveries"] == [(job, 0), (job, 1)]
    assert service.deliver_mastering(job, runtime) == "completed"
    assert actions["callbacks"][0] == actions["callbacks"][1]
    assert list(runtime.work_root.iterdir()) == []


def test_revoked_output_control_cannot_write_or_schedule_completion(witness):
    runtime, actions, claim, timestamp = witness
    actions["revoked"] = True
    job = dispatch(runtime, claim, timestamp)["auditionId"]
    assert service.execute_mastering(job, runtime) == "failed"
    assert actions["upload"] == 0 and actions["deliveries"] == []
    assert list(runtime.work_root.iterdir()) == []


def test_registration_authenticates_before_parsing_and_refuses_changed_claim(witness):
    runtime, actions, claim, timestamp = witness
    with pytest.raises(service.MasteringDispatchError) as bad_signature:
        service.accept_mastering(b"invalid JSON", "", timestamp, runtime)
    assert bad_signature.value.status == 401 and actions["runs"] == []
    invalid = {**claim, "deadlineAt": claim["claimedAt"]}
    with pytest.raises(service.MasteringDispatchError) as invalid_deadline:
        dispatch(runtime, invalid, timestamp)
    assert invalid_deadline.value.status == 400 and actions["runs"] == []
    dispatch(runtime, claim, timestamp)
    with pytest.raises(service.MasteringDispatchError) as changed:
        dispatch(runtime, {**claim, "dispatchId": str(uuid4())}, timestamp)
    assert changed.value.status == 409
