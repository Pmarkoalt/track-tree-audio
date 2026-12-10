"""Signed worker/real HTTP/native codec journey with explicitly controlled state.

The loopback server stands in for API controls and scoped object storage. This
does not qualify Redis/Celery, PostgreSQL/S3, browser playback, or any provider.
"""

import base64
import copy
from datetime import datetime, timezone
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import secrets
import shutil
import socket
import subprocess
import threading
import time

import pytest
import requests
import uvicorn

from src import rendition_jobs as jobs
from src import rendition_models as models
from src import rendition_runner as runner
from src import state
from src.env import settings
from src.security import create_hmac_signature
from test_rendition_aiff import RELEASE, fresh_identity, make_aiff
from test_rendition_jobs import DB


def iso(milliseconds):
    return datetime.fromtimestamp(milliseconds / 1000, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@pytest.mark.parametrize("rate,changed_source,retry_delivery", [
    (44100, False, True), (48000, False, False),
    (44100, True, False), (48000, True, False),
])
def test_aiff_signed_actual_http_native_work_and_callback_replay(tmp_path, monkeypatch, rate, changed_source, retry_delivery):
    from src.main import app
    from src import rendition_service
    original, little = make_aiff(rate)
    identity = fresh_identity(original, little, rate, rate * 6 + 123, 6003)
    served_source = bytearray(original)
    if changed_source:
        served_source[-2] ^= 1
    token = secrets.token_hex(12)
    secret = RELEASE["secret"]
    observations = {"get": 0, "put": 0, "encode": 0, "refresh": 0, "heartbeat": 0,
                    "callbackBodies": [], "output": None, "errors": []}
    fail_callback = [retry_delivery]
    enqueue = {"action": "enqueue", "identity": identity, "grants": {}}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def respond(self, status, value, content_type="application/json"):
            body = value if isinstance(value, bytes) else json.dumps(value, separators=(",", ":")).encode()
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path != "/objects/source?grant=" + token:
                return self.respond(403, {})
            observations["get"] += 1
            return self.respond(200, bytes(served_source), "audio/aiff")

        def do_PUT(self):
            length = int(self.headers.get("Content-Length", "0"))
            if (self.path != "/objects/output?grant=" + token or not 0 < length <= 2 * 1024 * 1024
                    or self.headers.get("Content-Type") != "audio/flac"):
                return self.respond(403, {})
            observations["output"] = self.rfile.read(length)
            observations["put"] += 1
            return self.respond(200, {})

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 65536:
                return self.respond(413, {})
            raw = self.rfile.read(length)
            timestamp = self.headers.get("X-Timestamp", "")
            expected = "sha256=" + hmac.new(secret.encode(), timestamp.encode() + b"." + raw, hashlib.sha256).hexdigest()
            if not timestamp.isdigit() or abs(time.time() - int(timestamp)) > 300 or not hmac.compare_digest(expected, self.headers.get("X-Signature", "")):
                observations["errors"].append("signature")
                return self.respond(401, {})
            try:
                value = json.loads(raw)
                action = value["action"]
                name = {"refresh": "RenditionRefreshRequest", "heartbeat": "RenditionHeartbeatRequest", "callback": "RenditionCallback"}[action]
                models.validate_model(name, value, protocol_version="5")
                if value["identity"] != identity:
                    raise ValueError("foreign identity")
                if action == "callback":
                    if self.path != "/webhooks/renditions": raise ValueError("foreign callback")
                    observations["callbackBodies"].append(raw)
                    if fail_callback[0]:
                        fail_callback[0] = False
                        return self.respond(503, {})
                    return self.respond(200, {"kind": "rendition", "received": True, "jobId": identity["jobId"],
                                              "payloadSha256": hashlib.sha256(raw).hexdigest()})
                if self.path != f"/internal/renditions/jobs/{identity['jobId']}/{action if action == 'heartbeat' else 'urls'}":
                    raise ValueError("foreign control")
                now = int(time.time() * 1000)
                observations[action] += 1
                if action == "heartbeat":
                    return self.respond(200, {"action": "heartbeat", "kind": "rendition", "jobId": identity["jobId"], "status": "active",
                                              "observedAt": iso(now), "leaseExpiresAt": iso(min(now + 60000, models.timestamp_ms(identity["deadlineAt"]))),
                                              "deadlineAt": identity["deadlineAt"]})
                grants = copy.deepcopy(enqueue["grants"])
                grants["issuedAt"] = iso(now)
                for kind in ("source", "output"):
                    grants[kind]["expiresAt"] = iso(min(now + 120000, models.timestamp_ms(identity["deadlineAt"])))
                return self.respond(200, {"action": "refresh", "identity": identity, "grants": grants})
            except Exception:
                observations["errors"].append("control binding")
                return self.respond(400, {})

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    origin = f"http://127.0.0.1:{server.server_port}"
    identity["callbackUrl"] = origin + "/webhooks/renditions"
    now = int(time.time() * 1000)
    enqueue["grants"] = {"issuedAt": iso(now),
        "source": {"method": "GET", "url": origin + "/objects/source?grant=" + token, "expiresAt": iso(now + 120000)},
        "output": {"method": "PUT", "url": origin + "/objects/output?grant=" + token, "expiresAt": iso(now + 120000), "headers": {"Content-Type": "audio/flac"}}}
    db = DB()
    monkeypatch.setattr(state, "client", lambda: db)
    monkeypatch.setattr(settings, "demucssvc_token", secret)
    monkeypatch.setattr(settings, "rendition_api_base_url", origin)
    monkeypatch.setattr(settings, "media_url_origins", [origin])
    for tool in ("ffmpeg", "ffprobe"):
        path = shutil.which(tool)
        assert path
        monkeypatch.setattr(settings, tool + "_path", path)
    offset = [0]
    queued, callbacks = [], []
    def encode(identity, source, output, **options):
        observations["encode"] += 1
        assert source.name == "source.aiff"
        return runner.encode_rendition(identity, source, output, **options)
    runtime = jobs.RenditionRuntime(tmp_path / "worker", encode, queued.append,
                                    lambda job, delay: callbacks.append((job, delay)),
                                    store=db.store, clock=lambda: time.time() + offset[0])
    monkeypatch.setattr(settings, "renditions_enabled", True)
    monkeypatch.setattr(settings, "renditions_aiff_enabled", True)
    monkeypatch.setattr(rendition_service, "rendition_runtime", lambda: runtime)
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    worker_origin = f"http://127.0.0.1:{listener.getsockname()[1]}"
    worker = uvicorn.Server(uvicorn.Config(app, loop="asyncio", http="h11", ws="none", lifespan="off",
                                           log_config=None, access_log=False, timeout_graceful_shutdown=1))
    worker_thread = threading.Thread(target=worker.run, kwargs={"sockets": [listener]})
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    worker_thread.start()
    try:
        startup_end = time.monotonic() + 3
        while not worker.started and worker_thread.is_alive() and time.monotonic() < startup_end:
            time.sleep(0.005)
        assert worker.started
        raw = models.wire_bytes(enqueue)
        timestamp = str(int(time.time()))
        headers = {"Content-Type": "application/json", "X-Timestamp": timestamp,
                   "X-Signature": "sha256=" + create_hmac_signature(raw, timestamp, secret)}
        with requests.Session() as client:
            client.trust_env = False
            response = client.post(worker_origin + "/renditions", data=raw, headers=headers, timeout=3, allow_redirects=False)
            assert response.status_code == 202
            accepted = response.json()
            replay = client.post(worker_origin + "/renditions", data=raw, headers=headers, timeout=3, allow_redirects=False)
            assert replay.status_code == 202 and replay.json() == accepted
        job_id = accepted["jobId"]
        assert queued == [job_id, job_id]
        jobs.execute_rendition(job_id, runtime=runtime)
        current = db.store.load(job_id)
        assert current["status"] == "callback_pending"
        terminal = base64.b64decode(current["terminalBodyBase64"], validate=True)
        payload = models.parse_model("RenditionCallback", terminal, protocol_version="5")
        assert hashlib.sha256(terminal).hexdigest() == current["terminalSha256"]
        assert not list(runtime.work_root.iterdir()) and not db.leases
        if changed_source:
            assert payload["status"] == "failed" and observations["put"] == observations["encode"] == 0
        else:
            assert payload["status"] == "completed" and observations["put"] == observations["encode"] == 1
            observed = observations["output"]
            assert observed is not None
            output = tmp_path / "received.flac"
            output.write_bytes(observed)
            actual = subprocess.check_output([settings.ffmpeg_path, "-nostdin", "-v", "error", "-i", str(output), "-f", "s16le", "-"])
            assert actual == little
            assert payload["output"]["checksumSha256"] == hashlib.sha256(observed).hexdigest()
            assert payload["output"]["pcmChecksumSha256"] == hashlib.sha256(little).hexdigest()
            assert payload["output"]["metadata"]["sampleRateHz"] == rate
        jobs.execute_rendition(job_id, runtime=runtime)
        assert observations["get"] == 1
        jobs.deliver_rendition(job_id, runtime=runtime)
        if retry_delivery:
            assert db.store.load(job_id)["status"] == "callback_pending"
            offset[0] = 2
            jobs.deliver_rendition(job_id, runtime=runtime)
        final = db.store.load(job_id)
        assert final["delivered"] is True and final["status"] == payload["status"]
        assert all(body == terminal for body in observations["callbackBodies"])
        assert len(observations["callbackBodies"]) == (2 if retry_delivery else 1)
        assert final["executionAttempts"] == 1 and len(db.store.rows) == 1
        assert observations["errors"] == [] and not db.leases
        assert not list(runtime.work_root.iterdir())
        (tmp_path / "observations.json").write_text(json.dumps({"scope": "real HTTP/native, controlled worker state/API/object server",
            "rate": rate, "changedSource": changed_source, "retryDelivery": retry_delivery,
            "sourceSha256": hashlib.sha256(original).hexdigest(), "pcmSha256": hashlib.sha256(little).hexdigest(),
            "terminalSha256": current["terminalSha256"], "status": final["status"], "get": observations["get"],
            "put": observations["put"], "encode": observations["encode"], "callbackAttempts": final["callbackAttempts"]}, indent=2))
    finally:
        worker.should_exit = True
        worker_thread.join(timeout=2)
        if worker_thread.is_alive():
            worker.force_exit = True
            worker_thread.join(timeout=1)
        listener.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=1)
    assert not thread.is_alive() and not worker_thread.is_alive()
