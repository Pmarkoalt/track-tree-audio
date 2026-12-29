"""Signed registration, single execution and bounded readback callbacks."""

import base64
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
from threading import Event
import time
from typing import Callable
from urllib.parse import urlsplit

from . import state
from .audio_transfer import TransferContext, TransferError, download_media, post_control, upload_media
from .env import settings
from .mastering_audition import render_mastering_audition
from .queues import celery_app
from .rendition_models import _read_pinned, _schema, timestamp_ms
from .security import verify_hmac_signature


PROTOCOL_PATH = Path(__file__).with_name("contracts") / "mastering-audition-dispatch.schema.json"
PROTOCOL_SHA256 = "a60112cfde542c36c2c97ca9a0c26ee0fb8bea87645898a4fcb5151a240e5aee"
_RETENTION_SECONDS = 180
_CALLBACK_DELAYS = (1, 2, 4)


class MasteringDispatchError(Exception):
    def __init__(self, status: int):
        super().__init__("Mastering dispatch could not be completed")
        self.status = status


@dataclass(frozen=True)
class MasteringRuntime:
    work_root: Path
    engine: Path
    api_origin: str
    store: state.WorkerStateStore
    schedule_execution: Callable[[str], None]
    schedule_callback: Callable[[str, float], None]
    render: Callable = render_mastering_audition
    post: Callable = post_control
    download: Callable = download_media
    upload: Callable = upload_media
    clock: Callable[[], float] = time.time
    monotonic: Callable[[], float] = time.monotonic


def mastering_runtime():
    root = Path(settings.mastering_work_root)
    engine = Path(settings.mastering_engine_path)
    origin = urlsplit(settings.mastering_api_base_url)
    if (not settings.mastering_dispatch_enabled or not root.is_absolute() or not engine.is_absolute()
        or origin.scheme not in ("http", "https") or not origin.hostname or origin.username or origin.password
        or origin.query or origin.fragment or origin.path not in ("", "/")):
        raise MasteringDispatchError(503)
    return MasteringRuntime(
        root, engine, f"{origin.scheme}://{origin.netloc}", state.worker_store("mastering"),
        lambda job_id: execute_task.apply_async(args=[job_id]),
        lambda job_id, delay: callback_task.apply_async(args=[job_id], countdown=delay),
    )


def _protocol():
    return json.loads(_read_pinned(PROTOCOL_PATH, PROTOCOL_SHA256))


def _validate(value, kind, protocol):
    schema = next(
        entry for entry in protocol["anyOf"] if entry["properties"]["kind"]["enum"] == [kind]
    )
    return _schema(value, schema, protocol.get("$defs", {}))


def _wire(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _identity(claim):
    return sha256(_wire(claim)).hexdigest()


def _reference(claim, kind):
    return {"kind": kind, "auditionId": claim["render"]["id"], "dispatchId": claim["dispatchId"]}


def _remaining(claim, runtime):
    return timestamp_ms(claim["deadlineAt"]) / 1_000 - runtime.clock()


def _deadline(claim, runtime):
    remaining = _remaining(claim, runtime)
    if remaining <= 0:
        raise MasteringDispatchError(409)
    return runtime.monotonic() + remaining


def accept_mastering(raw, signature, timestamp, runtime):
    if not isinstance(raw, bytes) or len(raw) > 65536:
        raise MasteringDispatchError(413)
    if not verify_hmac_signature(raw, signature, timestamp, now=runtime.clock()):
        raise MasteringDispatchError(401)
    protocol = _protocol()
    try:
        claim = _validate(json.loads(raw), "mastering-audition-dispatch-v1", protocol)
        claimed_at = timestamp_ms(claim["claimedAt"])
        deadline_at = timestamp_ms(claim["deadlineAt"])
    except (ValueError, OverflowError, RecursionError):
        raise MasteringDispatchError(400) from None
    if not 0 < deadline_at - claimed_at <= protocol["x-max-dispatch-ms"]:
        raise MasteringDispatchError(400)
    if claimed_at > runtime.clock() * 1_000 + 1_000:
        raise MasteringDispatchError(400)
    _deadline(claim, runtime)
    reply = _reference(claim, "mastering-audition-dispatch-accepted-v1")
    job_id = reply["auditionId"]
    try:
        _, current = runtime.store.save_new(
            job_id, {"identity": claim, "status": "queued"},
            identity_hash=_identity(claim), retention_seconds=_RETENTION_SECONDS,
        )
    except state.StateConflict:
        raise MasteringDispatchError(409) from None
    if current["status"] == "queued":
        # More than one broker delivery is safe. Only the queued state can claim execution.
        runtime.schedule_execution(job_id)
    elif current["status"] == "callback_pending":
        runtime.schedule_callback(job_id, 0)
    return reply


def _work_root(runtime):
    root = runtime.work_root
    info = root.lstat()
    if (not root.is_absolute() or root.resolve(strict=True) != root
        or not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) & 0o077):
        raise MasteringDispatchError(503)
    return root


def _post(runtime, protocol, path, body, context):
    expected = protocol["x-control-paths"][path]
    endpoint = runtime.api_origin + expected
    result = runtime.post(
        endpoint, body, context=context, destination_allowed=lambda url: url == endpoint,
    )
    if result.status_code != 200:
        raise MasteringDispatchError(result.status_code)
    return json.loads(result.body)


def _grant(runtime, protocol, path, request, claim, context):
    kind = f"mastering-audition-{path}-grant-v1"
    response = _validate(_post(runtime, protocol, path, _wire(request), context), kind, protocol)
    if any(response.get(key) != value for key, value in _reference(claim, kind).items()):
        raise MasteringDispatchError(409)
    grant = response["grant"]
    expiry = timestamp_ms(grant["expiresAt"])
    if not runtime.clock() * 1_000 < expiry <= timestamp_ms(claim["deadlineAt"]):
        raise MasteringDispatchError(409)
    return grant


def _transition(runtime, job_id, phase, **changes):
    return runtime.store.transition(
        job_id, expected_statuses={phase}, changes=changes, retention_seconds=_RETENTION_SECONDS,
    )


def _claim(job_id, current, protocol):
    claim = _validate(current["identity"], "mastering-audition-dispatch-v1", protocol)
    if claim["render"]["id"] != job_id or _identity(claim) != current["identityHash"]:
        raise MasteringDispatchError(409)
    return claim


def execute_mastering(job_id, runtime):
    phase = "processing"
    try:
        current = _transition(runtime, job_id, "queued", status="processing")
    except state.StateConflict:
        return "ignored"
    try:
        protocol = _protocol()
        claim = _claim(job_id, current, protocol)
        deadline = _deadline(claim, runtime)
        with TemporaryDirectory(prefix="mastering-", dir=_work_root(runtime)) as allocated:
            directory = Path(allocated)
            stop = Event()
            context = TransferContext(directory, deadline, stop, max_process_rss_bytes=256 * 1024 * 1024)
            source = _grant(runtime, protocol, "source", _reference(claim, "mastering-audition-source-request-v1"),
                            claim, context)
            expected = claim["render"]["source"]
            downloaded = runtime.download(source["url"], directory / "source.wav", context=context,
                                          max_bytes=expected["sizeBytes"], expected_etag=source["headers"]["If-Match"])
            if (downloaded.size_bytes != expected["sizeBytes"]
                or downloaded.checksum_sha256 != expected["checksumSha256"]):
                raise MasteringDispatchError(409)
            render = runtime.render(claim["render"], directory, runtime.engine, deadline=deadline, canceled=stop)
            result = _validate({
                "kind": "mastering-audition-dispatch-result-v1", "dispatchId": claim["dispatchId"], "render": render,
            }, "mastering-audition-dispatch-result-v1", protocol)
            output = _grant(runtime, protocol, "output", {
                "kind": "mastering-audition-output-request-v1", "completion": result,
            }, claim, context)
            terminal = _wire(result)
            _transition(runtime, job_id, "processing", status="uploading",
                        terminalBodyBase64=base64.b64encode(terminal).decode("ascii"),
                        terminalSha256=sha256(terminal).hexdigest())
            phase = "uploading"
            try:
                runtime.upload(
                    output["url"], directory / "audition.wav", content_type="audio/wav", context=context,
                    max_bytes=render["output"]["sizeBytes"], expected_checksum_sha256=render["output"]["checksumSha256"],
                    conditional_headers=output["headers"],
                )
            except TransferError:
                # A provider can commit a PUT even if its reply is lost. The API will read the same allocation.
                pass
    except Exception:
        if phase == "processing":
            _transition(runtime, job_id, phase, status="failed")
            return "failed"
    _transition(runtime, job_id, "uploading", status="callback_pending")
    runtime.schedule_callback(job_id, 0)
    return "callback_pending"


def deliver_mastering(job_id, runtime):
    claim = None
    try:
        current = _transition(runtime, job_id, "callback_pending", status="delivering")
    except state.StateConflict:
        return "ignored"
    attempt = current.get("callbackAttempts", 0) + 1
    try:
        protocol = _protocol()
        claim = _claim(job_id, current, protocol)
        deadline = _deadline(claim, runtime)
        terminal = base64.b64decode(current["terminalBodyBase64"], validate=True)
        if sha256(terminal).hexdigest() != current["terminalSha256"]:
            raise MasteringDispatchError(409)
        with TemporaryDirectory(prefix="mastering-callback-", dir=_work_root(runtime)) as allocated:
            context = TransferContext(Path(allocated), deadline, Event(), max_process_rss_bytes=256 * 1024 * 1024)
            kind = "mastering-audition-dispatch-completed-v1"
            reply = _validate(_post(runtime, protocol, "complete", terminal, context), kind, protocol)
            if reply != {**_reference(claim, kind), "status": "ready"}:
                raise MasteringDispatchError(409)
    except (MasteringDispatchError, TransferError) as error:
        retry = isinstance(error, TransferError) or error.status >= 500
        if (retry and claim is not None and attempt <= len(_CALLBACK_DELAYS)
            and _remaining(claim, runtime) > _CALLBACK_DELAYS[attempt - 1]):
            _transition(runtime, job_id, "delivering", status="callback_pending", callbackAttempts=attempt)
            runtime.schedule_callback(job_id, _CALLBACK_DELAYS[attempt - 1])
            return "callback_pending"
        _transition(runtime, job_id, "delivering", status="failed", callbackAttempts=attempt)
        return "failed"
    except Exception:
        _transition(runtime, job_id, "delivering", status="failed", callbackAttempts=attempt)
        return "failed"
    _transition(runtime, job_id, "delivering", status="completed", callbackAttempts=attempt)
    return "completed"


@celery_app.task(name="mastering.execute", max_retries=0, soft_time_limit=62, time_limit=65,
                 reject_on_worker_lost=False)
def execute_task(job_id: str):
    return execute_mastering(job_id, mastering_runtime())


@celery_app.task(name="mastering.callback", max_retries=0, soft_time_limit=12, time_limit=15)
def callback_task(job_id: str):
    return deliver_mastering(job_id, mastering_runtime())
