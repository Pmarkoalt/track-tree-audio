"""Actual Demucs inference, immutable callback payload, and independent delivery retries."""

import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import wave
from urllib.parse import urlsplit, urlunsplit

import requests
from redis.exceptions import NoPermissionError

from .env import settings
from .models import SplitRequest, WebhookPayload
from .security import get_webhook_headers, is_media_url_allowed, is_webhook_url_allowed
from .queues import celery_app
from .process_runtime import ProcessCanceled, run_supervised
from . import state


_TERMINAL_STATES = ("completed", "failed", "canceled")


class JobCanceled(Exception):
    pass


def refresh(request: SplitRequest) -> dict:
    if not is_webhook_url_allowed(request.callbackUrl):
        raise ValueError("Callback destination is not approved")
    callback = urlsplit(request.callbackUrl)
    url = urlunsplit(
        (
            callback.scheme,
            callback.netloc,
            f"/internal/audio/jobs/{request.jobId}/urls",
            "",
            "",
        )
    )
    body = b"{}"
    response = requests.post(
        url,
        data=body,
        headers=get_webhook_headers(body),
        timeout=15,
        allow_redirects=False,
    )
    if response.status_code in (404, 409):
        raise JobCanceled()
    response.raise_for_status()
    if response.status_code != 200:
        raise RuntimeError("Unexpected refresh response")
    value = response.json()
    if value.get("jobId") != str(request.jobId):
        raise ValueError("Refresh job binding failed")
    if not is_media_url_allowed(value.get("audioUrl", "")):
        raise ValueError("Source destination is not approved")
    expected = {(output.type, output.fileKey) for output in request.outputs}
    actual = {
        (output.get("type"), output.get("fileKey"))
        for output in value.get("outputs", [])
    }
    if actual != expected or any(
        not is_media_url_allowed(o.get("uploadUrl", ""))
        for o in value.get("outputs", [])
    ):
        raise ValueError("Output grant binding failed")
    return value


def download_audio(url: str, path: Path):
    if not is_media_url_allowed(url):
        raise ValueError("Source destination is not approved")
    with requests.get(
        url, stream=True, timeout=(5, 60), allow_redirects=False
    ) as response:
        response.raise_for_status()
        if response.status_code != 200:
            raise RuntimeError("Unexpected source response")
        size = 0
        with path.open("wb") as target:
            for chunk in response.iter_content(65536):
                size += len(chunk)
                if size > settings.audio_max_input_bytes:
                    raise ValueError("Input exceeds processing limit")
                target.write(chunk)
    if size == 0:
        raise ValueError("Input is empty")


def runtime_environment() -> dict:
    for binary in (settings.ffmpeg_path, settings.ffprobe_path):
        if not Path(binary).is_file() or not os.access(binary, os.X_OK):
            raise ValueError("Configure managed FFmpeg and FFprobe binaries")
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("CLERK_", "S3_", "STRIPE_", "DEMUCSSVC_"))
        and key not in ("REDIS_URL", "DATABASE_URL")
    }
    environment["PATH"] = os.pathsep.join(
        [
            str(Path(settings.ffmpeg_path).parent),
            str(Path(settings.ffprobe_path).parent),
            environment.get("PATH", ""),
        ]
    )
    environment["OMP_NUM_THREADS"] = str(settings.audio_worker_threads)
    environment["MKL_NUM_THREADS"] = str(settings.audio_worker_threads)
    return environment


def infer_stems(
    request: SplitRequest, input_path: Path, directory: Path, canceled: threading.Event,
    *, on_started,
):
    # Executed in a killable subprocess; htdemucs is allowlisted, never an arbitrary model/path.
    if request.model != "htdemucs":
        raise ValueError("Unsupported inference model")
    command = [
        sys.executable,
        "-m",
        "src.inference",
        str(os.getpid()),
        "-n",
        "htdemucs",
        "-d",
        settings.audio_device,
        "--shifts",
        "0",
        "--segment",
        "6",
        "--overlap",
        "0.1",
        "-j",
        "1",
        "-o",
        str(directory / "separated"),
        str(input_path),
    ]
    try:
        run_supervised(
            command,
            environment=runtime_environment(),
            canceled=canceled,
            timeout_seconds=settings.audio_job_timeout_seconds,
            on_started=on_started,
            failed_message="Demucs inference failed",
            timeout_message="Inference exceeded time budget",
        )
    except ProcessCanceled:
        raise JobCanceled() from None
    return {
        output.type: directory
        / "separated"
        / "htdemucs"
        / input_path.stem
        / (output.type + ".wav")
        for output in request.outputs
    }


@celery_app.task(bind=True, name="audio.process", max_retries=3)
def process_audio_split(self, job_id: str):
    store = state.worker_store("split")
    current = store.load(job_id)
    if not current or current.get("status") in _TERMINAL_STATES:
        return
    if current.get("status") == "callback_pending":
        deliver_callback.apply_async(args=[job_id])
        return
    db = state.client()
    lease_key = store.lease_key(job_id, "execution")
    lease = db.lock(
        lease_key,
        timeout=90,
        blocking=False,
        thread_local=False,
    )
    if not lease.acquire(blocking=False):
        return
    lease_token = lease.local.token
    try:
        # The pre-lease read is only a fast path. A recovered/redelivered task
        # may have waited while another execution persisted its terminal result.
        current = store.load(job_id)
        if not current or current.get("status") in _TERMINAL_STATES:
            return
        if current.get("status") == "callback_pending":
            deliver_callback.apply_async(args=[job_id])
            return
        started = time.monotonic()
        canceled = threading.Event()
        stop = threading.Event()
        transition_lock = threading.Lock()
        thread = None
        request = SplitRequest.model_validate(current["request"])

        def transition(*, statuses=None, **changes):
            try:
                # Heartbeat and process-start/progress share one owner. Serialize
                # their CAS reads locally; other workers still require the exact
                # Redis lease token in the same atomic operation as every write.
                with transition_lock:
                    return store.transition(
                        job_id, expected_statuses=statuses or {"processing"},
                        changes=changes, lease_key=lease_key, lease_token=lease_token,
                        retention_seconds=settings.audio_job_retention_seconds,
                    )
            except state.StateConflict:
                canceled.set()
                raise

        try:
            attempts = int(current.get("inferenceAttempts", 0)) + 1
            transition(
                statuses={"queued", "processing"}, status="processing",
                inferenceAttempts=attempts if attempts <= 3 else attempts - 1,
                stage="downloading"
            )
            if attempts > 3:
                raise RuntimeError("Inference retry budget exhausted")
            initial = refresh(request)
            transition()

            def heartbeat():
                failures = 0
                while not stop.wait(20):
                    # A lost Redis lease is definitive; do not spend the HTTP
                    # failure budget or allow local inference to keep running.
                    try:
                        if not lease.extend(90, replace_ttl=True):
                            canceled.set()
                            return
                    except Exception:
                        canceled.set()
                        return
                    try:
                        transition()
                        fresh = refresh(request)
                        transition(grants=fresh)
                        failures = 0
                    except state.StateConflict:
                        return
                    except JobCanceled:
                        canceled.set()
                        return
                    except Exception:
                        failures += 1
                        if failures >= 3:
                            canceled.set()
                            return

            thread = threading.Thread(target=heartbeat, daemon=True)
            thread.start()
            with tempfile.TemporaryDirectory(prefix="track-tree-demucs-") as temporary:
                directory = Path(temporary)
                source = directory / "input.audio"
                download_audio(initial["audioUrl"], source)
                transition(stage="inference")
                paths = infer_stems(request, source, directory, canceled,
                                    on_started=lambda pid: transition(inferencePid=pid))
                if canceled.is_set():
                    raise JobCanceled()
                transition()
                # Renew destination grants after inference, so queue/model/download delay cannot expire PUTs.
                grants = refresh(request)
                transition()
                output_grants = {output["type"]: output for output in grants["outputs"]}
                results = []
                total = 0
                for output in request.outputs:
                    path = paths[output.type]
                    if not path.is_file():
                        raise ValueError("Expected model output is missing")
                    size = path.stat().st_size
                    total += size
                    if total > settings.audio_max_output_bytes:
                        raise ValueError("Outputs exceed processing limit")
                    with wave.open(str(path), "rb") as audio:
                        duration_ms = round(
                            audio.getnframes() / audio.getframerate() * 1000
                        )
                    checksum = hashlib.sha256(path.read_bytes()).hexdigest()
                    if canceled.is_set():
                        raise JobCanceled()
                    transition()
                    with path.open("rb") as data:
                        with requests.put(
                            output_grants[output.type]["uploadUrl"],
                            data=data,
                            headers={"Content-Type": "audio/wav"},
                            timeout=(5, 120),
                            allow_redirects=False,
                            stream=True,
                        ) as response:
                            response.raise_for_status()
                            if response.status_code not in (200, 201, 204):
                                raise RuntimeError("Unexpected output upload response")
                    if canceled.is_set():
                        raise JobCanceled()
                    results.append(
                        {
                            "type": output.type,
                            "fileKey": output.fileKey,
                            "sizeBytes": size,
                            "durationMs": duration_ms,
                            "checksumSha256": checksum,
                        }
                    )
                    transition()
                payload = {
                    "jobId": str(request.jobId),
                    "versionId": str(request.versionId),
                    "status": "completed",
                    "stems": results,
                    "processingTimeMs": round((time.monotonic() - started) * 1000),
                }
        except state.StateConflict:
            return
        except JobCanceled:
            transition(status="canceled", stage="canceled")
            return
        except Exception:
            # No URLs, secrets, provider errors or local paths in browser-visible failures.
            payload = {
                "jobId": str(request.jobId),
                "versionId": str(request.versionId),
                "status": "failed",
                "stems": [],
                "processingTimeMs": round((time.monotonic() - started) * 1000),
                "error": "Audio processing failed; check the worker configuration and retry the job",
            }
        finally:
            stop.set()
            if thread:
                thread.join(timeout=20)
        WebhookPayload.model_validate(payload)
        if canceled.is_set():
            transition(status="canceled", stage="canceled")
            return
        # Persist before releasing execution ownership or enqueueing delivery.
        # Recovery must see callback_pending as soon as the inference lease is free.
        transition(status="callback_pending", callback=payload, stage="delivering")
        deliver_callback.apply_async(args=[job_id], task_id="callback:" + job_id)
    except state.StateConflict:
        return
    finally:
        try:
            lease.release()
        except Exception:
            pass


@celery_app.task(bind=True, name="audio.callback", max_retries=12)
def deliver_callback(self, job_id: str):
    store = state.worker_store("split")
    current = store.load(job_id)
    if not current or current.get("status") != "callback_pending":
        return
    lease_key = store.lease_key(job_id, "callback")
    lease = state.client().lock(lease_key, timeout=90, blocking=False, thread_local=False)
    if not lease.acquire(blocking=False):
        return

    def transition(**changes):
        # Bind the response/counter write to the payload this delivery observed.
        changes["callback"] = payload
        return store.transition(
            job_id,
            expected_statuses={"callback_pending"},
            changes=changes,
            lease_key=lease_key,
            lease_token=lease.local.token,
            retention_seconds=settings.audio_job_retention_seconds,
        )

    try:
        current = store.load(job_id)
        if current.get("status") != "callback_pending":
            return
        payload = current["callback"]
        attempts = int(current.get("callbackAttempts", 0))
        if attempts >= 12:
            transition(status="failed", stage="callback_failed")
            return
        request = SplitRequest.model_validate(current["request"])
        if not is_webhook_url_allowed(request.callbackUrl):
            raise ValueError("Callback destination is not approved")
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        attempts += 1
        # Reserve before HTTP: an interrupted send still consumes this attempt.
        # The same token fences responses after expiry or a successor's delivery.
        transition(callbackAttempts=attempts)
        try:
            response = requests.post(
                request.callbackUrl,
                data=raw,
                headers=get_webhook_headers(raw),
                timeout=60,
                allow_redirects=False,
            )
            if response.status_code in (404, 409):
                transition(status="canceled", stage="canceled")
                return
            response.raise_for_status()
            if response.status_code != 200:
                raise RuntimeError("Unexpected callback response")
        except state.StateConflict:
            return
        except Exception as error:
            if attempts >= 12:
                transition(status="failed", stage="callback_failed")
                return
            # Verify ownership and phase before scheduling any delivery retry.
            transition()
            raise self.retry(
                exc=RuntimeError("Callback delivery failed"),
                countdown=min(300, 2 ** min(attempts, 8)),
            ) from error
        transition(status=payload["status"], stage="done")
    except state.StateConflict:
        return
    finally:
        try:
            lease.release()
        except Exception:
            pass


# A split state is capped at 256 KiB. Limit each discovery read to 8 MiB
# of stored values even when Redis returns more keys than SCAN requested.
_RECOVERY_BATCH = 32


def _split_recovery_candidates(db):
    cursor = 0
    batch_size = 1
    can_batch = True
    while True:
        cursor, keys = db.scan(
            cursor=cursor, match=settings.audio_redis_prefix + "job:*", count=100
        )
        page = iter(keys)
        while batch := list(islice(page, batch_size)):
            # Keep one GET per job on a busy queue. A terminal record suggests
            # retained history, so batch until we see an all-active group.
            batch_size = 1
            if len(batch) == 1:
                current = json.loads(db.get(batch[0]) or "{}")
                if can_batch and current.get("status") in _TERMINAL_STATES:
                    batch_size = _RECOVERY_BATCH
                yield current
                continue
            try:
                values = db.mget(batch)
            except NoPermissionError:
                # An existing worker ACL may allow GET but not MGET. Keep
                # reading jobs individually and in order for this sweep.
                can_batch = False
                values = [None] * len(batch)
            except UnicodeDecodeError:
                # Redis can fail to decode one value before returning the batch.
                values = [None] * len(batch)
            for key, raw in zip(batch, values, strict=True):
                try:
                    snapshot = json.loads(raw) if raw else None
                except (json.JSONDecodeError, UnicodeDecodeError):
                    snapshot = None
                if (
                    isinstance(snapshot, dict)
                    and isinstance(snapshot.get("request"), dict)
                    and snapshot.get("status") in _TERMINAL_STATES
                ):
                    batch_size = _RECOVERY_BATCH
                    continue
                # Publication can change the next candidate. Re-read live
                # state, including unclassifiable snapshots and nil slots.
                yield json.loads(db.get(key) or "{}")
        if cursor == 0:
            return


@celery_app.task(name="audio.recover")
def recover_audio_jobs():
    db = state.client()
    count = 0
    for current in _split_recovery_candidates(db):
        job_id = current.get("request", {}).get("jobId")
        if not job_id:
            continue
        if current.get("status") == "callback_pending":
            deliver_callback.apply_async(args=[job_id])
            count += 1
        elif current.get("status") in ("queued", "processing") and not db.exists(
            state.worker_store("split").lease_key(job_id, "execution")
        ):
            process_audio_split.apply_async(
                args=[job_id], task_id="inference:" + job_id
            )
            count += 1
        if count >= 100:
            break
    return {"recovered": count}
