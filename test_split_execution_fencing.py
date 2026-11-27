"""Expired split execution writers, using real state CAS and controlled IO only."""

from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import threading
from types import SimpleNamespace
import wave

from test_fixture_paths import CONTRACTS
import pytest

from src import demucs_runner as runner
from src.env import settings
from test_split_callbacks import ControlledRedis


def upload_response():
    response = runner.requests.Response()
    response.status_code = 200
    response._content = b""
    response._content_consumed = True
    return response


@pytest.fixture
def execution(monkeypatch):
    fixture = CONTRACTS / "fixtures/audio-protocol.json"
    cases = json.loads(fixture.read_bytes())["cases"]
    request, callback = cases[0]["payload"], cases[1]["payload"]
    db = ControlledRedis()
    monkeypatch.setattr(runner.state, "client", lambda: db)
    store = runner.state.worker_store("split")
    job_id = request["jobId"]
    store.save(job_id, {"request": request, "status": "queued", "inferenceAttempts": 0})
    scheduled, threads, inferences, uploads = [], [], [], []
    original_infer = runner.infer_stems

    class Thread:
        def __init__(self, *, target, **_):
            self.target = target
            threads.append(self)

        def start(self):
            pass

        def join(self, **_):
            pass

    monkeypatch.setattr(runner, "threading", SimpleNamespace(Event=threading.Event, Thread=Thread,
                                                           Lock=threading.Lock))
    monkeypatch.setattr(runner, "refresh", lambda _: deepcopy(request))
    monkeypatch.setattr(runner, "download_audio", lambda *_: None)
    monkeypatch.setattr(runner, "runtime_environment", lambda: {})
    monkeypatch.setattr(runner.deliver_callback, "apply_async", lambda **kw: scheduled.append(kw))

    def infer(request, source, directory, canceled, **_):
        inferences.append(None)
        paths = {}
        for output in request.outputs:
            path = directory / (output.type + ".wav")
            with wave.open(str(path), "wb") as audio:
                audio.setparams((1, 2, 8000, 0, "NONE", "not compressed"))
                audio.writeframes(b"\0\0" * 8)
            paths[output.type] = path
        return paths

    monkeypatch.setattr(runner, "infer_stems", infer)
    monkeypatch.setattr(runner.requests, "put", lambda *_a, **_k: uploads.append(None) or
                        upload_response())

    def replace(status):
        # Exact deployed key; tests detect accidentally moving execution ownership.
        db.set(settings.audio_redis_prefix + "inference-lease:" + job_id, "successor-token")
        row = {"request": request, "status": status, "inferenceAttempts": 2,
               "stage": "successor", "inferencePid": 456, "grants": {"successor": True}}
        if status != "processing":
            row["callback"] = deepcopy(callback)
        store.save(job_id, row)
        return deepcopy(row)

    return SimpleNamespace(db=db, store=store, job_id=job_id, request=request,
                           replace=replace, scheduled=scheduled, threads=threads,
                           inferences=inferences, uploads=uploads, original_infer=original_infer)


@pytest.mark.parametrize("status", ["processing", "callback_pending", "completed", "failed", "canceled"])
@pytest.mark.parametrize("outcome", ["success", "failure", "canceled"])
def test_expired_owner_cannot_write_stage_failure_or_cancel_after_refresh(execution, monkeypatch, status, outcome):
    successor = []

    def refresh(_):
        successor.append(execution.replace(status))
        if outcome == "failure":
            raise RuntimeError("controlled old refresh failure")
        if outcome == "canceled":
            raise runner.JobCanceled()
        return deepcopy(execution.request)

    monkeypatch.setattr(runner, "refresh", refresh)
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id) == successor[0]
    assert execution.scheduled == []
    assert execution.inferences == []
    assert execution.uploads == []


@pytest.mark.parametrize("status", ["processing", "callback_pending", "completed", "failed", "canceled"])
def test_expired_owner_cannot_enter_inference_after_download(execution, monkeypatch, status):
    successor = []
    monkeypatch.setattr(runner, "download_audio", lambda *_: successor.append(execution.replace(status)))
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id) == successor[0]
    assert execution.scheduled == []
    assert execution.inferences == []


@pytest.mark.parametrize("status", ["processing", "callback_pending", "completed", "failed", "canceled"])
def test_expired_process_started_cannot_replace_successor_pid(execution, monkeypatch, status):
    # Exercise infer_stems' actual on_started adapter without launching a process.
    monkeypatch.setattr(runner, "infer_stems", execution.original_infer)
    successor = []

    def supervise(*_a, on_started, **_k):
        successor.append(execution.replace(status))
        on_started(999)
        raise runner.ProcessCanceled()

    monkeypatch.setattr(runner, "run_supervised", supervise)
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id) == successor[0]
    assert execution.scheduled == []


@pytest.mark.parametrize("status", ["processing", "callback_pending", "completed", "failed", "canceled"])
def test_expired_upload_result_cannot_publish_callback(execution, monkeypatch, status):
    successor = []

    def upload(*_a, **_k):
        successor.append(execution.replace(status))
        return upload_response()

    monkeypatch.setattr(runner.requests, "put", upload)
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id) == successor[0]
    assert execution.scheduled == []


def test_execution_uses_legacy_inference_lease_for_atomic_initial_write(execution):
    successor = []
    execution.db.on_acquire = lambda: successor.append(execution.replace("processing"))
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id) == successor[0]
    assert execution.scheduled == []
    assert execution.inferences == []


@pytest.mark.parametrize("status", ["processing", "callback_pending", "completed", "failed", "canceled"])
def test_inflight_heartbeat_cannot_replace_successor_grants(execution, monkeypatch, status):
    successor = []
    events = []

    class Event(threading.Event):
        def __init__(self):
            super().__init__()
            self.waits = 0
            events.append(self)

        def wait(self, timeout=None):
            if timeout == 20:
                self.waits += 1
                return self.waits > 1
            return super().wait(timeout)

    original_lock = execution.db.lock

    def lock(key, **kw):
        owned = original_lock(key, **kw)
        owned.extend = lambda *_a, **_k: True
        return owned

    calls = []

    def refresh(_):
        calls.append(None)
        if len(calls) == 2:
            successor.append(execution.replace(status))
        return deepcopy(execution.request)

    monkeypatch.setattr(runner.threading, "Event", Event)
    monkeypatch.setattr(execution.db, "lock", lock)
    monkeypatch.setattr(runner, "refresh", refresh)
    monkeypatch.setattr(runner, "download_audio", lambda *_: execution.threads[0].target())
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id) == successor[0]
    assert events[0].is_set(), "lost heartbeat ownership must stop local work"
    assert execution.scheduled == []
    assert execution.inferences == []


def test_lost_heartbeat_renewal_stops_without_refresh_or_canceling_successor(execution, monkeypatch):
    successor = []
    events = []

    class Event(threading.Event):
        def __init__(self):
            super().__init__()
            events.append(self)

        def wait(self, timeout=None):
            return False if timeout == 20 else super().wait(timeout)

    original_lock = execution.db.lock

    def lock(key, **kw):
        owned = original_lock(key, **kw)

        def extend(*_a, **_k):
            successor.append(execution.replace("processing"))
            raise RuntimeError("controlled lease renewal lost")

        owned.extend = extend
        return owned

    refreshes = []
    monkeypatch.setattr(runner.threading, "Event", Event)
    monkeypatch.setattr(execution.db, "lock", lock)
    monkeypatch.setattr(runner, "refresh", lambda _: refreshes.append(None) or deepcopy(execution.request))
    monkeypatch.setattr(runner, "download_audio", lambda *_: execution.threads[0].target())
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id) == successor[0]
    assert events[0].is_set()
    assert len(refreshes) == 1
    assert execution.scheduled == []


@pytest.mark.parametrize("status", ["queued", "processing"])
def test_exhausted_inference_budget_publishes_failure_without_fourth_attempt(execution, monkeypatch, status):
    current = execution.store.load(execution.job_id)
    execution.store.save(execution.job_id, {**current, "status": status, "inferenceAttempts": 3})
    refreshes = []
    monkeypatch.setattr(runner, "refresh", lambda _: refreshes.append(None))
    runner.process_audio_split.run(execution.job_id)
    terminal = execution.store.load(execution.job_id)
    assert terminal["status"] == "callback_pending"
    assert terminal["callback"]["status"] == "failed"
    assert terminal["inferenceAttempts"] == 3
    assert refreshes == []
    assert execution.inferences == []
    assert len(execution.scheduled) == 1


@pytest.mark.parametrize("outcome", ["completed", "failed", "canceled", "callback_pending"])
def test_paused_old_execution_cannot_replace_actual_successor(execution, monkeypatch, outcome):
    started, finish = threading.Event(), threading.Event()
    calls = []

    def refresh(_):
        calls.append(None)
        if len(calls) == 1:
            started.set()
            assert finish.wait(3), "test did not resume predecessor"
        elif outcome == "failed":
            raise RuntimeError("controlled successor failure")
        elif outcome == "canceled":
            raise runner.JobCanceled()
        return deepcopy(execution.request)

    monkeypatch.setattr(runner, "refresh", refresh)
    monkeypatch.setattr(settings, "api_webhook_url_allowlist", [execution.request["callbackUrl"]])
    monkeypatch.setattr(runner.requests, "post", lambda *_a, **_k:
                        SimpleNamespace(status_code=200, raise_for_status=lambda: None))
    with ThreadPoolExecutor(max_workers=1) as pool:
        old = pool.submit(runner.process_audio_split.run, execution.job_id)
        try:
            assert started.wait(3)
            execution.db.values.pop(settings.audio_redis_prefix + "inference-lease:" + execution.job_id)
            runner.process_audio_split.run(execution.job_id)
            if outcome in ("completed", "failed"):
                runner.deliver_callback.run(execution.job_id)
            successor = execution.store.load(execution.job_id)
            enqueues = deepcopy(execution.scheduled)
        finally:
            finish.set()
        old.result(timeout=3)
    assert successor["status"] == outcome
    assert execution.store.load(execution.job_id) == successor
    assert execution.scheduled == enqueues


def test_recovery_observes_deployed_inference_lease_bytes(execution, monkeypatch):
    key = execution.store.job_key(execution.job_id)
    legacy_lease = settings.audio_redis_prefix + "inference-lease:" + execution.job_id
    execution.db.set(legacy_lease, "active-owner")
    monkeypatch.setattr(execution.db, "scan_iter", lambda *_a, **_k: iter([key]), raising=False)
    monkeypatch.setattr(execution.db, "exists", lambda key: key in execution.db.values, raising=False)
    recovered = []
    monkeypatch.setattr(runner.process_audio_split, "apply_async", lambda **kw: recovered.append(kw))
    assert runner.recover_audio_jobs.run() == {"recovered": 0}
    assert recovered == []
    execution.db.values.pop(legacy_lease)
    assert runner.recover_audio_jobs.run() == {"recovered": 1}
    assert recovered == [{"args": [execution.job_id], "task_id": "inference:" + execution.job_id}]


def test_started_hook_lease_conflict_propagates_through_supervisor_adapter(execution, monkeypatch):
    from src import process_runtime

    successor, cleanup, events = [], [], []
    monkeypatch.setattr(runner, "infer_stems", execution.original_infer)

    def managed(*_a, canceled, on_started, **_k):
        events.append(canceled)
        try:
            successor.append(execution.replace("completed"))
            on_started(SimpleNamespace(process_pid=999))
        finally:
            # This controlled process boundary checks propagation only. Actual
            # run_managed's child waits remain separately qualified evidence.
            cleanup.append(True)

    monkeypatch.setattr(process_runtime, "run_managed", managed)
    runner.process_audio_split.run(execution.job_id)
    assert execution.store.load(execution.job_id) == successor[0]
    assert execution.scheduled == []
    assert cleanup == [True]
    assert events[0].is_set()


def test_same_owner_heartbeat_and_pid_updates_do_not_cancel_execution(execution, monkeypatch):
    entered, release, heartbeat_started, grants_written = (threading.Event() for _ in range(4))
    original_eval = execution.db.eval
    original_lock = execution.db.lock
    original_infer = runner.infer_stems

    class Event(threading.Event):
        def __init__(self):
            super().__init__()
            self.waits = 0

        def wait(self, timeout=None):
            if timeout == 20:
                self.waits += 1
                return self.waits > 1
            return super().wait(timeout)

    def evaluate(script, count, key, lease_key, before, after, *args):
        old, new = json.loads(before), json.loads(after)
        if new.get("inferencePid") == 999 and old.get("inferencePid") != 999:
            entered.set()
            assert release.wait(3), "test did not release process-start state CAS"
        result = original_eval(script, count, key, lease_key, before, after, *args)
        if "grants" in new and "grants" not in old:
            grants_written.set()
        return result

    def lock(key, **kw):
        owned = original_lock(key, **kw)
        owned.extend = lambda *_a, **_k: True
        return owned

    def infer(request, source, directory, canceled, *, on_started):
        def heartbeat():
            heartbeat_started.set()
            execution.threads[0].target()

        with ThreadPoolExecutor(max_workers=2) as pool:
            pid = pool.submit(on_started, 999)
            assert entered.wait(3)
            heart = pool.submit(heartbeat)
            try:
                assert heartbeat_started.wait(3)
                # An unfenced same-owner grants write would now invalidate the
                # held PID CAS. With serialization it waits until release.
                grants_written.wait(0.1)
            finally:
                release.set()
            pid.result(timeout=3)
            heart.result(timeout=3)
        return original_infer(request, source, directory, canceled)

    monkeypatch.setattr(runner.threading, "Event", Event)
    monkeypatch.setattr(execution.db, "eval", evaluate)
    monkeypatch.setattr(execution.db, "lock", lock)
    monkeypatch.setattr(runner, "infer_stems", infer)
    runner.process_audio_split.run(execution.job_id)
    terminal = execution.store.load(execution.job_id)
    assert terminal["status"] == "callback_pending"
    assert terminal["callback"]["status"] == "completed"
    assert terminal["inferencePid"] == 999
    assert terminal["grants"] == execution.request
    assert len(execution.scheduled) == 1
