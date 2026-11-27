"""Split execution handoff races with controlled Redis and no inference/HTTP."""

from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace

from test_fixture_paths import CONTRACTS
import pytest

from src import demucs_runner as runner
from test_split_callbacks import ControlledRedis


@pytest.fixture
def execution(monkeypatch):
    fixture = CONTRACTS / "fixtures/audio-protocol.json"
    cases = json.loads(fixture.read_bytes())["cases"]
    request, callback = cases[0]["payload"], cases[1]["payload"]
    released, scheduled, refreshed = [], [], []
    store = runner.state.worker_store("split")
    lease = SimpleNamespace(on_acquire=lambda: None)

    class Redis(ControlledRedis):
        def lock(self, key, **kwargs):
            owned = super().lock(key, **kwargs)
            release = owned.release

            def capture_release():
                released.append(store.load(request["jobId"]))
                release()

            owned.release = capture_release
            return owned

    db = Redis()
    db.on_acquire = lambda: lease.on_acquire()
    monkeypatch.setattr(runner.state, "client", lambda: db)
    store.save(request["jobId"], {"request": request, "status": "queued", "callbackAttempts": 0})

    class Execution(SimpleNamespace):
        @property
        def row(self):
            return store.load(request["jobId"])

        def update(self, **values):
            store.save(request["jobId"], {**self.row, **values})

    def refresh(payload):
        refreshed.append(str(payload.jobId))
        raise RuntimeError("Controlled unavailable source")

    monkeypatch.setattr(runner, "refresh", refresh)
    monkeypatch.setattr(runner.deliver_callback, "apply_async", lambda **kwargs: scheduled.append(kwargs))
    return Execution(request=request, callback=callback, lease=lease, released=released,
                           scheduled=scheduled, refreshed=refreshed)


@pytest.mark.parametrize("status", ["callback_pending", "completed", "failed", "canceled"])
def test_execution_rechecks_terminal_handoff_after_acquiring_lease(execution, status):
    """A stale queued delivery must not overwrite another execution's result."""
    execution.lease.on_acquire = lambda: execution.update(
        status=status, callback=deepcopy(execution.callback))
    runner.process_audio_split.run(execution.request["jobId"])

    assert execution.refreshed == []
    assert execution.row["status"] == status
    assert execution.row["callback"] == execution.callback
    assert len(execution.scheduled) == (1 if status == "callback_pending" else 0)
    assert len(execution.released) == 1


def test_terminal_callback_is_persisted_before_execution_lease_release(execution):
    """Recovery must see callback work as soon as execution ownership is free."""
    runner.process_audio_split.run(execution.request["jobId"])

    assert len(execution.released) == 1
    at_release = execution.released[0]
    assert at_release["status"] == "callback_pending"
    assert at_release["callback"]["jobId"] == execution.request["jobId"]
    assert at_release["callback"]["status"] == "failed"
    assert len(execution.scheduled) == 1


def test_lost_callback_enqueue_redelivery_preserves_result_without_execution(execution, monkeypatch):
    def unavailable(**_):
        raise RuntimeError("Controlled broker unavailable")

    monkeypatch.setattr(runner.deliver_callback, "apply_async", unavailable)
    with pytest.raises(RuntimeError, match="Controlled broker unavailable"):
        runner.process_audio_split.run(execution.request["jobId"])
    terminal = deepcopy(execution.row)
    assert terminal["status"] == "callback_pending"

    monkeypatch.setattr(runner.deliver_callback, "apply_async", lambda **kwargs: execution.scheduled.append(kwargs))
    runner.process_audio_split.run(execution.request["jobId"])
    assert execution.row == terminal
    assert execution.refreshed == [execution.request["jobId"]]
    assert len(execution.released) == 1
    assert len(execution.scheduled) == 1
