"""Split execution handoff races with controlled Redis and no inference/HTTP."""

from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from src import demucs_runner as runner


@pytest.fixture
def execution(monkeypatch):
    fixture = Path(__file__).parents[1] / "track-tree-contracts/fixtures/audio-protocol.json"
    cases = json.loads(fixture.read_bytes())["cases"]
    request, callback = cases[0]["payload"], cases[1]["payload"]
    row = {"request": request, "status": "queued", "callbackAttempts": 0}
    released, scheduled, refreshed = [], [], []

    class Lease:
        on_acquire = staticmethod(lambda: None)

        def acquire(self, **_):
            self.on_acquire()
            return True

        def release(self):
            released.append(deepcopy(row))

    lease = Lease()

    def update(job_id, **values):
        assert job_id == request["jobId"]
        row.update(values)
        return deepcopy(row)

    def refresh(payload):
        refreshed.append(str(payload.jobId))
        raise RuntimeError("Controlled unavailable source")

    monkeypatch.setattr(runner.state, "load", lambda _: deepcopy(row))
    monkeypatch.setattr(runner.state, "patch", update)
    monkeypatch.setattr(runner.state, "client", lambda: SimpleNamespace(lock=lambda *_a, **_k: lease))
    monkeypatch.setattr(runner, "refresh", refresh)
    monkeypatch.setattr(runner.deliver_callback, "apply_async", lambda **kwargs: scheduled.append(kwargs))
    return SimpleNamespace(row=row, request=request, callback=callback, lease=lease, released=released,
                           scheduled=scheduled, refreshed=refreshed)


@pytest.mark.parametrize("status", ["callback_pending", "completed", "failed", "canceled"])
def test_execution_rechecks_terminal_handoff_after_acquiring_lease(execution, status):
    """A stale queued delivery must not overwrite another execution's result."""
    execution.lease.on_acquire = lambda: execution.row.update(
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
