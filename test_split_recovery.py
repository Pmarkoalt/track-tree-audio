"""Split recovery discovery with controlled Redis pages and task publication."""

import json

import pytest
from redis.exceptions import NoPermissionError, ResponseError

from src import demucs_runner as runner


class RecoveryDB:
    def __init__(self):
        self.prefix = runner.settings.audio_redis_prefix
        self.pages = []
        self.rows = {}
        self.leases = set()
        self.reads = []
        self.sent = []

    def save(self, job, status):
        self.rows[job] = json.dumps({"request": {"jobId": job}, "status": status})

    def scan(self, cursor, match, count):
        assert match == self.prefix + "job:*" and count == 100
        keys = [self.prefix + "job:" + job for job in self.pages[cursor]]
        return (cursor + 1) % len(self.pages), keys

    def get(self, key):
        self.reads.append(1)
        value = self.rows.get(key.removeprefix(self.prefix + "job:"))
        if isinstance(value, list):
            raise ResponseError("WRONGTYPE")
        return value

    def mget(self, keys):
        self.reads.append(len(keys))
        values = [self.rows.get(k.removeprefix(self.prefix + "job:")) for k in keys]
        return [None if isinstance(v, list) else v for v in values]

    def exists(self, key):
        return key in self.leases


@pytest.fixture
def db(monkeypatch):
    db = RecoveryDB()
    monkeypatch.setattr(runner.state, "client", lambda: db)
    monkeypatch.setattr(runner.deliver_callback, "apply_async",
                        lambda *, args: db.sent.append(("callback", args)))
    monkeypatch.setattr(runner.process_audio_split, "apply_async",
                        lambda *, args, task_id: db.sent.append((task_id, args)))
    return db


def test_bounded_reads_reach_work_after_empty_and_oversized_terminal_pages(db):
    terminal = [str(i) for i in range(1024)]
    for i, job in enumerate(terminal):
        db.save(job, ("completed", "failed", "canceled")[i % 3])
    db.pages = [[], terminal, [], ["missing", "late"]]
    db.save("late", "processing")
    assert runner.recover_audio_jobs.run() == {"recovered": 1}
    assert db.sent == [("inference:late", ["late"])]
    assert max(db.reads) <= 32
    assert len(db.reads) <= 68


def test_dispatch_order_duplicates_and_cap_before_malformed_tail(db):
    db.save("a", "callback_pending")
    db.save("b", "queued")
    db.rows["bad"] = "{"
    db.pages = [["a", "b"] * 50 + ["bad"]]
    assert runner.recover_audio_jobs.run() == {"recovered": 100}
    assert db.sent == [("callback", ["a"]), ("inference:b", ["b"])] * 50
    assert db.reads == [1] * 100


def test_publication_can_change_later_status_and_lease_in_same_page(db, monkeypatch):
    db.save("history", "completed")
    db.pages = [["history", "first", "cancel", "leased", "switch", "gone"]]
    for job in db.pages[0][1:]:
        db.save(job, "queued")
    db.save("cancel", "callback_pending")

    def publish(*, args, task_id):
        db.sent.append((task_id, args))
        db.save("cancel", "canceled")
        db.leases.add(db.prefix + "inference-lease:leased")
        db.save("switch", "callback_pending")
        del db.rows["gone"]

    monkeypatch.setattr(runner.process_audio_split, "apply_async", publish)
    assert runner.recover_audio_jobs.run() == {"recovered": 2}
    assert 5 in db.reads
    assert db.sent == [("inference:first", ["first"]), ("callback", ["switch"])]


def test_missing_key_skips_but_wrong_type_still_fails_in_order(db):
    db.save("history", "failed")
    db.pages = [["history", "missing", "before", "wrong", "after"]]
    db.save("before", "callback_pending")
    db.rows["wrong"] = ["not a string"]
    db.save("after", "queued")
    with pytest.raises(ResponseError, match="WRONGTYPE"):
        runner.recover_audio_jobs.run()
    assert db.sent == [("callback", ["before"])]


@pytest.mark.parametrize("snapshot", ["{", "[]", b"\xff", '{"status":"completed","request":null}'])
def test_unclassifiable_batch_snapshot_is_read_again_after_dispatch(db, monkeypatch, snapshot):
    db.save("history", "completed")
    db.save("first", "queued")
    db.rows["changed"] = snapshot
    db.pages = [["history", "first", "changed"]]

    def publish(*, args, task_id):
        db.sent.append((task_id, args))
        db.save("changed", "callback_pending")

    monkeypatch.setattr(runner.process_audio_split, "apply_async", publish)
    assert runner.recover_audio_jobs.run() == {"recovered": 2}
    assert db.reads == [1, 2, 1, 1]
    assert db.sent == [("inference:first", ["first"]), ("callback", ["changed"])]


def test_undecodable_batch_response_reverts_to_fresh_single_reads(db, monkeypatch):
    db.save("history", "completed")
    db.save("first", "queued")
    db.rows["changed"] = b"\xff"
    db.pages = [["history", "first", "changed"]]

    def publish(*, args, task_id):
        db.sent.append((task_id, args))
        del db.rows["changed"]

    def decode_batch(keys):
        assert len(keys) == 2
        return [raw.decode() if isinstance(raw, bytes) else raw for raw in original_mget(keys)]

    original_mget = db.mget
    monkeypatch.setattr(db, "mget", decode_batch)
    monkeypatch.setattr(runner.process_audio_split, "apply_async", publish)
    assert runner.recover_audio_jobs.run() == {"recovered": 1}
    assert db.reads == [1, 2, 1, 1]
    assert db.sent == [("inference:first", ["first"])]


@pytest.mark.parametrize(("raw", "error"), [
    ("{", json.JSONDecodeError), ("[]", AttributeError),
    ('{"status":"completed","request":null}', AttributeError),
])
def test_invalid_current_value_still_fails_after_reread(db, raw, error):
    db.save("history", "completed")
    db.save("first", "callback_pending")
    db.rows["invalid"] = raw
    db.pages = [["history", "first", "invalid"]]

    with pytest.raises(error):
        runner.recover_audio_jobs.run()
    assert db.reads == [1, 2, 1, 1]
    assert db.sent == [("callback", ["first"])]


def test_busy_pages_revert_to_single_reads_and_batch_history_again(db):
    db.save("active", "processing")
    db.save("terminal", "completed")
    db.leases.add(db.prefix + "inference-lease:active")
    db.pages = [["terminal"] * 10, ["active"] * 64, ["terminal"] * 70]
    assert runner.recover_audio_jobs.run() == {"recovered": 0}
    assert db.sent == []
    assert sum(width > 1 for width in db.reads) <= 5
    assert len(db.reads) <= 72
    assert db.reads[-1] > 1


def test_batch_without_permission_uses_ordered_single_reads_for_the_sweep(db, monkeypatch):
    db.pages = [["history", "first", "leased"], ["history2", "last"]]
    for job, status in [
        ("history", "completed"), ("first", "callback_pending"), ("leased", "processing"),
        ("history2", "failed"), ("last", "queued"),
    ]:
        db.save(job, status)
    db.leases.add(db.prefix + "inference-lease:leased")
    denied = []

    def deny_batch(keys):
        denied.append(list(keys))
        raise NoPermissionError("MGET is not permitted for this recovery worker")

    monkeypatch.setattr(db, "mget", deny_batch)
    assert runner.recover_audio_jobs.run() == {"recovered": 2}
    assert denied == [[db.prefix + "job:first", db.prefix + "job:leased"]]
    assert db.reads == [1] * 5
    assert db.sent == [("callback", ["first"]), ("inference:last", ["last"])]


def test_stop_at_dispatch_cap_even_inside_prefetched_page(db):
    db.save("active", "queued")
    db.save("done", "completed")
    db.rows["bad"] = "{"
    db.pages = [["active"] * 99 + ["done", "active", "bad"]]
    assert runner.recover_audio_jobs.run() == {"recovered": 100}
    assert len(db.sent) == 100
    assert 2 in db.reads
