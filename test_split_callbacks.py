"""Deterministic callback races; Redis/HTTP are controlled, inference is forbidden."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import json
from pathlib import Path
import threading
from types import SimpleNamespace
from uuid import uuid4

from test_fixture_paths import CONTRACTS
import pytest

from src import demucs_runner as runner
from src.env import settings


class ControlledRedis:
    """In-memory atomic GET/compare-write and expirable ownership boundary."""

    def __init__(self):
        self.values = {}
        self.guard = threading.RLock()
        self.on_acquire = lambda: None

    def get(self, key):
        with self.guard:
            return self.values.get(key)

    def set(self, key, value, **_):
        with self.guard:
            self.values[key] = value

    def eval(self, script, count, key, lease_key, before, after, token, fenced, ttl):
        with self.guard:
            if self.values.get(key) != before:
                return 0
            if fenced == "1" and self.values.get(lease_key) != token:
                return -1
            self.values[key] = after
            return 1

    def lock(self, key, **_):
        db = self

        class Lease:
            local = SimpleNamespace(token=uuid4().hex)

            def acquire(self, **_):
                with db.guard:
                    if key in db.values:
                        return False
                    db.values[key] = self.local.token
                    db.on_acquire()
                    return True

            def release(self):
                with db.guard:
                    if db.values.get(key) == self.local.token:
                        del db.values[key]

            def __enter__(self):
                assert self.acquire()
                return self

            def __exit__(self, *_):
                self.release()

        return Lease()


@pytest.fixture
def delivery(monkeypatch):
    fixture = CONTRACTS / "fixtures/audio-protocol.json"
    cases = json.loads(fixture.read_bytes())["cases"]
    request, payload = cases[0]["payload"], cases[1]["payload"]
    db = ControlledRedis()
    monkeypatch.setattr(runner.state, "client", lambda: db)
    monkeypatch.setattr(settings, "api_webhook_url_allowlist", [request["callbackUrl"]])
    monkeypatch.setattr(settings, "demucssvc_token", "controlled-callback-secret")
    store = runner.state.worker_store("split")
    job_id = request["jobId"]
    store.save(job_id, {"request": request, "callback": payload,
                        "status": "callback_pending", "callbackAttempts": 0})
    retries = []

    def retry(**kwargs):
        retries.append(kwargs)
        return RuntimeError("controlled retry")

    def forbidden(*_args, **_kwargs):
        raise AssertionError("callback must not execute inference")

    monkeypatch.setattr(runner.deliver_callback, "retry", retry)
    monkeypatch.setattr(runner, "infer_stems", forbidden)
    monkeypatch.setattr(runner.process_audio_split, "apply_async", forbidden)
    return SimpleNamespace(db=db, store=store, job_id=job_id, payload=payload, retries=retries)


def response(status=200):
    return SimpleNamespace(status_code=status, raise_for_status=lambda: None)


@pytest.mark.parametrize("stale_outcome,successor_status,expected", [
    (404, 200, "completed"), (409, 200, "completed"),
    ("failure", 200, "completed"), (200, 409, "canceled"),
])
def test_expired_delivery_cannot_replace_successor(delivery, monkeypatch, stale_outcome, successor_status, expected):
    """An old response must not replace a successor's terminal acknowledgement."""
    current = delivery.store.load(delivery.job_id)
    delivery.store.save(delivery.job_id, {**current, "callbackAttempts": 10})
    started, finish = threading.Event(), threading.Event()
    calls = []

    def post(*_args, **_kwargs):
        calls.append(None)
        if len(calls) == 1:
            started.set()
            assert finish.wait(3), "test did not release controlled HTTP"
            if stale_outcome == "failure":
                raise RuntimeError("controlled stale HTTP failure")
            return response(stale_outcome)
        return response(successor_status)

    monkeypatch.setattr(runner.requests, "post", post)
    with ThreadPoolExecutor(max_workers=1) as pool:
        stale = pool.submit(runner.deliver_callback.run, delivery.job_id)
        try:
            assert started.wait(3), "callback did not reach controlled HTTP"
            # Deterministically expire the old owner's lease while HTTP is in flight.
            delivery.db.values.pop(delivery.store.lease_key(delivery.job_id, "callback"), None)
            runner.deliver_callback.run(delivery.job_id)
        finally:
            finish.set()
        try:
            stale.result(timeout=3)
        except RuntimeError as error:
            assert str(error) == "controlled retry"

    terminal = delivery.store.load(delivery.job_id)
    assert terminal["status"] == expected
    assert delivery.retries == []
    assert terminal["callbackAttempts"] == 12
    assert terminal["callback"] == delivery.payload


def test_duplicate_delivery_cannot_post_while_callback_owner_is_active(delivery, monkeypatch):
    started, finish = threading.Event(), threading.Event()
    posts = []

    def post(*_args, **_kwargs):
        posts.append(None)
        if len(posts) == 1:
            started.set()
            assert finish.wait(3)
        return response()

    monkeypatch.setattr(runner.requests, "post", post)
    with ThreadPoolExecutor(max_workers=1) as pool:
        owner = pool.submit(runner.deliver_callback.run, delivery.job_id)
        try:
            assert started.wait(3)
            runner.deliver_callback.run(delivery.job_id)
        finally:
            finish.set()
        owner.result(timeout=3)

    assert len(posts) == 1
    assert delivery.store.load(delivery.job_id)["status"] == "completed"
    assert delivery.store.load(delivery.job_id)["callbackAttempts"] == 1


@pytest.mark.parametrize("status", ["completed", "failed", "canceled"])
def test_delivery_rechecks_terminal_state_after_acquiring_callback_lease(delivery, monkeypatch, status):
    def terminal():
        current = delivery.store.load(delivery.job_id)
        delivery.store.save(delivery.job_id, {**current, "status": status})

    delivery.db.on_acquire = terminal

    def post(*_args, **_kwargs):
        pytest.fail("terminal job must not send callback")

    monkeypatch.setattr(runner.requests, "post", post)
    runner.deliver_callback.run(delivery.job_id)
    assert delivery.store.load(delivery.job_id)["status"] == status
    assert delivery.store.load(delivery.job_id)["callbackAttempts"] == 0


def test_crashed_http_attempt_consumes_budget_before_recovery(delivery, monkeypatch):
    current = delivery.store.load(delivery.job_id)
    delivery.store.save(delivery.job_id, {**current, "callbackAttempts": 11})
    attempts_at_http = []

    class WorkerCrash(BaseException):
        pass

    def post(*_args, **_kwargs):
        attempts_at_http.append(delivery.store.load(delivery.job_id)["callbackAttempts"])
        raise WorkerCrash()

    monkeypatch.setattr(runner.requests, "post", post)
    with pytest.raises(WorkerCrash):
        runner.deliver_callback.run(delivery.job_id)
    try:
        runner.deliver_callback.run(delivery.job_id)
    except WorkerCrash:
        pass
    terminal = delivery.store.load(delivery.job_id)
    assert attempts_at_http == [12]
    assert terminal["callbackAttempts"] == 12
    assert terminal["status"] == "failed"
    assert terminal["stage"] == "callback_failed"
    assert delivery.retries == []


def test_twelve_failed_http_attempts_exhaust_shared_budget(delivery, monkeypatch):
    attempts_at_http = []

    def post(*_args, **_kwargs):
        attempts_at_http.append(delivery.store.load(delivery.job_id)["callbackAttempts"])
        raise RuntimeError("controlled HTTP failure")

    monkeypatch.setattr(runner.requests, "post", post)
    for _ in range(11):
        with pytest.raises(RuntimeError, match="controlled retry"):
            runner.deliver_callback.run(delivery.job_id)
    runner.deliver_callback.run(delivery.job_id)
    runner.deliver_callback.run(delivery.job_id)
    terminal = delivery.store.load(delivery.job_id)
    assert attempts_at_http == list(range(1, 13))
    assert [retry["countdown"] for retry in delivery.retries] == [2, 4, 8, 16, 32, 64, 128, 256, 256, 256, 256]
    assert terminal["callbackAttempts"] == 12
    assert terminal["status"] == "failed"
    assert terminal["stage"] == "callback_failed"
    assert terminal["callback"] == delivery.payload


def test_callback_retry_preserves_utf8_body_signature_and_destination(delivery, monkeypatch):
    current = delivery.store.load(delivery.job_id)
    payload = {"jobId": delivery.job_id, "versionId": current["request"]["versionId"],
               "status": "failed", "stems": [], "processingTimeMs": 100,
               "error": "Échec 🎧\nretry allowed"}
    delivery.store.save(delivery.job_id, {**current, "callback": payload})
    expected = ('{"jobId":"11111111-1111-4111-8111-111111111111",'
                '"versionId":"22222222-2222-4222-8222-222222222222",'
                '"status":"failed","stems":[],"processingTimeMs":100,'
                '"error":"Échec 🎧\\nretry allowed"}').encode("utf-8")
    posts = []

    def post(url, *, data, headers, timeout, allow_redirects):
        posts.append((url, data, headers, timeout, allow_redirects))
        if len(posts) == 1:
            raise RuntimeError("controlled HTTP failure")
        return response()

    monkeypatch.setattr(runner.requests, "post", post)
    with pytest.raises(RuntimeError, match="controlled retry"):
        runner.deliver_callback.run(delivery.job_id)
    runner.deliver_callback.run(delivery.job_id)
    for url, data, headers, timeout, redirects in posts:
        assert url == "https://api.example.test/webhooks/demucs"
        assert data == expected
        signed = headers["X-Timestamp"].encode("ascii") + b"." + expected
        digest = hmac.new(b"controlled-callback-secret", signed, hashlib.sha256).hexdigest()
        assert headers["X-Signature"] == "sha256=" + digest
        assert redirects is False
        assert timeout == 60
    assert len(posts) == 2
    assert delivery.store.load(delivery.job_id)["callback"] == payload
    assert delivery.store.load(delivery.job_id)["status"] == "failed"
    assert delivery.store.load(delivery.job_id)["stage"] == "done"


def test_unapproved_callback_releases_lease_without_post_or_attempt(delivery, monkeypatch):
    monkeypatch.setattr(settings, "api_webhook_url_allowlist", [])

    def post(*_args, **_kwargs):
        pytest.fail("unapproved callback must not send HTTP")

    monkeypatch.setattr(runner.requests, "post", post)
    with pytest.raises(ValueError, match="Callback destination is not approved"):
        runner.deliver_callback.run(delivery.job_id)
    assert delivery.store.load(delivery.job_id)["callbackAttempts"] == 0
    assert delivery.db.get(delivery.store.lease_key(delivery.job_id, "callback")) is None


@pytest.mark.parametrize("outcome", [200, 404, 409, "failure"])
def test_expired_owner_cannot_write_or_retry_while_successor_is_pending(delivery, monkeypatch, outcome):
    """A phase check alone cannot fence the same-phase successor's lease."""
    lease_key = delivery.store.lease_key(delivery.job_id, "callback")

    def post(*_args, **_kwargs):
        # The successor acquired the expired lease and reserved its own send,
        # but its response has not arrived. Phase is still callback_pending.
        delivery.db.set(lease_key, "successor-token")
        current = delivery.store.load(delivery.job_id)
        delivery.store.save(delivery.job_id, {**current, "callbackAttempts": 2})
        if outcome == "failure":
            raise RuntimeError("controlled stale failure")
        return response(outcome)

    monkeypatch.setattr(runner.requests, "post", post)
    runner.deliver_callback.run(delivery.job_id)
    current = delivery.store.load(delivery.job_id)
    assert current["status"] == "callback_pending"
    assert current["callbackAttempts"] == 2
    assert delivery.retries == []
    assert delivery.db.get(lease_key) == "successor-token"


@pytest.mark.parametrize("outcome", [200, 404, "failure"])
def test_replaced_callback_cannot_receive_another_payloads_http_outcome(delivery, monkeypatch, outcome):
    replacement = {**delivery.payload, "status": "failed", "stems": [],
                   "error": "Controlled competing execution result"}

    def post(*_args, **_kwargs):
        # Legacy execution can still blindly patch a new payload after its own
        # lease expires. Delivery must not attach the old body's response to it.
        runner.state.patch(delivery.job_id, callback=replacement)
        if outcome == "failure":
            raise RuntimeError("controlled old-body failure")
        return response(outcome)

    monkeypatch.setattr(runner.requests, "post", post)
    try:
        runner.deliver_callback.run(delivery.job_id)
    except RuntimeError as error:
        assert str(error) == "controlled retry"
    current = delivery.store.load(delivery.job_id)
    assert current["status"] == "callback_pending"
    assert current["callback"] == replacement
    assert delivery.retries == []
