import asyncio
import json
import threading
from time import time

import httpx
import pytest

from src import library_embedding_app
from src.library_embedding_app import MAX_REQUEST_BYTES, PATH, create_library_embedding_app
from src.library_text_embeddings import MODEL_REVISION
from src.security import create_hmac_signature

SECRET = "local-synthetic-encoder-test-signing-key"
REQUEST = {
    "requestId": "e5d91ba6-b3fa-4e76-8ca2-9f75786db21c",
    "kind": "library-embedding-request-v1",
    "modelRevision": MODEL_REVISION,
    "texts": ["Synthetic session 🎶", "One more idea"],
}
VECTOR = [1.0] + [0.0] * 383


def test_operator_factory_validates_explicit_startup_before_loading(monkeypatch, tmp_path):
    configured_app = object()
    loads = []

    def load(directory, secret):
        loads.append((directory, secret))
        return configured_app

    monkeypatch.setattr(library_embedding_app, "load_library_embedding_app", load)
    monkeypatch.delenv("LIBRARY_EMBEDDING_ENABLED", raising=False)
    monkeypatch.setenv("LIBRARY_EMBEDDING_MODEL_DIRECTORY", str(tmp_path))
    monkeypatch.setenv("LIBRARY_EMBEDDING_SIGNING_SECRET", SECRET)
    with pytest.raises(ValueError, match="disabled"):
        library_embedding_app.create_configured_library_embedding_app()

    monkeypatch.setenv("LIBRARY_EMBEDDING_ENABLED", "true")
    monkeypatch.setenv("LIBRARY_EMBEDDING_MODEL_DIRECTORY", "relative-model")
    with pytest.raises(ValueError, match="absolute"):
        library_embedding_app.create_configured_library_embedding_app()

    monkeypatch.setenv("LIBRARY_EMBEDDING_MODEL_DIRECTORY", str(tmp_path))
    monkeypatch.setenv("DEMUCSSVC_TOKEN", SECRET)
    with pytest.raises(ValueError, match="dedicated"):
        library_embedding_app.create_configured_library_embedding_app()
    monkeypatch.delenv("DEMUCSSVC_TOKEN")
    monkeypatch.setattr(library_embedding_app.settings, "demucssvc_token", SECRET)
    with pytest.raises(ValueError, match="dedicated"):
        library_embedding_app.create_configured_library_embedding_app()
    assert loads == []

    monkeypatch.setattr(library_embedding_app.settings, "demucssvc_token", "a-different-local-test-dispatch-key")
    assert library_embedding_app.create_configured_library_embedding_app() is configured_app
    assert loads == [(tmp_path, SECRET)]


def body(payload=REQUEST):
    return json.dumps(payload, ensure_ascii=False).encode()


def headers(raw, secret=SECRET, timestamp=None):
    timestamp = timestamp or str(int(time()))
    return {
        "Content-Type": "application/json",
        "X-Timestamp": timestamp,
        "X-Signature": "sha256=" + create_hmac_signature(raw, timestamp, secret),
    }


def client(encode):
    app = create_library_embedding_app(encode, SECRET)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://local.test")


@pytest.mark.asyncio
async def test_encodes_the_verified_bytes_and_returns_only_the_correlated_vectors():
    def encode(texts):
        assert tuple(REQUEST["texts"]) == texts
        return [VECTOR] * len(texts)

    async with client(encode) as session:
        raw = body()
        response = await session.post(PATH, content=raw, headers=headers(raw))
        assert response.status_code == 200
        assert response.headers["Cache-Control"] == "no-store"
        assert response.json() == {
            "requestId": REQUEST["requestId"],
            "kind": "library-embedding-response-v1",
            "modelRevision": MODEL_REVISION,
            "embeddings": [VECTOR, VECTOR],
        }
        assert (await session.get("/openapi.json")).status_code == 404


@pytest.mark.asyncio
async def test_rejects_untrusted_and_malformed_requests_before_model_execution():
    def encode(_):
        pytest.fail("Unexpected model execution")

    async with client(encode) as session:
        raw = body()
        assert (await session.post(PATH, content=raw)).status_code == 401
        wrong_key = headers(raw, secret="different-unused-test-key")
        assert (await session.post(PATH, content=raw, headers=wrong_key)).status_code == 401
        assert (await session.post(PATH, content=raw + b" ", headers=headers(raw))).status_code == 401
        expired = headers(raw, timestamp=str(int(time()) - 301))
        assert (await session.post(PATH, content=raw, headers=expired)).status_code == 401
        oversize = b" " * (MAX_REQUEST_BYTES + 1)
        assert (await session.post(PATH, content=oversize, headers=headers(oversize))).status_code == 413
        for update in [
            {"texts": ["\x00"]},
            {"texts": ["\ufeff"]},
            {"texts": ["é" * 32_768, "x"]},
            {"texts": [12]},
            {"modelRevision": "latest"},
            {"roomId": REQUEST["requestId"]},
        ]:
            malformed = body({**REQUEST, **update})
            response = await session.post(PATH, content=malformed, headers=headers(malformed))
            assert response.status_code == 400
            assert "Synthetic" not in response.text


@pytest.mark.asyncio
async def test_accepts_contract_whitespace_edge_and_rejects_invalid_model_vectors():
    raw = body({**REQUEST, "texts": ["\u0085"]})
    async with client(lambda texts: [VECTOR]) as session:
        assert (await session.post(PATH, content=raw, headers=headers(raw))).status_code == 200

    for vector in [[1.0], [0.0] * 384, [float("nan"), *VECTOR[1:]], [True, *VECTOR[1:]]]:
        async with client(lambda texts: [vector]) as session:
            response = await session.post(PATH, content=raw, headers=headers(raw))
            assert response.status_code == 503
            assert "embeddings" not in response.json()


@pytest.mark.asyncio
async def test_canceled_client_does_not_open_a_second_inference_slot():
    entered = threading.Event()
    release = threading.Event()
    completed = threading.Event()

    def encode(texts):
        entered.set()
        assert release.wait(3)
        completed.set()
        return [VECTOR] * len(texts)

    async with client(encode) as session:
        raw = body()
        pending = asyncio.create_task(session.post(PATH, content=raw, headers=headers(raw)))
        try:
            assert await asyncio.to_thread(entered.wait, 1)
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert (await session.post(PATH, content=raw, headers=headers(raw))).status_code == 503
        finally:
            release.set()
            assert await asyncio.to_thread(completed.wait, 1)
