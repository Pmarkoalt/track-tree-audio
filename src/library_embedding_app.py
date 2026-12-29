"""Private runtime entry point for the optional local library encoder."""

import asyncio
from collections.abc import Callable
from math import hypot
from os import environ
from pathlib import Path
from typing import Literal
from uuid import UUID

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from .env import settings
from .library_text_embeddings import (
    EMBEDDING_DIMENSIONS,
    MAX_BATCH_ITEMS,
    MODEL_REVISION,
    LocalLibraryTextEncoder,
    _validated_documents,
)
from .security import verify_hmac_signature

PATH = "/internal/library/embeddings/v1"
MAX_REQUEST_BYTES = 400_000
MAX_RESPONSE_BYTES = 262_144


class EmbeddingRequest(BaseModel):
    """Consumer binding for the canonical Contracts wire schema."""

    model_config = ConfigDict(extra="forbid", strict=True)
    kind: Literal["library-embedding-request-v1"]
    requestId: str = Field(min_length=36, max_length=36)
    modelRevision: str
    texts: list[str] = Field(min_length=1, max_length=MAX_BATCH_ITEMS)

    def documents(self) -> tuple[str, ...]:
        parsed_id = UUID(self.requestId)
        if (
            str(parsed_id) != self.requestId.lower()
            or parsed_id.version != 4
            or self.modelRevision != MODEL_REVISION
        ):
            raise ValueError("Invalid embedding identity")
        if any("\x00" in text for text in self.texts):
            raise ValueError("Invalid embedding text")
        return _validated_documents(self.texts)


def _valid_vectors(vectors: list[list[float]], expected_count: int) -> bool:
    return isinstance(vectors, list) and len(vectors) == expected_count and all(
        isinstance(vector, list)
        and len(vector) == EMBEDDING_DIMENSIONS
        and all(type(value) in (int, float) and -1 <= value <= 1 for value in vector)
        and abs(hypot(*vector) - 1) <= 0.001
        for vector in vectors
    )


def create_library_embedding_app(
    encode: Callable[[tuple[str, ...]], list[list[float]]],
    signing_secret: str,
) -> FastAPI:
    if len(signing_secret.encode("utf-8")) < 32:
        raise ValueError("Missing local library encoder signing key")

    app = FastAPI(
        docs_url=None, redoc_url=None, openapi_url=None, redirect_slashes=False,
    )
    active: asyncio.Task[list[list[float]]] | None = None

    def error(status: int) -> JSONResponse:
        return JSONResponse(
            {"detail": "Local library encoder request could not be completed"},
            status_code=status, headers={"Cache-Control": "no-store"},
        )

    @app.post(PATH)
    async def embeddings(request: Request):
        nonlocal active
        signature = request.headers.get("x-signature")
        timestamp = request.headers.get("x-timestamp")
        if not signature or not timestamp:
            return error(401)
        if request.headers.get("content-type") != "application/json":
            return error(415)

        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > MAX_REQUEST_BYTES:
                return error(413)
            body.extend(chunk)

        raw = bytes(body)
        if not verify_hmac_signature(raw, signature, timestamp, secret=signing_secret):
            return error(401)
        try:
            payload = EmbeddingRequest.model_validate_json(raw)
            documents = payload.documents()
        except ValueError:
            return error(400)

        if active is not None and not active.done():
            return error(503)

        active = asyncio.create_task(asyncio.to_thread(encode, documents))

        def observe(task: asyncio.Task) -> None:
            if not task.cancelled():
                task.exception()

        active.add_done_callback(observe)
        try:
            vectors = await asyncio.shield(active)
            if not _valid_vectors(vectors, len(documents)):
                return error(503)
            response = JSONResponse({
                "kind": "library-embedding-response-v1",
                "requestId": payload.requestId,
                "modelRevision": MODEL_REVISION,
                "embeddings": vectors,
            }, headers={"Cache-Control": "no-store"})
            return response if len(response.body) <= MAX_RESPONSE_BYTES else error(503)
        except Exception:
            return error(503)

    return app


def load_library_embedding_app(model_directory: Path, signing_secret: str) -> FastAPI:
    encoder = LocalLibraryTextEncoder(model_directory)
    return create_library_embedding_app(encoder.encode, signing_secret)


def create_configured_library_embedding_app() -> FastAPI:
    """Factory for the separate, explicitly started Uvicorn process."""
    if environ.get("LIBRARY_EMBEDDING_ENABLED") != "true":
        raise ValueError("Local library encoder is disabled")
    directory = Path(environ.get("LIBRARY_EMBEDDING_MODEL_DIRECTORY", ""))
    if not directory.is_absolute():
        raise ValueError("An absolute local library encoder model directory is required")
    secret = environ.get("LIBRARY_EMBEDDING_SIGNING_SECRET", "")
    if len(secret.encode("utf-8")) < 32 or secret in (
        settings.demucssvc_token, environ.get("DEMUCSSVC_TOKEN")
    ):
        raise ValueError("A dedicated local library encoder signing key is required")
    return load_library_embedding_app(directory, secret)
