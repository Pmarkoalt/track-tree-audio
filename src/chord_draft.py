"""Opt-in local chord generation and Standard MIDI rendering for AI-06."""

import base64
import hashlib
import json
import os
import struct
from typing import Annotated, Literal

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, model_validator

from .env import settings
from .security import verify_hmac_signature


class StrictMessage(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Key(StrictMessage):
    tonic: int = Field(ge=0, le=11)
    mode: Literal["major", "minor"]


class Settings(StrictMessage):
    key: Key
    tempoBpm: int = Field(ge=40, le=240)
    meter: Literal["3/4", "4/4", "6/8"]
    barCount: int = Field(ge=1, le=16)


class RequestFields(StrictMessage):
    # Keep the caller's UUID spelling when correlating the response.
    requestId: str = Field(pattern=r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-4[0-9a-fA-F]{3}-[89aAbB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$")
    settings: Settings


class Generate(RequestFields):
    kind: Literal["generate-chords-v1"]
    generatorRevision: Literal["diatonic-triads-v1"]
    seed: int = Field(ge=0, le=0xFFFFFFFF)


class Render(RequestFields):
    kind: Literal["render-midi-v1"]
    rendererRevision: Literal["smf0-full-bars-v1"]
    revision: int = Field(ge=1, le=2147483647)
    bars: list[Annotated[list[Annotated[int, Field(ge=0, le=127)]], Field(max_length=6)]] = Field(
        min_length=1, max_length=16
    )

    @model_validator(mode="after")
    def check_grid(self):
        if len(self.bars) != self.settings.barCount or any(bar != sorted(set(bar)) for bar in self.bars):
            raise ValueError("Invalid pitch grid")
        return self


# Python binding for Contracts openapi/chord-draft-audio.schema.json.
_REQUEST = TypeAdapter(Annotated[Generate | Render, Field(discriminator="kind")])
_MAJOR = (0, 2, 4, 5, 7, 9, 11)
_MINOR = (0, 2, 3, 5, 7, 8, 10)
_SIGNATURES = (
    (0, -5, 2, -3, 4, -1, 6, 1, -4, 3, -2, 5),
    (-3, 4, -1, -6, 1, -4, 3, -2, 5, 0, -5, 2),
)


def _generate(request: Generate) -> list[list[int]]:
    """Choose scale degrees from stable seed bytes, starting and ending on the tonic."""
    key = request.settings.key
    scale = _MAJOR if key.mode == "major" else _MINOR
    count = request.settings.barCount
    choices = hashlib.sha256(struct.pack(">I", request.seed)).digest()
    bars = []
    degree = 0
    for index in range(count):
        if index == count - 1:
            degree = 0
        elif index:
            degree = (degree + (2, 3, 4, 5)[choices[index] % 4]) % 7
        bars.append([
            48 + key.tonic + scale[d % 7] + 12 * (d // 7)
            for d in (degree, degree + 2, degree + 4)
        ])
    return bars


def _delta(ticks: int) -> bytes:
    digits = [ticks & 127]
    ticks >>= 7
    while ticks:
        digits.append(128 | (ticks & 127))
        ticks >>= 7
    return bytes(reversed(digits))


def _render(request: Render) -> bytes:
    config = request.settings
    bpm = config.tempoBpm
    tempo = (60_000_000 + bpm // 2) // bpm
    numerator, denominator = map(int, config.meter.split("/"))
    ticks = 480 * 4 * numerator // denominator
    minor = int(config.key.mode == "minor")
    track = bytearray(b"\x00\xff\x51\x03" + tempo.to_bytes(3, "big"))
    track.extend(b"\x00\xff\x58\x04")
    track.extend([numerator, denominator.bit_length() - 1, 36 if denominator == 8 else 24, 8])
    track.extend(b"\x00\xff\x59\x02")
    track.extend(struct.pack("bB", _SIGNATURES[minor][config.key.tonic], minor))
    elapsed = 0
    for pitches in request.bars:
        for pitch in pitches:
            track.extend(_delta(elapsed))
            track.extend([0x90, pitch, 80])
            elapsed = 0
        elapsed += ticks
        for pitch in pitches:
            track.extend(_delta(elapsed))
            track.extend([0x80, pitch, 0])
            elapsed = 0
    track.extend(_delta(elapsed) + b"\xff\x2f\x00")
    return struct.pack(">4sIHHH4sI", b"MThd", 6, 0, 1, 480, b"MTrk", len(track)) + track


def _unique(items):
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("Duplicate JSON field")
    return result


def create_chord_draft_app(signing_secret: str) -> FastAPI:
    if len(signing_secret.encode()) < 32 or signing_secret in (
        settings.demucssvc_token, os.environ.get("LIBRARY_EMBEDDING_SIGNING_SECRET")
    ):
        raise ValueError("Dedicated chord signing key required")
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, redirect_slashes=False)
    headers = {"Cache-Control": "no-store"}

    def error(status: int):
        return JSONResponse({"detail": "Chord request unavailable"}, status_code=status, headers=headers)

    @app.post("/internal/chord-draft/v1")
    async def chord(request: Request):
        if request.headers.get("content-type") != "application/json":
            return error(415)
        data = bytearray()
        async for chunk in request.stream():
            if len(data) + len(chunk) > 4096:
                return error(413)
            data.extend(chunk)
        raw = bytes(data)
        if not verify_hmac_signature(raw, request.headers.get("x-signature", ""),
                                     request.headers.get("x-timestamp", ""), secret=signing_secret):
            return error(401)
        try:
            payload = _REQUEST.validate_python(json.loads(raw.decode("utf-8"), object_pairs_hook=_unique))
        except (ValueError, RecursionError):
            return error(400)
        if isinstance(payload, Generate):
            result = dict(kind="generated-chords-v1", requestId=payload.requestId,
                          generatorRevision=payload.generatorRevision, seed=payload.seed,
                          bars=_generate(payload))
        else:
            midi = _render(payload)
            result = dict(kind="rendered-midi-v1", requestId=payload.requestId,
                          rendererRevision=payload.rendererRevision, revision=payload.revision,
                          midiBase64=base64.b64encode(midi).decode("ascii"),
                          sha256=hashlib.sha256(midi).hexdigest())
        return JSONResponse(result, headers=headers)

    return app


def create_configured_chord_draft_app() -> FastAPI:
    if os.environ.get("CHORD_DRAFT_ENABLED") != "true":
        raise ValueError("Chord drafts disabled")
    return create_chord_draft_app(os.environ.get("CHORD_DRAFT_SIGNING_SECRET", ""))
