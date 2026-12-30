"""Synthetic settings, authenticated transport and independent SMF event reader."""
import base64
import hashlib
import io
import json
import struct
from time import time

import httpx
import pytest

from src.chord_draft import create_chord_draft_app, create_configured_chord_draft_app
from src.security import create_hmac_signature

KEY = "local-test-only-isolated-chords-00000000"
PATH = "/internal/chord-draft/v1"
SETTINGS = {"key": {"tonic": 8, "mode": "minor"}, "tempoBpm": 93, "meter": "6/8", "barCount": 3}
COMMON = {"requestId": "073f6cb4-20e4-4078-bab2-4ed6a2f38f9f", "settings": SETTINGS}
GEN = {**COMMON, "kind": "generate-chords-v1", "seed": 0, "generatorRevision": "diatonic-triads-v1"}
RENDER = {**COMMON, "kind": "render-midi-v1", "revision": 7, "rendererRevision": "smf0-full-bars-v1",
          "bars": [[0, 127], [1, 64, 125], []]}


async def send(payload, *, signed=True):
    data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    stamp = str(int(time()))
    headers = {"Content-Type": "application/json", "X-Timestamp": stamp}
    if signed:
        headers["X-Signature"] = "sha256=" + create_hmac_signature(data, stamp, KEY)
    transport = httpx.ASGITransport(app=create_chord_draft_app(KEY))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.post(PATH, content=data, headers=headers)


def events(data):
    assert struct.unpack(">4sIHHH", data[:14]) == (b"MThd", 6, 0, 1, 480)
    assert struct.unpack(">4sI", data[14:22]) == (b"MTrk", len(data)-22)
    stream = io.BytesIO(data[22:])
    tick = 0
    result = []
    while stream.tell() < len(data)-22:
        delta = 0
        for i in range(4):
            value = stream.read(1)[0]
            assert i or value != 128
            delta = (delta << 7) | (value & 127)
            if value < 128:
                break
        else:
            pytest.fail("overlong delta")
        tick += delta
        status = stream.read(1)[0]
        if status == 255:
            kind, size = stream.read(2)
            result.append((tick, kind, stream.read(size)))
        else:
            assert status in (128, 144)
            result.append((tick, status, tuple(stream.read(2))))
    return result


async def test_original_triad_generation_is_repeatable_and_in_key():
    one = (await send(GEN)).json()
    assert one == (await send(GEN)).json()
    assert one["seed"] == 0 and one["requestId"] == GEN["requestId"]
    assert one["kind"] == "generated-chords-v1"
    assert len(one["bars"]) == 3
    for triad in one["bars"]:
        assert len(triad) == 3 and sorted(set(triad)) == triad
        assert {(pitch-8) % 12 for pitch in triad} <= {0, 2, 3, 5, 7, 8, 10}
    longer = {**GEN, "settings": {**SETTINGS, "barCount": 16}}
    assert (await send(longer)).json()["bars"] != (await send({**longer,"seed": 4294967295})).json()["bars"]


@pytest.mark.parametrize(("meter", "signature", "ticks"), [
    ("3/4", bytes([3,2,24,8]), 1440), ("4/4", bytes([4,2,24,8]), 1920), ("6/8", bytes([6,3,36,8]), 1440)
])
async def test_saved_pitches_and_trailing_rest(meter, signature, ticks):
    payload = {**RENDER, "settings": {**SETTINGS, "meter": meter}}
    result = (await send(payload)).json()
    assert result == (await send(payload)).json()
    assert result["revision"] == 7 and result["rendererRevision"] == RENDER["rendererRevision"]
    data = base64.b64decode(result["midiBase64"], validate=True)
    assert hashlib.sha256(data).hexdigest() == result["sha256"]
    expected = [(0,81,(645161).to_bytes(3,"big")), (0,88,signature), (0,89,bytes([5,1]))]
    for index, notes in enumerate(RENDER["bars"]):
        expected.extend((index*ticks,144,(pitch,80)) for pitch in notes)
        expected.extend(((index+1)*ticks,128,(pitch,0)) for pitch in notes)
    assert events(data) == [*expected,(3*ticks,47,b"")]


async def test_rest_only_major_negative_signature_and_long_delta():
    payload = {**RENDER, "settings": {**SETTINGS,"key":{"tonic":1,"mode":"major"},"barCount":16}, "bars":[[]]*16}
    result = (await send(payload)).json()
    assert events(base64.b64decode(result["midiBase64"]))[2:] == [(0,89,bytes([251,0])),(23040,47,b"")]


async def test_scope_signature_and_bounds():
    assert (await send(GEN,signed=False)).status_code == 401
    assert (await send(b"x"*4097)).status_code == 413
    for payload in [b'{"x":1,"x":2}', {**GEN, "seed": True}, {**GEN, "roomId": "private"},
                    {**GEN, "prompt":"test"}, {**GEN,"seed":-1}, {**GEN,"generatorRevision":"latest"},
                    {**RENDER, "bars":[[]]}, {**RENDER,"bars":[[2,1],[],[]]},
                    {**RENDER,"bars":[[1,1],[],[]]}, {**RENDER,"bars":[[128],[],[]]},
                    {**RENDER,"revision":0}, {**GEN,"settings":{**SETTINGS,"tempoBpm":39}}]:
        response = await send(payload)
        assert response.status_code == 400
        assert "private" not in response.text and response.headers["cache-control"] == "no-store"


def test_default_off(monkeypatch):
    monkeypatch.delenv("CHORD_DRAFT_ENABLED", raising=False)
    with pytest.raises(ValueError):
        create_configured_chord_draft_app()
    with pytest.raises(ValueError):
        create_chord_draft_app("short")
