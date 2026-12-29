from hashlib import sha256
import json
from pathlib import Path
import struct
from threading import Event
import time
from types import SimpleNamespace

import pytest

from src import mastering_audition as audition
from src.managed_process import ProcessCanceled
from src.rendition_models import RenditionProtocolError

RATE = 48_000
FRAMES = RATE * 6
MEASURED = {
    "input_i": "-19.0", "input_lra": "1.0", "input_tp": "-8.0",
    "input_thresh": "-29.0", "target_offset": "0.0",
}


def _wav(depth, frames=FRAMES, fill=0):
    stride = 2 * depth // 8
    pcm = bytes([fill]) * (frames * stride)
    fmt = b"fmt " + struct.pack("<IHHIIHH", 16, 1, 2, RATE, RATE * stride, stride, depth)
    body = b"WAVE" + fmt + b"data" + struct.pack("<I", len(pcm)) + pcm
    return b"RIFF" + struct.pack("<I", len(body)) + body


@pytest.fixture
def setup(tmp_path, monkeypatch):
    scratch = tmp_path / "render"
    scratch.mkdir(mode=0o700)
    engine = tmp_path / "ffmpeg"
    engine.write_bytes(b"pinned test engine")
    engine.chmod(0o500)
    contract = json.loads(audition.PROTOCOL_PATH.read_bytes())
    contract["x-mastering-profile"]["nativeEngineSha256"] = sha256(engine.read_bytes()).hexdigest()
    payload = json.dumps(contract).encode()
    monkeypatch.setattr(audition, "_read_pinned", lambda path, pin: payload)
    original = _wav(32, fill=1)
    (scratch / "source.wav").write_bytes(original)
    request = {
        "kind": "mastering-audition-render-v1",
        "id": "5480a338-5962-467d-bad8-298147b62833",
        "versionId": "ac6cc656-cb03-4bb1-863c-d78a8cf29592",
        "profileRevision": 1,
        "sourceVersionRevision": 3,
        "source": {
            "checksumSha256": sha256(original).hexdigest(), "sizeBytes": len(original), "durationMs": 6_000,
            "sampleRateHz": RATE, "channels": 2, "bitDepth": 32, "codec": "pcm_s32le", "mimeType": "audio/wav",
        },
    }
    return scratch.resolve(), engine.resolve(), request


def _steps(monkeypatch, *, peak="-1.5", frames=FRAMES, analyzed=None, cancel=None):
    calls = []

    def run(command, *, directory, environment, **options):
        calls.append(command)
        assert "file,pipe" in command
        if len(calls) == 1:
            return SimpleNamespace(stdout=json.dumps(analyzed or MEASURED).encode())
        if len(calls) == 2:
            assert command[-1] == str(directory / "audition.wav")
            Path(command[-1]).write_bytes(_wav(24, frames, fill=2))
            if cancel is not None:
                cancel.set()
            return SimpleNamespace(stdout=b'{"normalization_type":"linear"}')
        assert environment["FFREPORT"] == "file=readback.log:level=32"
        (directory / "readback.log").write_text(f"Summary:\n  I: -16.0 LUFS\n  Peak: {peak} dBFS\n")
        return SimpleNamespace(stdout=b"")

    monkeypatch.setattr(audition, "run_managed", run)
    return calls


def _render(setup, canceled=None):
    scratch, engine, request = setup
    return audition.render_mastering_audition(
        request, scratch, engine, deadline=time.monotonic() + 10, canceled=canceled or Event(),
    )


def test_verified_native_contract_is_installed():
    assert sha256(audition.PROTOCOL_PATH.read_bytes()).hexdigest() == audition.PROTOCOL_SHA256


def test_rejects_a_changed_original_before_dispatch(setup, monkeypatch):
    scratch, _, _ = setup
    original = scratch / "source.wav"
    data = original.read_bytes()
    original.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
    calls = _steps(monkeypatch)
    with pytest.raises(audition.MasteringAuditionFailed, match="original bytes changed"):
        _render(setup)
    assert calls == []


def test_preserves_original_geometry_and_returns_exact_final_bytes(setup, monkeypatch):
    scratch, _, request = setup
    calls = _steps(monkeypatch)
    result = _render(setup)
    assert len(calls) == 3
    assert result["sourceVersionRevision"] == request["sourceVersionRevision"]
    assert result["sourceChecksumSha256"] == sha256((scratch / "source.wav").read_bytes()).hexdigest()
    target = scratch / "audition.wav"
    assert result["output"]["checksumSha256"] == sha256(target.read_bytes()).hexdigest()
    assert result["output"]["sampleCount"] == FRAMES
    assert result["output"]["truePeakDbtp"] == -1.5
    assert not (scratch / "readback.log").exists()


@pytest.mark.parametrize("fault", ["silence", "shape", "peak", "cancel"])
def test_does_not_retain_rejected_or_canceled_outputs(setup, monkeypatch, fault):
    scratch, _, _ = setup
    canceled = Event()
    calls = _steps(
        monkeypatch, analyzed={**MEASURED, "input_i": "-inf"} if fault == "silence" else None,
        frames=FRAMES - 1 if fault == "shape" else FRAMES, peak="-1.2" if fault == "peak" else "-1.5",
        cancel=canceled if fault == "cancel" else None,
    )
    error = {
        "silence": audition.MasteringAuditionFailed, "shape": audition.MasteringAuditionFailed,
        "peak": RenditionProtocolError, "cancel": ProcessCanceled,
    }[fault]
    with pytest.raises(error):
        _render(setup, canceled)
    assert len(calls) == {"silence": 1, "shape": 2, "peak": 3, "cancel": 2}[fault]
    assert sorted(file.name for file in scratch.iterdir()) == ["source.wav"]
