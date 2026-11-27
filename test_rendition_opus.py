"""Compact-profile encoder output. Native tests use the same installed FFmpeg as the worker."""
from io import BytesIO
import os
import shutil
import subprocess

import pytest

from src.rendition_opus import read_opus_timing


@pytest.fixture(scope="module")
def encoded(tmp_path_factory):
    target = tmp_path_factory.mktemp("opus") / "fractional.ogg"
    encoder = os.environ.get("FFMPEG_PATH") or shutil.which("ffmpeg")
    assert encoder, "Opus runtime verification requires FFmpeg"
    frames = 384121
    subprocess.run([
        encoder, "-nostdin", "-v", "error", "-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo",
        "-af", f"atrim=end_sample={frames}", "-map_metadata", "-1", "-c:a", "libopus",
        "-b:a", "96k", "-vbr", "on", "-application", "audio", "-f", "ogg", str(target),
    ], check=True, timeout=15)
    return target.read_bytes(), frames


def test_fractional_opus_granule_does_not_round_to_milliseconds(encoded):
    data, frames = encoded
    assert read_opus_timing(BytesIO(data), frames) == (312, frames + 312)


@pytest.mark.parametrize("change", ["missing_eos", "second_stream", "wrong_frame_count", "wrong_channels", "trailing_bytes"])
def test_output_must_be_one_complete_stream_bound_to_the_exact_original(encoded, change):
    data, frames = encoded
    if change == "missing_eos":
        data = data[:-3]
    elif change == "second_stream":
        data += data
    elif change == "wrong_frame_count":
        frames -= 1
    elif change == "wrong_channels":
        data = data.replace(b"OpusHead\x01\x02", b"OpusHead\x01\x01", 1)
    else:
        data += b"trailing"
    with pytest.raises(ValueError):
        read_opus_timing(BytesIO(data), frames)


def test_render_verifies_a_real_stereo_listening_copy(tmp_path):
    from src.rendition_opus import render_opus

    ffmpeg = os.environ.get("FFMPEG_PATH") or shutil.which("ffmpeg")
    assert ffmpeg
    source = tmp_path / "mix.wav"
    output = tmp_path / "copy.ogg"
    frames = 288001
    subprocess.run([
        ffmpeg, "-nostdin", "-v", "error", "-f", "lavfi", "-i",
        "aevalsrc=0.2*sin(2*PI*220*t)|0.15*sin(2*PI*440*t):s=48000",
        "-af", f"atrim=end_sample={frames}", "-c:a", "pcm_s24le", str(source),
    ], check=True, timeout=15)

    def execute(command, *, capture=False, encoded_limit=None):
        if not capture:
            assert encoded_limit == 4194304
        return subprocess.run(command, check=True, capture_output=True, timeout=15).stdout

    render_opus(ffmpeg, source, output, frames, 4194304, execute)
    with output.open("rb") as stream:
        assert read_opus_timing(stream, frames) == (312, frames + 312)
    assert 0 < output.stat().st_size < source.stat().st_size


@pytest.mark.parametrize("version", ["3", "4"])
def test_signed_worker_encodes_and_returns_only_verified_lossy_metadata(tmp_path, monkeypatch, version):
    from datetime import datetime, timezone, timedelta
    import hashlib
    import json
    import threading
    import time
    import wave
    from src.env import settings
    from src.rendition_runner import encode_rendition
    from src.rendition_models import validate_model
    from test_fixture_paths import CONTRACTS

    release = json.loads((CONTRACTS / f"fixtures/rendition-protocol-v{version}.json").read_bytes())
    identity = next(case["payload"]["identity"] for case in release["cases"] if case["name"] == "enqueue")
    start = datetime.now(timezone.utc).replace(microsecond=0)
    for key, seconds in (("createdAt", 0), ("deadlineAt", 180), ("deliveryDeadlineAt", 600), ("retainUntil", 86580)):
        identity[key] = (start + timedelta(seconds=seconds)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    frames = 384121
    pcm = bytes.fromhex("011234fe1234") * frames
    source, output = tmp_path / "source.wav", tmp_path / "output.ogg"
    with wave.open(str(source), "wb") as wav:
        wav.setparams((2, 3, 48000, frames, "NONE", "not compressed"))
        wav.writeframes(pcm)
    identity["source"].update(checksumSha256=hashlib.sha256(source.read_bytes()).hexdigest(),
                              pcmChecksumSha256=hashlib.sha256(pcm).hexdigest(), sizeBytes=source.stat().st_size,
                              sampleCount=frames, durationMs=(frames + 24) // 48)
    identity["output"]["maxSizeBytes"] = 4194304
    for tool in ("ffmpeg", "ffprobe"):
        monkeypatch.setattr(settings, tool + "_path", shutil.which(tool))
    info = encode_rendition(identity, source, output, deadline=time.monotonic() + 40, canceled=threading.Event())
    assert info.metadata == {"mimeType": "audio/ogg", "codec": "opus", "channels": 2, "sampleRateHz": 48000,
                             "preSkipFrames": 312, "finalGranulePosition": frames + 312, "sizeBytes": output.stat().st_size}
    result = {"allocationId": identity["output"]["id"], "fileKey": identity["output"]["fileKey"],
              "checksumSha256": hashlib.sha256(output.read_bytes()).hexdigest(), "metadata": info.metadata}
    assert result["checksumSha256"] == info.checksum_sha256
    assert validate_model("RenditionOutputResult", result, protocol_version=version) == result
    assert sorted(path.name for path in tmp_path.iterdir()) == ["output.ogg", "source.wav"]
    from src.rendition_runner import RenditionFailure
    identity["output"]["maxSizeBytes"] = 128
    limited = tmp_path / "limited.ogg"
    with pytest.raises(RenditionFailure):
        encode_rendition(identity, source, limited, deadline=time.monotonic() + 40, canceled=threading.Event())
    assert not limited.exists() and source.exists() and output.exists()

    output.unlink()
    identity["output"]["maxSizeBytes"] = 4194304
    identity["source"]["pcmChecksumSha256"] = "0" * 64
    with pytest.raises(RenditionFailure) as wrong_binding:
        encode_rendition(identity, source, output, deadline=time.monotonic() + 40, canceled=threading.Event())
    assert wrong_binding.value.code == "source_integrity_failed"
    assert list(tmp_path.iterdir()) == [source]

    with source.open("r+b") as wav:
        wav.truncate(source.stat().st_size - 1)
    with pytest.raises(RenditionFailure) as truncated:
        encode_rendition(identity, source, output, deadline=time.monotonic() + 40, canceled=threading.Event())
    assert truncated.value.code == "source_integrity_failed"
    assert list(tmp_path.iterdir()) == [source]


def test_canceled_ogg_inspection_stops_before_reading_the_next_page(encoded):
    from src.managed_process import ProcessCanceled
    data, frames = encoded
    stream = BytesIO(data)
    visited = []
    def checkpoint():
        visited.append(stream.tell())
        if len(visited) == 2:
            raise ProcessCanceled()
    with pytest.raises(ProcessCanceled):
        read_opus_timing(stream, frames, checkpoint=checkpoint)
    assert visited[0] == 0 and 0 < visited[1] == stream.tell() < len(data)


@pytest.mark.parametrize(("name", "maximum"), [
    ("source.wav", 86_465_536),
    (".rendition-decoded.pcm", 86_400_000),
    ("output.ogg", 8 * 1024 * 1024),
    ("other.wav", 8 * 1024 * 1024),
])
def test_studio_workspace_file_roles_and_scratch_limits(tmp_path, name, maximum):
    from dataclasses import replace
    from src.managed_process import _tree, ProcessLimits, ProcessLimit

    limits = ProcessLimits(studio_workspace=True, max_file_bytes=8 * 1024 * 1024)
    with (tmp_path / name).open("wb") as f:
        f.truncate(maximum)
        _tree(tmp_path, limits)
        with pytest.raises(ProcessLimit):
            _tree(tmp_path, replace(limits, max_scratch_bytes=maximum - 1))
        if maximum > 64 * 1024 * 1024:
            with pytest.raises(ProcessLimit):
                _tree(tmp_path, ProcessLimits())
        f.truncate(maximum + 1)
        with pytest.raises(ProcessLimit):
            _tree(tmp_path, limits)
