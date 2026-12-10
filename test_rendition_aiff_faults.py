"""Actual native AIFF rejection/retirement, plus controlled capture corruption."""

from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
import os
import shutil
import subprocess
import threading
import time

import pytest

from src import rendition_runner as runner
from src.env import settings
from src.managed_process import ProcessCanceled, ProcessDeadline
from test_rendition_aiff import LAYOUTS, fresh_identity, make_aiff


@pytest.fixture
def media(tmp_path, monkeypatch):
    directory = tmp_path / "media"
    directory.mkdir(mode=0o700)
    source, output = directory / "source.aiff", directory / "output.flac"
    raw, pcm = make_aiff(metadata=False, offset=0)
    source.write_bytes(raw)
    source.chmod(0o600)
    for tool in ("ffmpeg", "ffprobe"):
        executable = shutil.which(tool)
        assert executable, "Native AIFF fault checks require the configured codec runtime"
        monkeypatch.setattr(settings, tool + "_path", executable)
    return source, output, fresh_identity(raw, pcm, 44100, 264723, 6003), raw, pcm


def encode(media, *, canceled=None, seconds=30):
    source, output, identity, _, _ = media
    return runner.encode_rendition(identity, source, output, deadline=time.monotonic() + seconds,
                                   canceled=canceled if canceled is not None else threading.Event())


def test_aiff_native_pipeline_consumes_canonical_independent_endian_golden(media):
    source, output, identity, _, _ = media
    golden = LAYOUTS["pcmVectors"][0]
    big, little = bytes.fromhex(golden["bigEndianHex"]), bytes.fromhex(golden["littleEndianHex"])
    assert hashlib.sha256(little).hexdigest() == golden["normalizedSha256"]
    frames = 264600
    header, _ = make_aiff(frames=frames, metadata=False, offset=0)
    raw, pcm = header[:54] + big * (frames // 4), little * (frames // 4)
    source.write_bytes(raw)
    identity.update(fresh_identity(raw, pcm, 44100, frames, 6000))
    info = encode(media)
    actual = subprocess.check_output([settings.ffmpeg_path, "-nostdin", "-v", "error", "-i", str(output), "-f", "s16le", "-"])
    assert actual == pcm
    assert info.pcm_checksum_sha256 == hashlib.sha256(pcm).hexdigest()
    assert source.read_bytes() == raw


def test_aiff_expired_signed_deadline_wins_over_a_fresh_caller_budget(media):
    source, _, identity, raw, _ = media
    for key in ("createdAt", "deadlineAt", "deliveryDeadlineAt", "retainUntil"):
        old = datetime.fromisoformat(identity[key].replace("Z", "+00:00")) - timedelta(seconds=1000)
        identity[key] = old.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    with pytest.raises(ProcessDeadline):
        encode(media)
    assert source.read_bytes() == raw
    assert sorted(p.name for p in source.parent.iterdir()) == ["source.aiff"]


@pytest.mark.parametrize("fault", ["encoded-hash", "little-endian-content", "aifc", "source-geometry"])
def test_aiff_invalid_source_never_reaches_a_native_child(media, monkeypatch, fault):
    source, _, identity, raw, pcm = media
    changed = bytearray(raw)
    if fault == "encoded-hash": changed[-1] ^= 1
    elif fault == "little-endian-content": changed[54:] = pcm
    elif fault == "aifc": changed[8:12] = b"AIFC"
    elif fault == "source-geometry": identity["source"]["sampleCount"] += 1
    source.write_bytes(changed)
    if fault != "encoded-hash": identity["source"]["checksumSha256"] = hashlib.sha256(changed).hexdigest()
    calls = []
    actual = runner.run_managed
    def observe(command, **options):
        calls.append(command)
        return actual(command, **options)
    monkeypatch.setattr(runner, "run_managed", observe)
    with pytest.raises(runner.RenditionFailure, match="^source_integrity_failed$"):
        encode(media)
    assert calls == []
    assert sorted(p.name for p in source.parent.iterdir()) == ["source.aiff"]


def test_aiff_valid_flac_with_same_geometry_but_changed_pcm_is_not_published(media, tmp_path, monkeypatch):
    source, output, _, raw, pcm = media
    other_pcm = bytearray(pcm)
    other_pcm[0] ^= 1
    other = tmp_path / "other.flac"
    subprocess.run([settings.ffmpeg_path, "-nostdin", "-v", "error", "-f", "s16le", "-ar", "44100", "-ac", "2",
                    "-i", "pipe:0", "-c:a", "flac", str(other)], input=other_pcm, check=True)
    actual = runner.run_managed
    def substitute(command, **options):
        result = actual(command, **options)
        if command[-1] == str(output) and "flac" == command[command.index("-c:a") + 1]:
            shutil.copyfile(other, output)
        return result
    monkeypatch.setattr(runner, "run_managed", substitute)
    with pytest.raises(runner.RenditionFailure, match="^output_invalid$"):
        encode(media)
    assert source.read_bytes() == raw
    assert sorted(p.name for p in source.parent.iterdir()) == ["source.aiff"]


@pytest.mark.parametrize("fault", ["source-after-encode", "output-after-coverage"])
def test_aiff_late_mutation_is_rejected_and_private_outputs_retired(media, monkeypatch, fault):
    source, output, _, raw, _ = media
    actual = runner.run_managed
    def mutate(command, **options):
        result = actual(command, **options)
        if fault == "source-after-encode" and command[-1] == str(output) and "-c:a" in command:
            changed = bytearray(source.read_bytes())
            changed[-1] ^= 1
            source.write_bytes(changed)
        if fault == "output-after-coverage" and "framehash" in command and str(output) in command:
            with output.open("ab") as target:
                target.write(b"late mutation")
        return result
    monkeypatch.setattr(runner, "run_managed", mutate)
    expected = "source_integrity_failed" if fault == "source-after-encode" else "output_invalid"
    with pytest.raises(runner.RenditionFailure, match="^" + expected + "$"):
        encode(media)
    assert sorted(p.name for p in source.parent.iterdir()) == ["source.aiff"]
    assert (source.read_bytes() == raw) is (fault != "source-after-encode")


@pytest.mark.parametrize("fault", ["shifted-pts", "wrong-timebase", "missing-final-window", "malformed-hash"])
def test_aiff_frame_coverage_refuses_corrupted_native_observation(media, monkeypatch, fault):
    source, _, _, raw, _ = media
    actual = runner.run_managed
    def corrupt_capture(command, **options):
        result = actual(command, **options)
        if "framehash" in command and str(source) in command:
            lines = result.stdout.decode("ascii").splitlines()
            rows = [i for i, line in enumerate(lines) if not line.startswith("#")]
            if fault == "shifted-pts":
                parts = lines[rows[0]].split(",")
                parts[2] = "1"
                lines[rows[0]] = ",".join(parts)
            elif fault == "wrong-timebase": lines = [line.replace("#tb 0: 1/44100", "#tb 0: 1/48000") for line in lines]
            elif fault == "missing-final-window": lines.pop(rows[-1])
            else:
                parts = lines[rows[0]].split(",")
                parts[-1] = "not-a-sha256"
                lines[rows[0]] = ",".join(parts)
            return replace(result, stdout=("\n".join(lines) + "\n").encode())
        return result
    monkeypatch.setattr(runner, "run_managed", corrupt_capture)
    with pytest.raises(runner.RenditionFailure, match="^source_integrity_failed$"):
        encode(media)
    assert source.read_bytes() == raw
    assert sorted(p.name for p in source.parent.iterdir()) == ["source.aiff"]


@pytest.mark.parametrize("stop", ["cancel", "deadline"])
def test_aiff_real_paced_native_decode_is_stopped_reaped_and_retired(media, monkeypatch, stop):
    source, _, _, raw, _ = media
    actual = runner.run_managed
    canceled, decoded_bytes = threading.Event(), threading.Event()
    owned = []
    decoded = source.parent / ".rendition-decoded.pcm"
    def observe_decode():
        end = time.monotonic() + 4
        while not canceled.is_set() and time.monotonic() < end:
            if decoded.exists() and decoded.stat().st_size:
                decoded_bytes.set()
                if stop == "cancel": canceled.set()
                return
            time.sleep(0.005)
        if stop == "cancel": canceled.set()
    observer = threading.Thread(target=observe_decode)
    def paced(command, **options):
        if command[-1] == str(decoded) and str(source) in command:
            # Test-only pacing makes the physical native cancellation window
            # reproducible; the existing production process owner is unchanged.
            command = list(command)
            command.insert(command.index("-i"), "-re")
            options["on_started"] = owned.append
        return actual(command, **options)
    monkeypatch.setattr(runner, "run_managed", paced)
    observer.start()
    try:
        with pytest.raises(ProcessCanceled if stop == "cancel" else ProcessDeadline):
            encode(media, canceled=canceled, seconds=2 if stop == "deadline" else 10)
    finally:
        canceled.set()
        observer.join(timeout=1)
    assert not observer.is_alive() and decoded_bytes.is_set() and len(owned) == 1
    for pid in (owned[0].process_pid, owned[0].guardian_pid):
        with pytest.raises(ProcessLookupError): os.kill(pid, 0)
    assert source.read_bytes() == raw
    assert sorted(p.name for p in source.parent.iterdir()) == ["source.aiff"]
