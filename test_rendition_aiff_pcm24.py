"""Canonical wire/layout parity and independent native PCM24 proofs."""

import copy
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
from pathlib import Path
import random
import shutil
import struct
import subprocess
import threading
import time

import pytest

from src import rendition_models as models
from src import rendition_runner as runner
from src.env import settings
from src.managed_process import ProcessDeadline
from src.rendition_aiff import InvalidAiffLayout, read_aiff_layout
from src.security import create_hmac_signature, verify_hmac_signature
from test_fixture_paths import CONTRACTS


RELEASE = json.loads((CONTRACTS / "fixtures/rendition-protocol-v6.json").read_bytes())
LAYOUTS = json.loads((CONTRACTS / "fixtures/rendition-aiff-layout-v6.json").read_bytes())


def payload(name):
    return copy.deepcopy(next(item["payload"] for item in RELEASE["cases"] if item["name"] == name))


def model_name(item):
    return item["schema"].replace("RenditionV6", "Rendition")


@pytest.mark.parametrize("item", RELEASE["cases"], ids=lambda item: item["name"])
def test_pcm24_aiff_canonical_signed_models_match_exact_bytes(item):
    raw = item["rawBody"].encode()
    assert raw.hex() == item["bodyUtf8Hex"]
    assert (RELEASE["timestamp"].encode() + b"." + raw).hex() == item["signedUtf8Hex"]
    assert "sha256=" + create_hmac_signature(raw, RELEASE["timestamp"], RELEASE["secret"]) == item["signature"]
    assert models.parse_model(model_name(item), raw, protocol_version="6") == item["payload"]


@pytest.mark.parametrize("item", RELEASE["negativePayloads"], ids=lambda item: item["name"])
def test_pcm24_aiff_rejects_canonical_negative_payloads(item):
    with pytest.raises(models.RenditionProtocolError):
        models.validate_model(model_name(item), item["payload"], protocol_version="6")


@pytest.mark.parametrize("item", RELEASE["authenticationCases"], ids=lambda item: item["name"])
def test_pcm24_aiff_signature_binds_wire_bytes_and_timestamp(item):
    assert verify_hmac_signature(item["rawBody"].encode(), item["signature"], item["timestamp"],
                                 secret=RELEASE["secret"], now=int(RELEASE["timestamp"])) is (item["expected"] == "valid")


@pytest.mark.parametrize("rate,frames,duration", [
    (44100, 264600, 6000), (44100, 7938000, 180000),
    (48000, 288000, 6000), (48000, 8640000, 180000), (48000, 384120, 8002),
])
def test_pcm24_aiff_source_result_and_identity_timing_keep_exact_geometry(rate, frames, duration):
    source = payload("enqueue")["identity"]["source"]
    metadata = payload("completed")["output"]["metadata"]
    source.update(sampleRateHz=rate, sampleCount=frames, durationMs=duration, sizeBytes=frames * 6 + 54)
    metadata.update(sampleRateHz=rate, sampleCount=frames, durationMs=duration)
    assert models.validate_model("RenditionSource", source, protocol_version="6") == source
    assert models.validate_model("RenditionMetadata", metadata, protocol_version="6") == metadata
    for name, geometry in (("RenditionSource", source), ("RenditionMetadata", metadata)):
        bad_timing = {**geometry, "durationMs": duration + 1}
        with pytest.raises(models.RenditionProtocolError):
            models.validate_model(name, bad_timing, protocol_version="6")


@pytest.mark.parametrize("rate,frames,duration", [
    (44100, 264599, 6000), (44100, 7938001, 180000),
    (48000, 287999, 6000), (48000, 8640001, 180000),
])
def test_pcm24_aiff_result_rejects_adjacent_frames_that_round_to_allowed_duration(rate, frames, duration):
    metadata = payload("completed")["output"]["metadata"]
    metadata.update(sampleRateHz=rate, sampleCount=frames, durationMs=duration)
    with pytest.raises(models.RenditionProtocolError):
        models.validate_model("RenditionMetadata", metadata, protocol_version="6")


@pytest.mark.parametrize("version", ["1", "2", "3", "4", "5", "7"])
def test_pcm24_aiff_cannot_be_validated_as_a_foreign_protocol(version):
    with pytest.raises(models.RenditionProtocolError):
        models.validate_model("RenditionIdentity", payload("enqueue")["identity"], protocol_version=version)


@pytest.mark.parametrize("item", LAYOUTS["cases"], ids=lambda item: item["name"])
def test_pcm24_aiff_sparse_layout_reads_headers_only(item):
    def read_at(offset, length):
        assert 0 < length <= 18 and offset + length <= item["sizeBytes"]
        if item["expected"] == "supported":
            pcm = item["layout"]
            assert offset + length <= pcm["pcmOffset"] or offset >= pcm["pcmOffset"] + pcm["pcmBytes"]
        result = bytearray(length)
        for record in item["records"]:
            raw = bytes.fromhex(record["hex"])
            start = max(offset, record["offset"])
            end = min(offset + length, record["offset"] + len(raw))
            if start < end:
                result[start-offset:end-offset] = raw[start-record["offset"]:end-record["offset"]]
        return bytes(result)

    if item["expected"] == "supported":
        assert read_aiff_layout(item["sizeBytes"], read_at, protocol_version="6") == item["layout"]
    else:
        with pytest.raises(InvalidAiffLayout):
            read_aiff_layout(item["sizeBytes"], read_at, protocol_version="6")


def test_pcm24_aiff_header_reader_preserves_physical_read_error():
    fault = InterruptedError("controlled read was canceled")

    def read_at(_offset, _length):
        raise fault

    with pytest.raises(InterruptedError) as error:
        read_aiff_layout(1587654, read_at, protocol_version="6")
    assert error.value is fault


@pytest.mark.parametrize("item", LAYOUTS["pcmVectors"], ids=lambda item: item["name"])
@pytest.mark.parametrize("chunk_size", [1, 2, 5, 65536])
def test_pcm24_aiff_normalizes_every_packed_word_across_short_reads(item, chunk_size):
    # 6 divides neither 5 nor 65,536. Repeat past the production read boundary
    # at the large chunk size and retain the independently supplied low bits.
    repeats = 3000 if chunk_size == 65536 else 1
    big = bytes.fromhex(item["bigEndianHex"]) * repeats
    little = bytes.fromhex(item["littleEndianHex"])
    assert hashlib.sha256(little).hexdigest() == item["normalizedSha256"]
    stream = io.BytesIO(big)

    def read(requested):
        assert requested <= 65536
        return stream.read(min(chunk_size, requested))

    observed = runner._pcm24be_sha256(read, len(big), checkpoint=lambda: None)
    assert observed == hashlib.sha256(little * repeats).hexdigest()
    assert stream.tell() == len(big)


@pytest.mark.parametrize("partial", [b"\x80", b"\x80\x00"])
def test_pcm24_aiff_normalization_rejects_an_incomplete_sample_at_eof(partial):
    with pytest.raises(runner.RenditionFailure, match="^source_integrity_failed$"):
        runner._pcm24be_sha256(io.BytesIO(partial).read, len(partial), checkpoint=lambda: None)
    with pytest.raises(runner.RenditionFailure, match="^source_integrity_failed$"):
        runner._pcm24be_sha256(io.BytesIO(partial).read, 3, checkpoint=lambda: None)


def make_media(directory, rate, frames, *, offset, duration):
    """Golden edge words plus independently seeded, distinct sample bytes."""
    golden = LAYOUTS["pcmVectors"][0]
    first = bytes.fromhex(golden["littleEndianHex"])
    rng = random.Random(70624 + rate)
    little = first + rng.randbytes(frames * 6 - len(first) * 2) + first
    big = bytearray(len(little))
    big[::3], big[1::3], big[2::3] = little[2::3], little[1::3], little[::3]
    rate_bytes = bytes.fromhex("400eac44000000000000" if rate == 44100 else "400ebb80000000000000")
    comm = b"COMM" + struct.pack(">IHIH", 18, 2, frames, 24) + rate_bytes
    sound_size = 8 + offset + len(big)
    head = b"NAME\0\0\0\x03mix\x5a" + comm + b"SSND" + struct.pack(">III", sound_size, offset, 0) + b"x" * offset
    pad = b"\x7f" if sound_size % 2 else b""
    form = b"FORM" + struct.pack(">I", 4 + len(head) + len(big) + len(pad)) + b"AIFF"
    source = directory / "source.aiff"
    with source.open("wb") as stream:
        stream.write(form)
        stream.write(head)
        stream.write(big)
        stream.write(pad)
    source.chmod(0o600)
    identity = payload("enqueue")["identity"]
    now = datetime.now(timezone.utc).replace(microsecond=0)
    for key, seconds in (("createdAt", 0), ("deadlineAt", 180), ("deliveryDeadlineAt", 600), ("retainUntil", 86580)):
        identity[key] = (now + timedelta(seconds=seconds)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    with source.open("rb") as stream:
        original_sha = hashlib.file_digest(stream, "sha256").hexdigest()
    identity["source"].update(checksumSha256=original_sha, pcmChecksumSha256=hashlib.sha256(little).hexdigest(),
                              sampleRateHz=rate, sampleCount=frames, durationMs=duration, sizeBytes=source.stat().st_size)
    return source, directory / "prepared.flac", identity, little, len(form) + len(head)


@pytest.fixture
def native_directory(tmp_path, monkeypatch):
    for tool in ("ffmpeg", "ffprobe"):
        path = shutil.which(tool)
        assert path, "Exact AIFF qualification requires native FFmpeg and ffprobe"
        monkeypatch.setattr(settings, tool + "_path", path)
    directory = tmp_path / "media"
    directory.mkdir(mode=0o700)
    return directory


def encode(source, output, identity):
    return runner.encode_rendition(identity, source, output, deadline=time.monotonic() + 60,
                                   canceled=threading.Event())


@pytest.mark.parametrize("rate,frames,duration,offset", [
    (44100, 264600, 6000, 3), (48000, 288000, 6000, 3), (48000, 384120, 8002, 5),
    (44100, 7938000, 180000, 65470), (48000, 8640000, 180000, 65470),
])
def test_pcm24_aiff_native_flac_preserves_all_frames_and_raw_bits(native_directory, rate, frames, duration, offset):
    source, output, identity, little, _ = make_media(native_directory, rate, frames, duration=duration, offset=offset)
    try:
        info = encode(source, output, identity)
        with output.open("rb") as stream:
            header = stream.read(42)
            stream.seek(0)
            output_sha = hashlib.file_digest(stream, "sha256").hexdigest()
        assert header[:4] == b"fLaC"
        assert int.from_bytes(header[18:26], "big") == rate << 44 | 1 << 41 | 23 << 36 | frames
        decoded = subprocess.check_output([settings.ffmpeg_path, "-nostdin", "-v", "error", "-threads", "2",
                                          "-f", "flac", "-i", str(output), "-c:a", "pcm_s24le", "-threads", "2",
                                          "-f", "s24le", "-"])
        assert decoded == little
        assert info.pcm_checksum_sha256 == hashlib.sha256(little).hexdigest()
        assert info.checksum_sha256 == output_sha
        assert info.metadata == {"mimeType": "audio/flac", "codec": "flac", "channels": 2, "bitDepth": 24,
                                 "sampleRateHz": rate, "sampleCount": frames, "durationMs": duration,
                                 "sizeBytes": output.stat().st_size}
        with source.open("rb") as stream:
            assert hashlib.file_digest(stream, "sha256").hexdigest() == identity["source"]["checksumSha256"]
        assert sorted(path.name for path in native_directory.iterdir()) == ["prepared.flac", "source.aiff"]
    finally:
        # Only this test's regenerable private media allocations.
        output.unlink(missing_ok=True)
        source.unlink()


def test_pcm24_aiff_rejects_low_bit_source_change_even_with_valid_original_hash(native_directory, monkeypatch):
    source, output, identity, _, pcm_offset = make_media(native_directory, 44100, 264600, duration=6000, offset=3)
    with source.open("r+b") as stream:
        stream.seek(pcm_offset + 2)
        byte = stream.read(1)[0]
        stream.seek(pcm_offset + 2)
        stream.write(bytes([byte ^ 1]))
        stream.seek(0)
        identity["source"]["checksumSha256"] = hashlib.file_digest(stream, "sha256").hexdigest()

    def unexpected_native(*_args, **_options):
        pytest.fail("Changed packed PCM must stop before native work")

    monkeypatch.setattr(runner, "run_managed", unexpected_native)
    with pytest.raises(runner.RenditionFailure, match="^source_integrity_failed$"):
        encode(source, output, identity)
    assert list(native_directory.iterdir()) == [source]


def test_pcm24_aiff_expired_signed_deadline_wins_over_fresh_local_budget(native_directory):
    source, output, identity, _, _ = make_media(native_directory, 44100, 264600, duration=6000, offset=3)
    for key in ("createdAt", "deadlineAt", "deliveryDeadlineAt", "retainUntil"):
        old = datetime.fromisoformat(identity[key].replace("Z", "+00:00")) - timedelta(seconds=1000)
        identity[key] = old.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    with pytest.raises(ProcessDeadline):
        encode(source, output, identity)
    assert list(native_directory.iterdir()) == [source]


@pytest.mark.parametrize("fault", ["low-bit-flac", "truncated-depth-flac", "shifted-output-coverage"])
def test_pcm24_aiff_native_output_verification_refuses_corruption(native_directory, tmp_path, monkeypatch, fault):
    from dataclasses import replace

    source, output, identity, little, _ = make_media(native_directory, 44100, 264600, duration=6000, offset=3)
    other = tmp_path / "other.flac"
    if fault != "shifted-output-coverage":
        changed = bytearray(little)
        changed[0] ^= 1
        depth = "s16" if fault == "truncated-depth-flac" else "s32"
        subprocess.run([settings.ffmpeg_path, "-nostdin", "-v", "error", "-threads", "2", "-f", "s24le", "-ar", "44100",
                        "-ac", "2", "-i", "pipe:0", "-c:a", "flac", "-threads", "2", "-sample_fmt", depth,
                        "-bits_per_raw_sample", "16" if depth == "s16" else "24", str(other)], input=changed, check=True)
    actual = runner.run_managed

    def corrupt(command, **options):
        result = actual(command, **options)
        if fault == "shifted-output-coverage" and "framehash" in command and str(output) in command:
            lines = result.stdout.decode("ascii").splitlines(keepends=True)
            first = next(index for index, line in enumerate(lines) if not line.startswith("#"))
            fields = lines[first].split(",")
            fields[2] = "1"
            lines[first] = ",".join(fields)
            return replace(result, stdout="".join(lines).encode())
        if fault != "shifted-output-coverage" and command[-1] == str(output):
            shutil.copyfile(other, output)
        return result

    monkeypatch.setattr(runner, "run_managed", corrupt)
    with pytest.raises(runner.RenditionFailure, match="^output_invalid$"):
        encode(source, output, identity)
    assert list(native_directory.iterdir()) == [source]
