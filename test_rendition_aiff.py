"""RND-5 cross-language vectors and independent native PCM observations.

Sparse header fixtures exercise the canonical envelope without allocating a
64-MiB file. Native cases use real allocated AIFF bytes and the production owner.
No inference packages, provider account, or hosted acceptance are involved.
"""

import copy
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import threading
import time

import pytest

from test_fixture_paths import CONTRACTS
from src import rendition_models as models
from src.security import create_hmac_signature, verify_hmac_signature


RELEASE = json.loads((CONTRACTS / "fixtures/rendition-protocol-v5.json").read_bytes())
LAYOUTS = json.loads((CONTRACTS / "fixtures/rendition-aiff-layout-v5.json").read_bytes())


def vector(name):
    return copy.deepcopy(next(item for item in RELEASE["cases"] if item["name"] == name))


@pytest.mark.parametrize("item", RELEASE["cases"], ids=lambda item: item["name"])
def test_aiff_all_canonical_signed_families_validate(item):
    name = item["schema"].replace("RenditionV5", "Rendition")
    assert models.parse_model(name, item["rawBody"].encode(), protocol_version="5") == item["payload"]


@pytest.mark.parametrize("item", RELEASE["negativePayloads"], ids=lambda item: item["name"])
def test_aiff_canonical_negative_payloads_fail_closed(item):
    with pytest.raises(models.RenditionProtocolError):
        models.validate_model(item["schema"].replace("RenditionV5", "Rendition"), item["payload"], protocol_version="5")


@pytest.mark.parametrize("item", RELEASE["cases"], ids=lambda item: item["name"])
def test_aiff_actual_signing_matches_independent_exact_utf8(item):
    body = item["rawBody"].encode()
    signed = RELEASE["timestamp"].encode() + b"." + body
    signature = "sha256=" + hmac.new(RELEASE["secret"].encode(), signed, hashlib.sha256).hexdigest()
    assert body.hex() == item["bodyUtf8Hex"]
    assert signed.hex() == item["signedUtf8Hex"]
    assert signature == item["signature"]
    assert "sha256=" + create_hmac_signature(body, RELEASE["timestamp"], RELEASE["secret"]) == signature
    assert verify_hmac_signature(body, signature, RELEASE["timestamp"], secret=RELEASE["secret"], now=int(RELEASE["timestamp"]))


@pytest.mark.parametrize("item", RELEASE["authenticationCases"], ids=lambda item: item["name"])
def test_aiff_all_canonical_authentication_vectors_include_byte_changes_and_expiry(item):
    assert verify_hmac_signature(item["rawBody"].encode(), item["signature"], item["timestamp"],
                                 secret=RELEASE["secret"], now=int(RELEASE["timestamp"])) is (item["expected"] == "valid")


def test_aiff_installed_artifacts_are_exact_canonical_bytes():
    folder = Path(models.__file__).with_name("contracts")
    assert (folder / "rendition-protocol-v5.schema.json").read_bytes() == (CONTRACTS / "openapi/rendition-protocol-v5.schema.json").read_bytes()
    assert (folder / "RND-5-v1.manifest.json").read_bytes() == (CONTRACTS / "docs/releases/RND-5-v1.manifest.json").read_bytes()
    models.verify_aiff_release()


@pytest.mark.parametrize("version", ["1", "2", "3", "4"])
def test_aiff_identity_cannot_be_validated_as_a_previous_family(version):
    with pytest.raises(models.RenditionProtocolError):
        models.validate_model("RenditionIdentity", vector("enqueue")["payload"]["identity"], protocol_version=version)


@pytest.mark.parametrize("rate,frames,duration", [(44100, 264600, 6000), (48000, 288024, 6001), (48000, 384120, 8002), (48000, 384456, 8009)])
def test_aiff_source_duration_keeps_canonical_double_operation_order(rate, frames, duration):
    source = vector("enqueue")["payload"]["identity"]["source"]
    source.update(sampleRateHz=rate, sampleCount=frames, durationMs=duration, sizeBytes=frames * 4 + 54)
    assert models.validate_model("RenditionSource", source, protocol_version="5")["durationMs"] == duration
    source["durationMs"] = duration + 1
    with pytest.raises(models.RenditionProtocolError):
        models.validate_model("RenditionSource", source, protocol_version="5")


@pytest.mark.parametrize("change", [
    {"sizeBytes": 1058455}, {"sizeBytes": 1058452}, {"sizeBytes": 1123938},
    {"sampleCount": 264599, "sizeBytes": 1058450},
    {"sampleCount": 16758001, "durationMs": 380000, "sizeBytes": 67032058},
])
def test_aiff_source_refinements_refuse_exact_envelope_violations(change):
    source = vector("enqueue")["payload"]["identity"]["source"]
    source.update(change)
    with pytest.raises(models.RenditionProtocolError):
        models.validate_model("RenditionSource", source, protocol_version="5")


@pytest.mark.parametrize("rate,frames,duration", [
    (44100, 16_758_000, 380_000),
    (48000, 16_777_216, 349_525),
])
def test_aiff_standalone_output_metadata_uses_the_exact_frame_limit(rate, frames, duration):
    metadata = vector("completed")["payload"]["output"]["metadata"]
    metadata.update(sampleRateHz=rate, sampleCount=frames, durationMs=duration)
    assert models.validate_model("RenditionMetadata", metadata, protocol_version="5") == metadata
    # One more frame has the same rounded milliseconds. At 48 kHz the
    # decoded bytes, not duration, are what exceed the manifest's budget.
    with pytest.raises(models.RenditionProtocolError):
        models.validate_model("RenditionMetadata", {**metadata, "sampleCount": frames + 1}, protocol_version="5")


@pytest.mark.parametrize("rate,frames,duration", [
    (44100, 16_758_000, 380_000),
    (48000, 16_777_216, 349_525),
])
def test_aiff_timeline_refinement_uses_the_exact_frame_limit(rate, frames, duration):
    timeline = {
        "mode": "identity",
        "sampleRateHz": rate,
        "sourceSampleCount": frames,
        "sourceDurationMs": duration,
    }
    models._invariants(timeline, "5")
    with pytest.raises(models.RenditionProtocolError):
        models._invariants({**timeline, "sourceSampleCount": frames + 1}, "5")


def test_aiff_worker_flag_defaults_off(monkeypatch):
    from src.env import Settings
    monkeypatch.delenv("RENDITIONS_AIFF_ENABLED", raising=False)
    assert Settings(_env_file=None).renditions_aiff_enabled is False


@pytest.mark.parametrize("item", LAYOUTS["cases"], ids=lambda item: item["name"])
def test_aiff_sparse_layout_vectors_match_canonical_header_only_reader(item):
    from src.rendition_aiff import InvalidAiffLayout, read_aiff_layout

    def read_at(offset, length):
        assert 0 < length <= 18 and offset + length <= item["sizeBytes"]
        if item["expected"] == "supported":
            pcm = item["layout"]
            assert offset + length <= pcm["pcmOffset"] or offset >= pcm["pcmOffset"] + pcm["pcmBytes"]
        result = bytearray(length)
        for record in item["records"]:
            raw = bytes.fromhex(record["hex"])
            start, end = max(offset, record["offset"]), min(offset + length, record["offset"] + len(raw))
            if start < end:
                result[start-offset:end-offset] = raw[start-record["offset"]:end-record["offset"]]
        return bytes(result)

    if item["expected"] == "supported":
        assert read_aiff_layout(item["sizeBytes"], read_at) == item["layout"]
    else:
        with pytest.raises(InvalidAiffLayout):
            read_aiff_layout(item["sizeBytes"], read_at)


def test_aiff_header_reader_preserves_io_and_cancellation_failure():
    from src.rendition_aiff import read_aiff_layout
    fault = InterruptedError("controlled physical read canceled")
    def read_at(_offset, _length):
        raise fault
    with pytest.raises(InterruptedError) as raised:
        read_aiff_layout(1058454, read_at)
    assert raised.value is fault


def make_aiff(rate=44100, frames=None, *, offset=3, metadata=True):
    """Independent bytes; no production parser, encoder, or duration helper."""
    frames = rate * 6 + 123 if frames is None else frames
    signed_samples = (-32768, 32767, -1, 1, 0x1234, -0x2345, 7, -9)
    little = bytearray((struct.pack("<8h", *signed_samples) * ((frames + 3) // 4))[:frames * 4])
    little[:8] = struct.pack("<4h", -31001, 30003, -29999, 29009)
    little[-8:] = struct.pack("<4h", 27001, -26003, 25013, -24019)
    big = bytearray(len(little))
    big[::2], big[1::2] = little[1::2], little[::2]
    rate_bytes = bytes.fromhex("400eac44000000000000" if rate == 44100 else "400ebb80000000000000")
    comm = b"COMM" + struct.pack(">IHIH", 18, 2, frames, 16) + rate_bytes
    sound = struct.pack(">II", offset, 0) + b"x" * offset + big
    ssnd = b"SSND" + struct.pack(">I", len(sound)) + sound + (b"\x7f" if len(sound) % 2 else b"")
    chunks = (b"NAME\0\0\0\x03mix\x5a" if metadata else b"") + comm + ssnd
    return b"FORM" + struct.pack(">I", len(chunks) + 4) + b"AIFF" + chunks, bytes(little)


@pytest.mark.parametrize("fault", ["aifc", "form-length", "channels", "depth", "rate", "ssnd-offset", "ssnd-block", "duplicate-comm", "duplicate-ssnd", "chunk-count", "truncated"])
def test_aiff_malformed_native_headers_are_refused(fault):
    from src.rendition_aiff import InvalidAiffLayout, read_aiff_layout
    raw, _ = make_aiff(frames=264600, offset=0, metadata=False)
    raw = bytearray(raw)
    if fault == "aifc": raw[8:12] = b"AIFC"
    elif fault == "form-length": raw[4:8] = struct.pack(">I", len(raw))
    elif fault == "channels": raw[20:22] = struct.pack(">H", 1)
    elif fault == "depth": raw[26:28] = struct.pack(">H", 24)
    elif fault == "rate": raw[28:38] = bytes(10)
    elif fault == "ssnd-offset": raw[46:50] = struct.pack(">I", len(raw))
    elif fault == "ssnd-block": raw[50:54] = struct.pack(">I", 4)
    elif fault == "duplicate-comm": raw.extend(raw[12:38])
    elif fault == "duplicate-ssnd": raw.extend(b"SSND\0\0\0\x08" + bytes(8))
    elif fault == "chunk-count": raw.extend(b"JUNK\0\0\0\0" * 63)
    elif fault == "truncated": raw.pop()
    if fault in ("duplicate-comm", "duplicate-ssnd", "chunk-count", "truncated"):
        raw[4:8] = struct.pack(">I", len(raw) - 8)
    with pytest.raises(InvalidAiffLayout):
        read_aiff_layout(len(raw), lambda start, length: bytes(raw[start:start + length]))


def fresh_identity(raw, little, rate, frames, duration):
    identity = vector("enqueue")["payload"]["identity"]
    now = datetime.now(timezone.utc).replace(microsecond=0)
    for key, seconds in (("createdAt", 0), ("deadlineAt", 180), ("deliveryDeadlineAt", 600), ("retainUntil", 86580)):
        identity[key] = (now + timedelta(seconds=seconds)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    identity["source"].update(checksumSha256=hashlib.sha256(raw).hexdigest(), pcmChecksumSha256=hashlib.sha256(little).hexdigest(),
                              sampleRateHz=rate, sampleCount=frames, durationMs=duration, sizeBytes=len(raw))
    return identity


@pytest.mark.parametrize("rate,offset", [(44100, 3), (48000, 65000)])
def test_aiff_actual_worker_preserves_every_signed_pcm16_sample_and_original(tmp_path, monkeypatch, rate, offset):
    from src.env import settings
    from src.rendition_runner import encode_rendition
    raw, little = make_aiff(rate, offset=offset)
    source, output = tmp_path / "source.aiff", tmp_path / "prepared.flac"
    source.write_bytes(raw)
    source.chmod(0o600)
    os.chmod(tmp_path, 0o700)
    for tool in ("ffmpeg", "ffprobe"):
        path = shutil.which(tool)
        assert path, "Native AIFF acceptance requires the configured codec runtime"
        monkeypatch.setattr(settings, tool + "_path", path)
    identity = fresh_identity(raw, little, rate, rate * 6 + 123, 6003)
    info = encode_rendition(identity, source, output, deadline=time.monotonic() + 60, canceled=threading.Event())
    decoded = subprocess.check_output([settings.ffmpeg_path, "-nostdin", "-v", "error", "-f", "flac", "-i", str(output), "-c:a", "pcm_s16le", "-f", "s16le", "-"])
    assert decoded == little
    assert info.metadata == {"mimeType": "audio/flac", "codec": "flac", "channels": 2, "bitDepth": 16,
                             "sampleRateHz": rate, "sampleCount": rate * 6 + 123, "durationMs": 6003, "sizeBytes": output.stat().st_size}
    assert info.pcm_checksum_sha256 == hashlib.sha256(little).hexdigest()
    assert info.checksum_sha256 == hashlib.sha256(output.read_bytes()).hexdigest()
    assert source.read_bytes() == raw
    assert sorted(path.name for path in tmp_path.iterdir()) == ["prepared.flac", "source.aiff"]
