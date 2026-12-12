"""Bounded source verification and encoding of signed FLAC and Opus listening profiles.

The trusted job layer allocates local files; uploaded data never supplies paths,
executables, switches or a codec catalog. Canonical bindings own wire validation.
"""

from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import struct
import threading
import time

from .env import settings
from .rendition_opus import read_opus_timing, render_opus
from .rendition_aiff import InvalidAiffLayout, read_aiff_layout
from .managed_process import ProcessCanceled, ProcessDeadline, ProcessFailed, ProcessLimit, ProcessLimits, run_managed
from .rendition_models import AIFF_PROTOCOL_VERSIONS, validate_identity, validate_model


class RenditionFailure(RuntimeError):
    def __init__(self, code: str):
        self.code = validate_model("RenditionFailureCode", code)
        super().__init__(self.code)


@dataclass(frozen=True)
class RenditionInspection:
    checksum_sha256: str
    pcm_checksum_sha256: str
    size_bytes: int
    sample_rate_hz: int
    sample_count: int
    duration_ms: int
    channels: int = 2
    bit_depth: int = 16
    mime_type: str = "audio/flac"
    codec: str = "flac"
    max_sampled_owned_rss_bytes: int = 0
    elapsed_ms: int = 0

    protocol_version: str = "1"

    @property
    def metadata(self) -> dict:
        return validate_model("RenditionMetadata", {
            "mimeType": self.mime_type, "codec": self.codec,
            "sampleRateHz": self.sample_rate_hz, "channels": self.channels,
            "bitDepth": self.bit_depth, "sampleCount": self.sample_count,
            "durationMs": self.duration_ms, "sizeBytes": self.size_bytes,
        }, protocol_version=self.protocol_version)


@dataclass(frozen=True)
class OpusInspection:
    checksum_sha256: str
    size_bytes: int
    pre_skip: int
    final_granule: int
    max_sampled_owned_rss_bytes: int
    elapsed_ms: int

    protocol_version: str = "3"

    @property
    def metadata(self) -> dict:
        return validate_model("RenditionMetadata", {
            "mimeType": "audio/ogg", "codec": "opus", "channels": 2, "sampleRateHz": 48000,
            "preSkipFrames": self.pre_skip, "finalGranulePosition": self.final_granule, "sizeBytes": self.size_bytes,
        }, protocol_version=self.protocol_version)


def _check(canceled: threading.Event, deadline: float) -> None:
    if canceled.is_set():
        raise ProcessCanceled()
    if time.monotonic() >= deadline:
        raise ProcessDeadline("Rendition processing deadline exceeded")


@contextmanager
def _readonly(path: Path):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1:
            raise OSError("Invalid private media allocation")
        with os.fdopen(descriptor, "rb", closefd=False) as source:
            yield source, info
    finally:
        os.close(descriptor)


def _checksum(path: Path, maximum: int, canceled: threading.Event, deadline: float) -> tuple[str, int]:
    checksum = hashlib.sha256()
    total = 0
    with _readonly(path) as (source, info):
        if not 0 < info.st_size <= maximum:
            raise ProcessLimit("Rendition file byte limit exceeded")
        while True:
            _check(canceled, deadline)
            block = source.read(65536)
            if not block:
                break
            total += len(block)
            if total > maximum:
                raise ProcessLimit("Rendition file byte limit exceeded")
            checksum.update(block)
    return checksum.hexdigest(), total


def _allocations(source: Path, destination: Path) -> tuple[Path, Path]:
    if not source.is_absolute() or not destination.is_absolute() or ".." in source.parts or ".." in destination.parts:
        raise RenditionFailure("processing_failed")
    directory = source.parent
    info = directory.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise RenditionFailure("processing_failed")
    directory = directory.resolve(strict=True)
    if destination.parent.resolve(strict=True) != directory:
        raise RenditionFailure("processing_failed")
    decoded = directory / ".rendition-decoded.pcm"
    if source.resolve(strict=True) == destination or source.name == decoded.name:
        raise RenditionFailure("processing_failed")
    if os.path.lexists(destination) or os.path.lexists(decoded):
        raise RenditionFailure("processing_failed")
    with _readonly(source):
        pass
    # Fixed source/output/raw decode allocation bounds the production footprint.
    # Extra existing media is not silently admitted as another codec workspace.
    pending = [directory]
    entries = 0
    while pending:
        current = pending.pop()
        for path in current.iterdir():
            entries += 1
            info = path.lstat()
            if entries > 256 or info.st_uid != os.getuid():
                raise RenditionFailure("processing_limit")
            if stat.S_ISDIR(info.st_mode):
                pending.append(path)
            elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                if path != directory / source.name and info.st_size > 65536:
                    raise RenditionFailure("processing_limit")
            else:
                raise RenditionFailure("processing_failed")
    return directory, decoded


def _packed_wave(source: Path, expected: dict, canceled, deadline):
    with _readonly(source) as (wav, info):
        size = info.st_size
        if wav.read(12) != b"RIFF" + struct.pack("<I", size - 8) + b"WAVE":
            raise RenditionFailure("source_integrity_failed")
        seen_format = seen_data = False
        count = 0
        while wav.tell() < size:
            _check(canceled, deadline)
            header = wav.read(8)
            count += 1
            if len(header) != 8 or count > 64:
                raise RenditionFailure("source_integrity_failed")
            kind, length = struct.unpack("<4sI", header)
            end = wav.tell() + length + length % 2
            if end > size:
                raise RenditionFailure("source_integrity_failed")
            if kind == b"fmt ":
                if seen_format or length != 16 or wav.read(16) != struct.pack("<HHIIHH",1,2,48000,288000,6,24):
                    raise RenditionFailure("source_integrity_failed")
                seen_format = True
            elif kind == b"data":
                if not seen_format or seen_data or length != expected["sampleCount"] * 6:
                    raise RenditionFailure("source_integrity_failed")
                seen_data = True
                remaining, digest = length, hashlib.sha256()
                while remaining:
                    _check(canceled, deadline)
                    block = wav.read(min(65536,remaining))
                    if not block:
                        raise RenditionFailure("source_integrity_failed")
                    digest.update(block)
                    remaining -= len(block)
                if digest.hexdigest() != expected["pcmChecksumSha256"]:
                    raise RenditionFailure("source_integrity_failed")
            elif kind != b"JUNK":
                raise RenditionFailure("source_integrity_failed")
            wav.seek(end)
        if not seen_data:
            raise RenditionFailure("source_integrity_failed")


def _pcm24be_sha256(read, remaining: int, *, checkpoint):
    """Hash only the signed PCM words, in packed little-endian order."""
    digest = hashlib.sha256()
    tail = b""
    while remaining:
        checkpoint()
        block = read(min(65536, remaining))
        if not block:
            raise RenditionFailure("source_integrity_failed")
        remaining -= len(block)
        block = tail + block
        aligned = len(block) - len(block) % 3
        tail = block[aligned:]
        normalized = bytearray(aligned)
        normalized[::3] = block[2:aligned:3]
        normalized[1::3] = block[1:aligned:3]
        normalized[2::3] = block[:aligned:3]
        digest.update(normalized)
    if tail:
        raise RenditionFailure("source_integrity_failed")
    return digest.hexdigest()


def _packed_aiff(source: Path, expected: dict, canceled, deadline, *, protocol_version):
    with _readonly(source) as (aiff, info):
        def read_at(offset, length):
            _check(canceled, deadline)
            aiff.seek(offset)
            return aiff.read(length)
        try:
            layout = read_aiff_layout(info.st_size, read_at, protocol_version=protocol_version)
        except InvalidAiffLayout:
            raise RenditionFailure("source_integrity_failed") from None
        if any(layout[key] != expected[key] for key in ("sampleRateHz", "sampleCount", "channels", "bitDepth")):
            raise RenditionFailure("source_integrity_failed")
        aiff.seek(layout["pcmOffset"])
        if protocol_version == "6":
            actual = _pcm24be_sha256(aiff.read, layout["pcmBytes"], checkpoint=lambda: _check(canceled, deadline))
            if actual != expected["pcmChecksumSha256"]:
                raise RenditionFailure("source_integrity_failed")
            return
        remaining, digest = layout["pcmBytes"], hashlib.sha256()
        while remaining:
            _check(canceled, deadline)
            block = aiff.read(min(65536, remaining))
            if not block or len(block) % 4:
                raise RenditionFailure("source_integrity_failed")
            # Swap representation only, independently of native decode. Signed
            # extremes and every low bit remain unchanged on either host endian.
            normalized = bytearray(len(block))
            normalized[::2], normalized[1::2] = block[1::2], block[::2]
            digest.update(normalized)
            remaining -= len(block)
        if digest.hexdigest() != expected["pcmChecksumSha256"]:
            raise RenditionFailure("source_integrity_failed")


def _streaminfo(header, frames, *, rate=48000, depth=24):
    if len(header) != 42 or header[:4] != b"fLaC" or header[4] & 127 or int.from_bytes(header[5:8],"big") != 34:
        raise RenditionFailure("output_invalid")
    fields = int.from_bytes(header[18:26],"big")
    if fields >> 44 != rate or (fields >> 41) & 7 != 1 or (fields >> 36) & 31 != depth - 1 or fields & ((1<<36)-1) != frames:
        raise RenditionFailure("output_invalid")


def _runtime() -> tuple[str, str, dict]:
    paths = [Path(settings.ffmpeg_path), Path(settings.ffprobe_path)]
    if any(not path.is_absolute() or not path.is_file() or not os.access(path, os.X_OK) for path in paths):
        raise RenditionFailure("processing_failed")
    environment = {"PATH": os.pathsep.join([str(p.parent) for p in paths] + [os.defpath]), "LC_ALL": "C"}
    return str(paths[0]), str(paths[1]), environment


def encode_rendition(
    identity: dict, source: Path, destination: Path, *, deadline: float, canceled: threading.Event,
) -> RenditionInspection | OpusInspection:
    """Produce and verify the explicitly signed profile, retaining output only on success.

    All paths come from the trusted job allocator, within one private directory.
    Source bytes/decoded PCM/rate/channel/frame identity are verified before
    encoding and source bytes again afterward. A new full raw decode verifies
    sample coverage independently. FLAC also requires bit-exact PCM equality.
    """
    started = time.monotonic()
    owned = []
    success = False
    source, destination = Path(source), Path(destination)
    try:
        try:
            identity = validate_identity(identity)
        except (ValueError, TypeError, KeyError):
            raise RenditionFailure("source_integrity_failed") from None
        if not math.isfinite(deadline):
            raise RenditionFailure("processing_failed")
        policy = identity["policy"]
        remaining = datetime.fromisoformat(identity["deadlineAt"].replace("Z", "+00:00")).timestamp() - time.time()
        deadline = min(deadline, started + policy["encodeBudgetMs"] / 1000, time.monotonic() + remaining)
        _check(canceled, deadline)
        directory, decoded = _allocations(source, destination)
        owned = [destination, decoded]
        limits = ProcessLimits(
            studio_workspace=identity["protocolVersion"] == "4",
            max_file_bytes=policy["maxOutputFileBytes"],
            max_scratch_bytes=policy["maxTemporaryBytes"],
            # The job permits one main operation and one heartbeat control
            # operation concurrently. Each owns half the signed job threshold.
            max_rss_bytes=policy["sampledProcessGroupRssStopBytes"] // 2,
            max_capture_bytes=policy["maxSignedResponseBytes"],
            max_threads=policy["maxThreads"], poll_interval_seconds=policy["rssSampleIntervalMs"] / 1000,
        )
        expected = identity["source"]
        version = identity["protocolVersion"]
        compact = version in ("3", "4")
        pcm24 = version in ("2", "3", "4", "6")
        aiff = version in AIFF_PROTOCOL_VERSIONS
        strict_geometry = pcm24 or aiff
        source_format = "aiff" if aiff else "wav"
        depth = 24 if pcm24 else 16
        codec = "pcm_s24le" if pcm24 else "pcm_s16le"
        source_codec = f"pcm_s{depth}be" if aiff else codec
        sample_fmt = "s32" if pcm24 else "s16"
        source_limit = policy["maxInputFileBytes"]
        decode_limit = policy["maxDecodedFileBytes"]
        original_checksum, size = _checksum(source, source_limit, canceled, deadline)
        if original_checksum != expected["checksumSha256"] or size != expected["sizeBytes"]:
            raise RenditionFailure("source_integrity_failed")
        if aiff:
            _packed_aiff(source, expected, canceled, deadline, protocol_version=version)
        elif pcm24:
            _packed_wave(source,expected,canceled,deadline)
        ffmpeg, ffprobe, environment = _runtime()
        peaks = []

        def execute(command: list[str], *, capture=False, encoded_limit=None, decoded_output=False):
            _check(canceled, deadline)
            operation_limits = replace(limits, max_child_file_bytes=min(limits.max_file_bytes, encoded_limit)) if encoded_limit is not None else limits
            if limits.studio_workspace and decoded_output:
                operation_limits = replace(limits, studio_write_role="decoded")
            result = run_managed(command, directory=directory, environment=environment,
                                 deadline=deadline, canceled=canceled, limits=operation_limits, capture_stdout=capture)
            peaks.append(result.peak_group_rss_bytes)
            return result.stdout

        def probe_audio(path: Path, *, container: str, codec: str, failure: str):
            try:
                probe = json.loads(execute([
                    ffprobe, "-v", "error", "-threads", "2", "-protocol_whitelist", "file,pipe", "-f", container,
                    *([] if strict_geometry else ["-select_streams","a:0"]), "-show_entries",
                    "stream=codec_type,codec_name,sample_fmt,sample_rate,channels,bits_per_sample,bits_per_raw_sample,time_base,start_pts,duration_ts",
                    "-of", "json", str(path),
                ], capture=True))
                streams = probe["streams"]
                stream = streams[0]
                measured_depth = stream["bits_per_sample"] if codec.startswith("pcm_") else stream["bits_per_raw_sample"]
                if strict_geometry and (stream["codec_type"] != "audio" or stream["time_base"] != f"1/{expected['sampleRateHz']}" or int(stream.get("start_pts",0)) != 0 or int(stream["duration_ts"]) != expected["sampleCount"]):
                    raise RenditionFailure(failure)
                if (len(streams) != 1 or stream["codec_name"] != codec or stream["sample_fmt"] != sample_fmt
                        or int(stream["sample_rate"]) != expected["sampleRateHz"]
                        or stream["channels"] != 2 or int(measured_depth) != depth):
                    raise RenditionFailure(failure)
            except (ValueError, KeyError, TypeError, IndexError, ProcessFailed):
                raise RenditionFailure(failure) from None

        def decode_pcm(path: Path, container: str, failure: str) -> tuple[str, int]:
            try:
                execute([
                    ffmpeg, "-nostdin", "-v", "error", "-n", "-threads", "2", "-filter_threads", "2",
                    "-protocol_whitelist", "file,pipe", "-f", container, "-i", str(path), "-map", "0:a:0",
                    "-c:a", codec, "-threads", "2", "-f", "s24le" if pcm24 else "s16le", str(decoded),
                ], decoded_output=True)
                checksum, decoded_size = _checksum(decoded, decode_limit, canceled, deadline)
                if decoded_size != expected["sampleCount"] * (6 if pcm24 else 4) or checksum != expected["pcmChecksumSha256"]:
                    raise RenditionFailure(failure)
                if strict_geometry:
                    frames = expected["sampleCount"]
                    window = (frames + 511) // 512
                    coverage = execute([
                        ffmpeg, "-v","error","-xerror","-nostdin","-copyts","-threads","2","-filter_threads","2",
                        "-protocol_whitelist","file","-f",container,"-i",str(path),"-map","0:a:0",
                        "-af",f"asetnsamples=n={window}:p=0","-threads","2","-c:a",codec,"-f","framehash","-hash","sha256","-"
                    ],capture=True).decode("ascii").splitlines()
                    rows = [line.split(",") for line in coverage if not line.startswith("#")]
                    if f"#tb 0: 1/{expected['sampleRateHz']}" not in coverage or len(rows) != (frames+window-1)//window:
                        raise RenditionFailure(failure)
                    for index, row in enumerate(rows):
                        position = index * window
                        length = min(window,frames-position)
                        if len(row) != 6 or [part.strip() for part in row[:5]] != [str(v) for v in (0,position,position,length,length*(6 if pcm24 else 4))]:
                            raise RenditionFailure(failure)
                        if aiff and re.fullmatch(r"[0-9a-f]{64}", row[5].strip()) is None:
                            raise RenditionFailure(failure)
                return checksum, decoded_size
            except ProcessFailed:
                raise RenditionFailure(failure) from None

        # The same bounded decoder verifies canonical WAV including PCM16
        # WAVE_FORMAT_EXTENSIBLE; Python3.11 wave is not a competing parser.
        probe_audio(source, container=source_format, codec=source_codec, failure="source_integrity_failed")
        pcm_checksum, _ = decode_pcm(source, source_format, "source_integrity_failed")
        decoded.unlink()

        if compact:
            try:
                render_opus(ffmpeg, source, destination, expected["sampleCount"], identity["output"]["maxSizeBytes"], execute)
                with _readonly(destination) as (result, _):
                    pre_skip, final_granule = read_opus_timing(result, expected["sampleCount"],
                                                              checkpoint=lambda: _check(canceled, deadline))
            except (ValueError, ProcessFailed) as exc:
                raise RenditionFailure("output_invalid") from exc
        else:
            execute([
                ffmpeg, "-nostdin", "-v", "error", "-n", "-threads", "2", "-filter_threads", "2",
                "-protocol_whitelist", "file,pipe", "-f", source_format, "-i", str(source), "-map", "0:a:0",
                "-map_metadata", "-1", "-vn", "-c:a", "flac", "-sample_fmt", sample_fmt, *(["-bits_per_raw_sample","24"] if pcm24 else []), "-compression_level", "5",
                "-threads", "2", "-fs", str(identity["output"]["maxSizeBytes"]), "-f", "flac", str(destination),
            ])
        checksum_bound = min(identity["output"]["maxSizeBytes"], policy["maxOutputFileBytes"]) if compact else policy["maxOutputFileBytes"]
        encoded_checksum, output_size = _checksum(destination, checksum_bound, canceled, deadline)
        if output_size > identity["output"]["maxSizeBytes"]:
            raise RenditionFailure("processing_limit")
        if not compact:
            with _readonly(destination) as (result, _):
                if strict_geometry:
                    _streaminfo(result.read(42),expected["sampleCount"],rate=expected["sampleRateHz"],depth=depth)
                elif result.read(4) != b"fLaC":
                    raise RenditionFailure("output_invalid")
            probe_audio(destination, container="flac", codec="flac", failure="output_invalid")
            decoded_checksum, _ = decode_pcm(destination, "flac", "output_invalid")
        # The original and encoded object cannot change between validation and
        # handoff. Callback/API independently verifies its immutable object too.
        if _checksum(source, source_limit, canceled, deadline) != (original_checksum, size):
            raise RenditionFailure("source_integrity_failed")
        if _checksum(destination, checksum_bound, canceled, deadline) != (encoded_checksum, output_size):
            raise RenditionFailure("output_invalid")
        _check(canceled, deadline)
        if compact:
            inspection = OpusInspection(encoded_checksum, output_size, pre_skip, final_granule,
                                        max(peaks), int((time.monotonic() - started) * 1000), identity["protocolVersion"])
        else:
            inspection = RenditionInspection(
                checksum_sha256=encoded_checksum, pcm_checksum_sha256=decoded_checksum, size_bytes=output_size,
                sample_rate_hz=expected["sampleRateHz"], sample_count=expected["sampleCount"], duration_ms=expected["durationMs"],
                bit_depth=depth, protocol_version=identity["protocolVersion"],
                max_sampled_owned_rss_bytes=max(peaks), elapsed_ms=int((time.monotonic() - started) * 1000),
            )
        inspection.metadata  # Enforce canonical output/refinement before success.
        success = True
        return inspection
    except (ProcessCanceled, ProcessDeadline, RenditionFailure):
        raise
    except ProcessLimit:
        raise RenditionFailure("processing_limit") from None
    except (OSError, ValueError, ProcessFailed):
        raise RenditionFailure("processing_failed") from None
    finally:
        for path in owned:
            if path == destination and success:
                continue
            try:
                path.unlink(missing_ok=True)
            except OSError:
                raise RenditionFailure("processing_failed") from None
