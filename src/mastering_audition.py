"""Bounded native rendering for a previously authorized mastering audition."""

from dataclasses import replace
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import stat
import struct
from tempfile import TemporaryDirectory
from threading import Event
import time

from .managed_process import ProcessCanceled, ProcessDeadline, ProcessLimits, run_managed
from .rendition_models import _read_pinned, _schema, rounded_duration_ms

PROTOCOL_PATH = Path(__file__).with_name("contracts") / "mastering-audition-render.schema.json"
PROTOCOL_SHA256 = "624e5b219f19d7848341fc7e8803a8e659be06e4cddb859ce6070179b68fbbf8"
_PCM_GUID = bytes.fromhex("0100000000001000800000aa00389b71")
_MEASURED_OPTIONS = {
    "measured_I": "input_i",
    "measured_LRA": "input_lra",
    "measured_TP": "input_tp",
    "measured_thresh": "input_thresh",
    "offset": "target_offset",
}


class MasteringAuditionFailed(ValueError):
    """A request, input, or finalized render could not pass local verification."""


def _require(condition, message):
    if not condition:
        raise MasteringAuditionFailed(message)


def _checkpoint(canceled, deadline):
    if canceled.is_set():
        raise ProcessCanceled()
    if time.monotonic() >= deadline:
        raise ProcessDeadline("Mastering audition deadline exceeded")


def _read_owned(path, maximum):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        _require(
            stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid()
            and info.st_nlink == 1 and 0 < info.st_size <= maximum,
            "Invalid mastering file allocation",
        )
        data = stream.read(maximum + 1)
        _require(len(data) == info.st_size, "Mastering file changed during read")
        return data


def _wave(data, rate, depth, limits):
    _require(
        len(data) >= 44 and data[:12] == b"RIFF" + struct.pack("<I", len(data) - 8) + b"WAVE",
        "Invalid mastering RIFF container",
    )
    cursor, chunks, found_format, pcm = 12, 0, False, None
    align = 2 * depth // 8
    while cursor < len(data):
        chunks += 1
        _require(chunks <= 64 and cursor + 8 <= len(data), "Invalid mastering RIFF chunk")
        name, length = struct.unpack_from("<4sI", data, cursor)
        start = cursor + 8
        end = start + length
        cursor = end + length % 2
        _require(cursor <= len(data), "Truncated mastering RIFF chunk")
        if name == b"fmt ":
            _require(not found_format and length in (16, 40), "Invalid mastering PCM format")
            tag, channels, sample_rate, byte_rate, block, bits = struct.unpack_from("<HHIIHH", data, start)
            if length == 40:
                extension, valid, mask = struct.unpack_from("<HHI", data, start + 16)
                _require(
                    tag == 0xFFFE and extension == 22 and valid == depth and mask in (0, 3)
                    and data[start + 24:end] == _PCM_GUID,
                    "Unsupported extensible mastering PCM",
                )
            else:
                _require(tag == 1, "Unsupported mastering PCM encoding")
            _require(
                (channels, sample_rate, byte_rate, block, bits) == (2, rate, rate * align, align, depth),
                "Unexpected mastering PCM geometry",
            )
            found_format = True
        elif name == b"data":
            _require(found_format and pcm is None and length > 0 and length % align == 0,
                     "Invalid mastering PCM data")
            pcm = memoryview(data)[start:end]
        elif name not in (b"JUNK", b"LIST", b"bext"):
            raise MasteringAuditionFailed("Unsupported mastering RIFF chunk")
    _require(pcm is not None and len(data) - len(pcm) <= limits["maxWavHeaderBytes"],
             "Unexpected mastering WAV overhead")
    frames = len(pcm) // align
    _require(frames <= limits["maxFrames"], "Mastering frame limit exceeded")
    return frames, sha256(pcm).hexdigest()


def _readback(report):
    summary = report.decode("utf-8", errors="strict").rsplit("Summary:", 1)
    _require(len(summary) == 2, "Final mastering measurements are missing")
    loudness = re.search(r"\bI:\s*(-?[0-9.]+) LUFS", summary[1])
    peak = re.search(r"\bPeak:\s*(-?[0-9.]+) dBFS", summary[1])
    _require(bool(loudness and peak), "Final mastering measurements are missing")
    return float(loudness[1]), float(peak[1])


def _seal_file(path, data, mode):
    with path.open("xb") as stream:
        stream.write(data)
    path.chmod(mode)


def render_mastering_audition(request, directory, engine, *, deadline: float, canceled: Event):
    """Render source.wav to a new audition.wav in the caller's private allocation."""
    contract = json.loads(_read_pinned(PROTOCOL_PATH, PROTOCOL_SHA256))
    profile, limits = contract["x-mastering-profile"], contract["x-mastering-limits"]
    request_schema, result_schema = contract["anyOf"]
    request = _schema(request, request_schema, contract.get("$defs", {}))
    _require(math.isfinite(deadline), "Invalid mastering deadline")
    deadline = min(deadline, time.monotonic() + limits["maxProcessMs"] / 1_000)
    _checkpoint(canceled, deadline)

    directory, engine = Path(directory), Path(engine)
    _require(directory.is_absolute() and engine.is_absolute(), "Mastering paths must be absolute")
    info = directory.lstat()
    _require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077,
             "Mastering scratch must be private")
    directory = directory.resolve(strict=True)
    caller_source, destination = directory / "source.wav", directory / "audition.wav"
    _require({path.name for path in directory.iterdir()} == {"source.wav"},
             "Unexpected contents in mastering scratch")
    _require(engine.parent.resolve(strict=True) != directory and os.access(engine, os.X_OK),
             "Mastering engine must use a separate trusted allocation")

    expected = request["source"]
    rate = expected["sampleRateHz"]
    original = _read_owned(caller_source, limits["maxSourceBytes"])
    _require(len(original) == expected["sizeBytes"] and sha256(original).hexdigest() == expected["checksumSha256"],
             "Mastering original bytes changed")
    frames, _ = _wave(original, rate, expected["bitDepth"], limits)
    _require(rounded_duration_ms(frames, rate) == expected["durationMs"], "Mastering original duration changed")
    executable = _read_owned(engine, 64 * 1024 * 1024)
    _require(sha256(executable).hexdigest() == profile["nativeEngineSha256"], "Unexpected mastering engine bytes")
    process_limits = ProcessLimits(
        max_file_bytes=max(limits["maxSourceBytes"], limits["maxOutputBytes"], len(executable)),
        max_scratch_bytes=limits["maxSourceBytes"] + limits["maxOutputBytes"] + len(executable) + 65_536,
        max_rss_bytes=256 * 1024 * 1024,
        max_capture_bytes=16_384,
    )
    published = None
    succeeded = False
    try:
        # The child only receives private, read-only files created from the
        # verified bytes. It never reopens a caller-provided pathname.
        with TemporaryDirectory(prefix=".mastering-", dir=directory) as allocated:
            private = Path(allocated)
            pinned_engine, source_path = private / "ffmpeg", private / "source.wav"
            _seal_file(pinned_engine, executable, 0o500)
            _seal_file(source_path, original, 0o400)
            del executable, original
            rendered_path = private / "audition.wav"
            result = _render_snapshot(
                request, contract, result_schema, frames, pinned_engine, source_path, rendered_path,
                process_limits, canceled, deadline,
            )
            _require(sha256(_read_owned(caller_source, limits["maxSourceBytes"])).hexdigest() == expected["checksumSha256"],
                     "Mastering original changed during render")
            _checkpoint(canceled, deadline)
            rendered_path.chmod(0o400)
            identity = rendered_path.stat()
            os.link(rendered_path, destination, follow_symlinks=False)
            published = (identity.st_dev, identity.st_ino)
        # Cleanup and schema verification both precede commitment of the result.
        _checkpoint(canceled, deadline)
        succeeded = True
        return result
    finally:
        if published is not None and not succeeded:
            try:
                identity = destination.lstat()
            except FileNotFoundError:
                pass
            else:
                if (identity.st_dev, identity.st_ino) == published:
                    destination.unlink()


def _render_snapshot(request, contract, result_schema, frames, engine, source_path, destination,
                     process_limits, canceled, deadline):
    profile, limits = contract["x-mastering-profile"], contract["x-mastering-limits"]
    rate = request["source"]["sampleRateHz"]
    directory = source_path.parent
    report = directory / "readback.log"

    def run(path, options, *, capture=False, readback=False):
        _checkpoint(canceled, deadline)
        environment = {"PATH": os.defpath, "LC_ALL": "C"}
        if readback:
            environment["FFREPORT"] = "file=readback.log:level=32"
        command = [
            str(engine), "-hide_banner", "-nostats", "-nostdin", "-xerror", "-n",
            "-v", "info" if readback else "error", "-threads", "2", "-filter_threads", "2",
            "-protocol_whitelist", "file,pipe", "-f", "wav", "-i", str(path), "-map", "0:a:0",
            *options,
        ]
        return run_managed(
            command, directory=directory, environment=environment, deadline=deadline, canceled=canceled,
            limits=replace(process_limits, max_child_file_bytes=65_536 if readback else limits["maxOutputBytes"]),
            capture_stdout=capture,
        ).stdout

    filter_spec = (
        f"loudnorm=I={profile['integratedLufs']}:TP={profile['truePeakDbtp']}:LRA={profile['loudnessRangeLu']}"
        ":print_format=json:stats_file=-"
    )
    measured = json.loads(run(source_path, ["-af", filter_spec, "-f", "null", "-"], capture=True))
    parameters = {key: float(measured[metric]) for key, metric in _MEASURED_OPTIONS.items()}
    _require(all(math.isfinite(value) for value in parameters.values()), "Mastering original has no usable signal")
    measured_options = ":".join(f"{key}={value}" for key, value in parameters.items())
    rendered = json.loads(run(source_path, [
        "-af", f"{filter_spec}:{measured_options}:linear=true",
        "-ar", str(rate), "-c:a", "pcm_s24le", "-map_metadata", "-1", "-f", "wav", str(destination),
    ], capture=True))
    output = _read_owned(destination, limits["maxOutputBytes"])
    count, pcm_sha = _wave(output, rate, profile["outputBitDepth"], limits)
    _require(count == frames, "Mastering render changed the original frame count")
    run(destination, ["-af", "ebur128=peak=true:framelog=verbose", "-f", "null", "-"], readback=True)
    loudness, peak = _readback(_read_owned(report, 65_536))
    _require(_read_owned(destination, limits["maxOutputBytes"]) == output, "Mastering output changed during readback")
    return _schema({
        **{key: request[key] for key in ("id", "versionId", "profileRevision", "sourceVersionRevision")},
        "kind": "mastering-audition-render-result-v1",
        "sourceChecksumSha256": request["source"]["checksumSha256"],
        "mode": rendered["normalization_type"],
        "output": {
            "checksumSha256": sha256(output).hexdigest(), "pcmChecksumSha256": pcm_sha,
            "sizeBytes": len(output), "sampleCount": count, "sampleRateHz": rate,
            "bitDepth": profile["outputBitDepth"], "mimeType": profile["outputMimeType"], "channels": 2,
            "integratedLufs": loudness, "truePeakDbtp": peak,
        },
    }, result_schema, contract.get("$defs", {}))
