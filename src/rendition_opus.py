"""Inspect the single logical Ogg stream produced by the compact listening encoder."""
from collections.abc import Callable
from pathlib import Path
import stat
import struct
from typing import BinaryIO

# In Ogg, the header bytes (with a zeroed checksum) and segment data use a forward CRC.
# The native decoder separately verifies that the stream produces the expected frames.
def _crc_entry(byte: int) -> int:
    value = byte << 24
    for _ in range(8):
        value = ((value << 1) ^ (0x04C11DB7 if value & 0x80000000 else 0)) & 0xFFFFFFFF
    return value


_CRC = tuple(_crc_entry(byte) for byte in range(256))


def _exact(stream: BinaryIO, length: int) -> bytes:
    data = stream.read(length)
    if len(data) != length:
        raise ValueError("Truncated Ogg page")
    return data


def read_opus_timing(stream: BinaryIO, source_frames: int, *, checkpoint: Callable[[], None] | None = None) -> tuple[int, int]:
    """Read validated encoder pages from an already size-bounded output object."""
    serial = None
    last_granule = 0
    sequence = 0
    pre_skip = 0
    while True:
        if checkpoint is not None:
            checkpoint()
        header = _exact(stream, 27)
        magic, version, flags, granule, stream_id, page, checksum, count = struct.unpack("<4sBBQIIIB", header)
        if magic != b"OggS" or version != 0 or page != sequence or count == 0:
            raise ValueError("Invalid Ogg page")
        # Our FFmpeg encoder writes complete packets to each page of one stream.
        if flags not in ((2,) if page == 0 else (0, 4)) or (serial is not None and stream_id != serial):
            raise ValueError("Unexpected Ogg stream")
        serial = stream_id
        segments = _exact(stream, count)
        payload = _exact(stream, sum(segments))
        if segments[-1] == 255:
            raise ValueError("Incomplete encoder packet")
        crc = 0
        for byte in header[:22] + bytes(4) + header[26:] + segments + payload:
            crc = ((crc << 8) & 0xFFFFFFFF) ^ _CRC[(crc >> 24) ^ byte]
        if crc != checksum:
            raise ValueError("Ogg checksum mismatch")
        if page == 0:
            if segments != bytes([19]) or granule != 0:
                raise ValueError("Invalid Opus identification page")
            tag, opus_version, channels, pre_skip, rate, gain, mapping = struct.unpack("<8sBBHIhB", payload)
            if (tag, opus_version, channels, pre_skip, rate, gain, mapping) != (b"OpusHead", 1, 2, 312, 48000, 0, 0):
                raise ValueError("Unexpected stereo Opus profile")
        elif page == 1:
            if granule != 0 or segments.count(255) != count - 1 or not payload.startswith(b"OpusTags"):
                raise ValueError("Invalid Opus comment page")
        elif not last_granule < granule <= source_frames + pre_skip:
            raise ValueError("Opus page position outside the original")
        if flags == 4:
            if page < 2 or granule - pre_skip != source_frames or stream.read(1):
                raise ValueError("Opus output does not cover the exact source frame count")
            return pre_skip, granule
        last_granule = granule
        sequence += 1


def render_opus(ffmpeg: str, source: Path, output: Path, frames: int, byte_limit: int, execute) -> None:
    """Encode the signed job's allocated output, then verify native decoded frame coverage."""
    common = [ffmpeg, "-nostdin", "-v", "error", "-xerror", "-threads", "2", "-filter_threads", "2",
              "-protocol_whitelist", "file,pipe"]
    execute([*common, "-n", "-f", "wav", "-i", str(source), "-map", "0:a:0", "-map_metadata", "-1",
             "-c:a", "libopus", "-b:a", "96k", "-vbr", "on", "-application", "audio",
             "-frame_duration", "20", "-threads", "2", "-fs", str(byte_limit), "-f", "ogg", str(output)], encoded_limit=byte_limit)
    info = output.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not 0 < info.st_size <= byte_limit:
        raise ValueError("Compact listening copy exceeds the output allocation")

    # The independent decode checks coverage. Lossy PCM hashes need not match the source.
    window = (frames + 511) // 512
    report = execute([*common, "-err_detect", "crccheck+explode", "-f", "ogg", "-i", str(output),
                      "-map", "0:a:0", "-af", f"asetnsamples=n={window}:p=0", "-threads", "2",
                      "-c:a", "pcm_s16le", "-f", "framehash", "-hash", "sha256", "-"], capture=True)
    lines = report.decode("ascii").splitlines()
    packets = [line.split(",") for line in lines if line and not line.startswith("#")]
    if "#tb 0: 1/48000" not in lines or len(packets) != (frames + window - 1) // window:
        raise ValueError("Unexpected compact listening copy clock")
    for i, packet in enumerate(packets):
        position = i * window
        length = min(window, frames - position)
        if len(packet) != 6 or tuple(int(value) for value in packet[:5]) != (0, position, position, length, length * 4):
            raise ValueError("Missing or discontinuous decoded frames")
