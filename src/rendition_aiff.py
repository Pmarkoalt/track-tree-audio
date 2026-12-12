"""Bounded AIFF layout binding, qualified against canonical sparse byte vectors.

No filesystem, network, subprocess, or model owner lives in this reader. The
caller supplies exact header reads and owns physical cancellation/retirement.
"""

import struct

from .rendition_models import aiff_release_limits, aiff_source_geometry


class InvalidAiffLayout(ValueError):
    def __init__(self):
        super().__init__("Unsupported AIFF rendition layout")


def _require(condition):
    if not condition:
        raise InvalidAiffLayout()


def read_aiff_layout(size_bytes, read_at, *, protocol_version="5"):
    limits = aiff_release_limits(protocol_version)
    bit_depth = 24 if protocol_version == "6" else 16
    _require(type(size_bytes) is int and limits["minAiffOverheadBytes"] <= size_bytes <= limits["maxInputBytes"])

    def read(offset, length):
        _require(0 <= offset and 0 < length <= 18 and offset + length <= size_bytes)
        value = read_at(offset, length)
        _require(isinstance(value, (bytes, bytearray)) and len(value) == length)
        return value

    header = read(0, 12)
    _require(header[:4] == b"FORM" and struct.unpack(">I", header[4:8])[0] == size_bytes - 8 and header[8:] == b"AIFF")
    cursor, chunks = 12, 0
    rate = frames = pcm_offset = pcm_bytes = None
    while cursor < size_bytes:
        chunks += 1
        _require(chunks <= limits["maxAiffChunks"])
        chunk = read(cursor, 8)
        kind, length = struct.unpack(">4sI", chunk)
        start, end = cursor + 8, cursor + 8 + length
        following = end + length % 2
        _require(following <= size_bytes)
        if kind == b"COMM":
            _require(rate is None and length == 18)
            comm = read(start, 18)
            channels, frames, depth = struct.unpack(">HIH", comm[:8])
            _require(channels == 2 and depth == bit_depth)
            rate = {bytes.fromhex("400eac44000000000000"): 44100,
                    bytes.fromhex("400ebb80000000000000"): 48000}.get(bytes(comm[8:]))
            _require(rate is not None)
        elif kind == b"SSND":
            _require(pcm_offset is None and length >= 8)
            offset, block_size = struct.unpack(">II", read(start, 8))
            _require(block_size == 0 and offset <= length - 8)
            pcm_offset, pcm_bytes = start + 8 + offset, length - 8 - offset
        if length % 2:
            read(end, 1)
        cursor = following
    _require(cursor == size_bytes and None not in (rate, frames, pcm_offset, pcm_bytes))
    _require(pcm_bytes == frames * limits["bytesPerFrame"] and aiff_source_geometry(rate, frames, size_bytes, protocol_version))
    return {"sampleRateHz": rate, "sampleCount": frames, "channels": 2, "bitDepth": bit_depth,
            "pcmOffset": pcm_offset, "pcmBytes": pcm_bytes, "chunkCount": chunks,
            "overheadBytes": size_bytes - pcm_bytes}
