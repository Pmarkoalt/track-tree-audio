from hashlib import sha256
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from src import library_text_embeddings

from src.library_text_embeddings import (
    MAX_BATCH_BYTES,
    LocalEmbeddingUnavailable,
    LocalLibraryTextEncoder,
    _validated_documents,
    _verified_bytes,
)


def test_requires_absolute_model_storage_and_rejects_missing_artifact(monkeypatch, tmp_path):
    monkeypatch.setenv("ORT_DISABLE_TELEMETRY", "1")
    with pytest.raises(ValueError, match="absolute"):
        LocalLibraryTextEncoder(Path("relative-model"))
    with pytest.raises(LocalEmbeddingUnavailable, match="Cannot read.*model.onnx"):
        LocalLibraryTextEncoder(tmp_path)


def test_verifies_exact_bounded_artifact_bytes(tmp_path):
    model = tmp_path / "model.onnx"
    body = b"controlled artifact"
    model.write_bytes(body)
    digest = sha256(body).hexdigest()
    assert _verified_bytes(model, len(body), digest) == body
    with pytest.raises(LocalEmbeddingUnavailable, match="Unexpected.*model.onnx"):
        _verified_bytes(model, len(body) - 1, digest)
    with pytest.raises(LocalEmbeddingUnavailable, match="Unexpected.*model.onnx"):
        _verified_bytes(model, len(body), "0" * 64)


def test_rejects_indirect_or_nonregular_artifacts_before_reading(tmp_path):
    model = tmp_path / "model.onnx"
    model.write_bytes(b"controlled")
    linked = tmp_path / "linked"
    linked.symlink_to(model)
    with pytest.raises(LocalEmbeddingUnavailable, match="Cannot read"):
        _verified_bytes(linked, 10, sha256(b"controlled").hexdigest())
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    with pytest.raises(LocalEmbeddingUnavailable, match="Untrusted"):
        _verified_bytes(fifo, 0, sha256(b"").hexdigest())
    os.link(model, tmp_path / "hardlinked")
    with pytest.raises(LocalEmbeddingUnavailable, match="Untrusted"):
        _verified_bytes(model, 10, sha256(b"controlled").hexdigest())


def test_rejects_linked_or_writable_model_directory(monkeypatch, tmp_path):
    monkeypatch.setenv("ORT_DISABLE_TELEMETRY", "1")
    model_directory = tmp_path / "model"
    model_directory.mkdir()
    linked = tmp_path / "linked"
    linked.symlink_to(model_directory, target_is_directory=True)
    with pytest.raises(LocalEmbeddingUnavailable, match="physical directory"):
        LocalLibraryTextEncoder(linked)
    model_directory.chmod(0o777)
    with pytest.raises(LocalEmbeddingUnavailable, match="Untrusted"):
        LocalLibraryTextEncoder(model_directory)


def test_validates_and_captures_an_ordered_batch():
    documents = ["one vocal", "a second vocal"]
    accepted = _validated_documents(documents)
    documents[0] = "changed"
    assert accepted == ("one vocal", "a second vocal")


@pytest.mark.parametrize("invalid", ["unbatched", (), ["x"] * 21, ["   "], [None]])
def test_rejects_invalid_batches(invalid):
    with pytest.raises(ValueError):
        _validated_documents(invalid)


def test_utf8_byte_budget_includes_every_document():
    assert _validated_documents(["x" * MAX_BATCH_BYTES]) == ("x" * MAX_BATCH_BYTES,)
    with pytest.raises(ValueError, match="batch size limit"):
        _validated_documents(["é" * (MAX_BATCH_BYTES // 2), "x"])


def test_character_limit_applies_before_stripping_or_encoding():
    class OversizedDocument(str):
        def strip(self):
            raise AssertionError("Oversized text reached whitespace normalization")

        def encode(self, *args, **kwargs):
            raise AssertionError("Oversized text reached UTF-8 encoding")

    with pytest.raises(ValueError, match="batch size limit"):
        _validated_documents([OversizedDocument(" " * MAX_BATCH_BYTES + "x")])


def test_turns_off_runtime_telemetry_before_opening_the_session(monkeypatch, tmp_path):
    monkeypatch.setenv("ORT_DISABLE_TELEMETRY", "1")
    calls = []

    def open_session(*args, **kwargs):
        assert calls == ["disable"]
        calls.append("session")
        return SimpleNamespace(get_providers=lambda: ["CPUExecutionProvider"])

    monkeypatch.setattr(library_text_embeddings, "_verified_bytes", lambda *args: b"{}")
    monkeypatch.setitem(sys.modules, "numpy", SimpleNamespace())
    monkeypatch.setitem(sys.modules, "onnxruntime", SimpleNamespace(
        disable_telemetry_events=lambda: calls.append("disable"),
        SessionOptions=SimpleNamespace,
        InferenceSession=open_session,
    ))
    monkeypatch.setitem(sys.modules, "tokenizers", SimpleNamespace(
        Padding=lambda **kwargs: object(),
        Truncation=lambda *args: object(),
        Tokenizer=SimpleNamespace(from_str=lambda text: SimpleNamespace(compile=object)),
    ))
    LocalLibraryTextEncoder(tmp_path)
    assert calls == ["disable", "session"]


def test_requires_telemetry_disabled_before_reading_model_or_importing_runtime(monkeypatch, tmp_path):
    monkeypatch.delenv("ORT_DISABLE_TELEMETRY", raising=False)

    def unexpected_artifact_read(*args):
        raise AssertionError("Artifact read before telemetry configuration was verified")

    monkeypatch.setattr(library_text_embeddings, "_verified_bytes", unexpected_artifact_read)
    with pytest.raises(LocalEmbeddingUnavailable, match="ORT_DISABLE_TELEMETRY=1"):
        LocalLibraryTextEncoder(tmp_path)
