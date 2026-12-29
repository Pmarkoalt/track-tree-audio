"""Offline encoder for opted-in library text. No runtime dependencies load on import."""

from collections.abc import Sequence
from hashlib import sha256
import os
from pathlib import Path
import stat

MODEL_REVISION = "all-minilm-l6-v2@1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
MODEL_BYTES = 90_405_214
MODEL_SHA256 = "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452"
TOKENIZER_BYTES = 466_247
TOKENIZER_SHA256 = "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037"
EMBEDDING_DIMENSIONS = 384
MAX_MODEL_TOKENS = 256
MAX_BATCH_ITEMS = 20
MAX_BATCH_BYTES = 65_536
# ECMAScript whitespace and line terminators, matching Contracts' String.trim.
_CONTRACT_WHITESPACE = (
    "\u0009\u000a\u000b\u000c\u000d\u0020\u00a0\u1680"
    "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
    "\u2028\u2029\u202f\u205f\u3000\ufeff"
)


class LocalEmbeddingUnavailable(RuntimeError):
    """The configured local model or its runtime could not serve the batch."""


def _verified_bytes(
    path: Path, size: int, checksum: str, model_root: int | None = None,
) -> bytes:
    try:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        name = path if model_root is None else path.name
        descriptor = os.open(name, flags, dir_fd=model_root)
        try:
            info = os.fstat(descriptor)
            if (
                not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_uid not in (0, os.geteuid()) or info.st_mode & 0o022
            ):
                raise LocalEmbeddingUnavailable(f"Untrusted local embedding artifact {path.name}")
            if info.st_size != size:
                raise LocalEmbeddingUnavailable(f"Unexpected local embedding artifact bytes for {path.name}")
            with os.fdopen(descriptor, "rb", closefd=False) as artifact:
                data = artifact.read(size + 1)
        finally:
            os.close(descriptor)
    except OSError as exc:
        raise LocalEmbeddingUnavailable(f"Cannot read local embedding artifact {path.name}") from exc
    if len(data) != size or sha256(data).hexdigest() != checksum:
        raise LocalEmbeddingUnavailable(f"Unexpected local embedding artifact bytes for {path.name}")
    return data


def _validated_documents(texts: Sequence[str]) -> tuple[str, ...]:
    if isinstance(texts, (str, bytes)) or not 1 <= len(texts) <= MAX_BATCH_ITEMS:
        raise ValueError(f"Expected a text batch with 1 to {MAX_BATCH_ITEMS} documents")
    snapshot = tuple(texts)
    if not all(isinstance(text, str) for text in snapshot):
        raise ValueError("Expected text embedding documents")
    if sum(map(len, snapshot)) > MAX_BATCH_BYTES:
        raise ValueError("Embedding documents exceed the batch size limit")
    if not all(text.strip(_CONTRACT_WHITESPACE) for text in snapshot):
        raise ValueError("Expected nonempty embedding documents")
    if sum(len(text.encode("utf-8")) for text in snapshot) > MAX_BATCH_BYTES:
        raise ValueError("Embedding documents exceed the batch size limit")
    return snapshot


class LocalLibraryTextEncoder:
    """Load one pinned CPU session from operator-provided artifacts."""

    model_revision = MODEL_REVISION

    def __init__(self, model_directory: Path):
        if not model_directory.is_absolute():
            raise ValueError("Use an absolute directory for local embedding artifacts")
        if os.environ.get("ORT_DISABLE_TELEMETRY") != "1":
            raise LocalEmbeddingUnavailable("Start the semantic runtime with ORT_DISABLE_TELEMETRY=1")
        try:
            if model_directory.resolve(strict=True) != model_directory:
                raise LocalEmbeddingUnavailable("Use a physical directory for local embedding artifacts")
            model_root = os.open(model_directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError as exc:
            raise LocalEmbeddingUnavailable("Cannot open the local embedding model directory") from exc
        try:
            info = os.fstat(model_root)
            if info.st_uid not in (0, os.geteuid()) or info.st_mode & 0o022:
                raise LocalEmbeddingUnavailable("Untrusted local embedding model directory")
            model = _verified_bytes(model_directory / "model.onnx", MODEL_BYTES, MODEL_SHA256, model_root)
            tokenizer = _verified_bytes(
                model_directory / "tokenizer.json", TOKENIZER_BYTES, TOKENIZER_SHA256, model_root,
            )
        finally:
            os.close(model_root)
        try:
            import numpy
            import onnxruntime
            from tokenizers import Padding, Tokenizer, Truncation
        except ImportError as exc:
            raise LocalEmbeddingUnavailable("Install the isolated semantic runtime") from exc

        onnxruntime.disable_telemetry_events()
        options = onnxruntime.SessionOptions()
        options.intra_op_num_threads = 2
        options.inter_op_num_threads = 1
        self._session = onnxruntime.InferenceSession(
            model, sess_options=options, providers=["CPUExecutionProvider"],
        )
        if self._session.get_providers() != ["CPUExecutionProvider"]:
            raise LocalEmbeddingUnavailable("The local embedding model requires CPU execution")
        self._numpy = numpy
        self._tokenizer = Tokenizer.from_str(tokenizer.decode("utf-8")).compile()
        self._padding = Padding(pad_id=0, pad_token="[PAD]")
        self._truncation = Truncation(MAX_MODEL_TOKENS)

    def encode(self, texts: Sequence[str]) -> list[list[float]]:
        documents = _validated_documents(texts)
        encoded = self._tokenizer.encode_batch(
            documents, padding=self._padding, truncation=self._truncation,
        )
        np = self._numpy
        mask = np.asarray([item.attention_mask for item in encoded], dtype=np.int64)
        inputs = {
            "input_ids": np.asarray([item.ids for item in encoded], dtype=np.int64),
            "attention_mask": mask,
            "token_type_ids": np.asarray([item.type_ids for item in encoded], dtype=np.int64),
        }
        (tokens,) = self._session.run(["last_hidden_state"], inputs)
        if tokens.shape != (*mask.shape, EMBEDDING_DIMENSIONS):
            raise LocalEmbeddingUnavailable("Unexpected local model output dimensions")
        weights = mask[:, :, None].astype(np.float32)
        token_counts = weights.sum(axis=1)
        if np.any(token_counts <= 0):
            raise LocalEmbeddingUnavailable("Unexpected empty tokenizer output")
        pooled = (tokens * weights).sum(axis=1) / token_counts
        norms = np.linalg.norm(pooled, axis=1, keepdims=True)
        if not np.all(np.isfinite(norms)) or np.any(norms <= 0):
            raise LocalEmbeddingUnavailable("Invalid local embedding output")
        return (pooled / norms).tolist()
