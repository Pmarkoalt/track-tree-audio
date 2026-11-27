"""Shared test-only fixture locations for independent audio worktrees."""
import os
from pathlib import Path

WORKSPACE = Path(os.environ.get("TRACK_TREE_WORKSPACE_ROOT", Path(__file__).resolve().parent.parent))
CONTRACTS = Path(os.environ.get("TRACK_TREE_CONTRACTS_ROOT", WORKSPACE / "track-tree-contracts"))
