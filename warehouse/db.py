"""Load SQL text from the repository (used by SCD runner)."""

from __future__ import annotations

from pathlib import Path


def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def read_sql(relative_to_repo: str) -> str:
    return (repo_root() / relative_to_repo).read_text(encoding="utf-8")
