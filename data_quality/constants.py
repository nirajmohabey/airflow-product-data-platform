"""Single source of truth for allowed feed names (curated + dim lineage)."""

from __future__ import annotations

ALLOWED_SOURCE_SYSTEMS: frozenset[str] = frozenset({"accessories", "jewelry", "shoes"})
