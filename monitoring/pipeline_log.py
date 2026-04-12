"""Structured JSON-friendly logging for DAG tasks."""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any, Mapping, Optional


class PipelineLogger:
    """Emits one JSON object per line for log aggregation (Loki, CloudWatch, etc.)."""

    def __init__(self, name: str, extra: Optional[Mapping[str, Any]] = None) -> None:
        self._logger = logging.getLogger(name)
        self._extra = dict(extra or {})

    def _emit(self, level: int, event: str, **fields: Any) -> None:
        payload = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "event": event,
            **self._extra,
            **fields,
        }
        self._logger.log(level, json.dumps(payload, default=str))

    def info(self, event: str, **fields: Any) -> None:
        self._emit(logging.INFO, event, **fields)

    def warning(self, event: str, **fields: Any) -> None:
        self._emit(logging.WARNING, event, **fields)

    def error(self, event: str, **fields: Any) -> None:
        self._emit(logging.ERROR, event, **fields)


def get_logger(name: str, **extra: Any) -> PipelineLogger:
    return PipelineLogger(name, extra=extra)


def configure_root_logging(level: str = "INFO") -> None:
    root = logging.getLogger()
    if root.handlers:
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))
    root.addHandler(handler)
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
