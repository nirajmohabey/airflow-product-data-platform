"""Configuration package — loads from environment only (no secrets in code)."""

from configs.settings import Settings, get_settings

__all__ = ["Settings", "get_settings"]
