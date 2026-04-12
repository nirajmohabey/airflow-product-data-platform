"""Extractor invariants (no DB required)."""

import pytest

from data_ingestion.extractors import extract_incremental_oltp


def test_extract_incremental_rejects_mismatched_source_table() -> None:
    dsn = {"host": "localhost", "port": 5432, "user": "x", "password": "x", "dbname": "x"}
    with pytest.raises(ValueError, match="source_system must match oltp_table"):
        extract_incremental_oltp(
            dsn,
            source_system="accessories",
            oltp_table="jewelry",
            batch_id="test",
        )
