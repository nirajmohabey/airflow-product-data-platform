import os

import pytest

# Allow importing settings in tests without a real secrets file
os.environ.setdefault("POSTGRES_PASSWORD", "ci_dummy_not_used")
os.environ.setdefault("POSTGRES_HOST", "localhost")
os.environ.setdefault("POSTGRES_USER", "platform")
os.environ.setdefault("POSTGRES_DB", "commerce_dw")


@pytest.fixture(scope="session")
def repo_root():
    from pathlib import Path

    return Path(__file__).resolve().parents[1]
