# tests/integration/conftest.py
import os
import pytest


@pytest.fixture
def dev_config():
    return {
        "lineage_bucket": os.environ["LINEAGE_BUCKET"],
        "environment": os.environ.get("ENVIRONMENT", "dev"),
    }
