import os
from unittest.mock import patch

from pydantic_settings import DotEnvSettingsSource

# Load the shared settings once without developer credentials or external endpoints.
with patch.dict(os.environ), patch.object(DotEnvSettingsSource, "_read_env_files", return_value={}):
    for name in list(os.environ):
        if name.startswith("ANALYTICS_") and not name.startswith("ANALYTICS_TEST_"):
            del os.environ[name]
    os.environ["ANALYTICS_INGESTION_TOKEN"] = "test-ingestion-token"
    os.environ["ANALYTICS_REPORT_TOKEN"] = "test-report-token"

    from server.core.config import settings

    assert settings.kafka_bootstrap_servers is None and settings.clickhouse_host is None
