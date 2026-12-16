import os

# Test imports must never consume the developer's .env credentials or endpoints.
os.environ["ANALYTICS_INGESTION_TOKEN"] = "test-ingestion-token"
os.environ["ANALYTICS_REPORT_TOKEN"] = "test-report-token"
for name in ["ANALYTICS_KAFKA_BOOTSTRAP_SERVERS", "ANALYTICS_CLICKHOUSE_HOST"]:
    os.environ[name] = ""
