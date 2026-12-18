import json
import os
from io import BytesIO
from unittest.mock import Mock, patch

import pytest

from server.core import runtime


def api_values():
    return {
        "ANALYTICS_CLICKHOUSE_PASSWORD": "fake",
        "ANALYTICS_SESSION_SECRET": "x" * 32,
        "ANALYTICS_AUTH_SERVICE_TOKEN": "verify",
        "ANALYTICS_INGESTION_TOKEN": "write",
        "ANALYTICS_REPORT_TOKEN": "read",
    }


def test_credentials_are_scoped_by_component():
    with patch.dict(os.environ, {}, clear=True):
        runtime.configure("consumer", api_values())
        assert dict(os.environ) == {"ANALYTICS_CLICKHOUSE_PASSWORD": "fake"}
        runtime.configure("api", {**api_values(), "OTHER": "ignored"})
        assert dict(os.environ) == api_values()


@pytest.mark.parametrize(
    "invalid",
    [
        {"ANALYTICS_SESSION_SECRET": "short"},
        {"ANALYTICS_AUTH_SERVICE_TOKEN": " "},
        {"ANALYTICS_REPORT_TOKEN": "write"},
    ],
)
def test_bad_runtime_config_fails_before_start(invalid):
    with pytest.raises(ValueError):
        runtime.configure("api", {**api_values(), **invalid})


def test_approle_reads_only_configured_path(monkeypatch):
    for key, value in {
        "VAULT_SERVICE_URL": "https://vault.test:8200/v1",
        "VAULT_CACERT": "fake.pem",
        "VAULT_APPROLE_ROLE_ID": "role",
        "VAULT_APPROLE_SECRET_ID": "secret",
        "RUNTIME_CONFIG_KV_MOUNT": "secret",
        "RUNTIME_CONFIG_SERVICE_SECRET_ID": "runtime/analytics",
    }.items():
        monkeypatch.setenv(key, value)
    conn = Mock()
    login = BytesIO(b'{"auth":{"client_token":"temporary"}}')
    read = BytesIO(json.dumps({"data": {"data": api_values()}}).encode())
    login.status = read.status = 200
    conn.getresponse.side_effect = [login, read]
    monkeypatch.setattr(runtime, "HTTPSConnection", Mock(return_value=conn))
    monkeypatch.setattr(runtime.ssl, "create_default_context", Mock())
    assert runtime.read_secrets() == api_values()
    assert conn.request.call_args_list[0].args[:2] == ("POST", "/v1/auth/approle/login")
    conn.request.assert_called_with(
        "GET", "/v1/secret/data/runtime/analytics", headers={"X-Vault-Token": "temporary"}
    )
    assert "VAULT_APPROLE_SECRET_ID" not in os.environ
    conn.close.assert_called_once()


def test_reject_insecure_vault_before_login(monkeypatch):
    monkeypatch.setenv("VAULT_SERVICE_URL", "http://vault.test/v1")
    with pytest.raises(ValueError, match="HTTPS"):
        runtime.read_secrets()
