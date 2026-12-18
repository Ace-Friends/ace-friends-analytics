"""Read the process-specific KV v2 document once, before importing Settings."""

import json
import os
import ssl
import sys
from http.client import HTTPSConnection
from urllib.parse import urlsplit

API_KEYS = {
    "ANALYTICS_SESSION_SECRET",
    "ANALYTICS_INGESTION_TOKEN",
    "ANALYTICS_REPORT_TOKEN",
    "ANALYTICS_AUTH_SERVICE_TOKEN",
}


def read_secrets() -> dict[str, str]:
    endpoint = urlsplit(os.environ["VAULT_SERVICE_URL"])
    if endpoint.scheme != "https" or not endpoint.hostname or endpoint.username is not None:
        raise ValueError("Vault requires HTTPS")
    base = endpoint.path.rstrip("/")
    mount = os.environ["RUNTIME_CONFIG_KV_MOUNT"]
    path = os.environ["RUNTIME_CONFIG_SERVICE_SECRET_ID"]
    conn = HTTPSConnection(
        endpoint.hostname,
        endpoint.port,
        timeout=5,
        context=ssl.create_default_context(cafile=os.environ["VAULT_CACERT"]),
    )
    try:
        body = json.dumps(
            {
                "role_id": os.environ.pop("VAULT_APPROLE_ROLE_ID"),
                "secret_id": os.environ.pop("VAULT_APPROLE_SECRET_ID"),
            }
        )
        conn.request(
            "POST", f"{base}/auth/approle/login", body, {"Content-Type": "application/json"}
        )
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError(f"Vault login failed ({response.status})")
        token = json.load(response)["auth"]["client_token"]
        conn.request("GET", f"{base}/{mount}/data/{path}", headers={"X-Vault-Token": token})
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError(f"Vault read failed ({response.status})")
        values: dict[str, str] = json.load(response)["data"]["data"]
        return values
    finally:
        conn.close()


def configure(component: str, values: dict[str, str]) -> None:
    required = {"ANALYTICS_CLICKHOUSE_PASSWORD"}
    if component == "api":
        required.update(API_KEYS)
    elif component != "consumer":
        raise ValueError("Unknown component")
    for key in required:
        if not isinstance(values.get(key), str) or not values[key].strip():
            raise ValueError(f"Missing runtime setting {key}")
    if component == "api":
        if len(values["ANALYTICS_SESSION_SECRET"]) < 32:
            raise ValueError("Session secret is too short")
        if values["ANALYTICS_INGESTION_TOKEN"] == values["ANALYTICS_REPORT_TOKEN"]:
            raise ValueError("Ingestion and report tokens must differ")
    os.environ.update({key: values[key] for key in required})


if __name__ == "__main__":
    name = sys.argv[1]
    configure(name, read_secrets())
    module = "server.main" if name == "api" else "server.consumer"
    os.execl(sys.executable, sys.executable, "-m", module)
