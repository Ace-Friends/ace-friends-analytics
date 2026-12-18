#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# No access to developer .env or a remote Docker context.
case "$(docker context inspect --format '{{.Endpoints.docker.Host}}')" in
  unix://*|npipe://*) ;;
  *) echo "Use a local Docker socket" >&2; exit 2 ;;
esac
if [[ -n "${DOCKER_HOST:-}" ]]; then
  echo "Unset DOCKER_HOST before running the local suite" >&2
  exit 2
fi
project="analytics-test-$(openssl rand -hex 10)"
TEST_DB_PASSWORD="$(openssl rand -hex 24)"
export TEST_DB_PASSWORD
dc=(docker compose --env-file /dev/null -p "$project" -f compose.integration.yaml)
"${dc[@]}" config --quiet
trap '"${dc[@]}" down --volumes --rmi local' EXIT
"${dc[@]}" build tests
"${dc[@]}" up -d --wait --wait-timeout 180 kafka clickhouse
"${dc[@]}" run --rm --no-deps tests
