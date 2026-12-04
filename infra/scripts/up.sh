#!/usr/bin/env bash
# Bring up the whole local lakehouse stack: Postgres -> RustFS -> Lakekeeper.
# Idempotent: safe to re-run at any time. Ends with health checks.
#
# ICEGRES_STACK selects how the three services run:
#   local   (default) the source-built binaries under infra/ (README.md)
#   compose the pinned container images of infra/compose.yaml (CI; Linux)
# Both serve the same endpoints, so the bootstrap below is shared.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INFRA_DIR="$(dirname "$SCRIPT_DIR")"
STACK="${ICEGRES_STACK:-local}"

# wait_http <what> <url> <seconds>: until the URL answers with any HTTP status.
wait_http() {
  local what=$1 url=$2 secs=$3 code
  for _ in $(seq 1 "$secs"); do
    code=$(curl -s -o /dev/null -w '%{http_code}' "$url" || true)
    if [ -n "$code" ] && [ "$code" != "000" ]; then
      return 0
    fi
    sleep 1
  done
  echo "ERROR: $what did not answer on $url within ${secs}s" >&2
  return 1
}

case "$STACK" in
  local)
    echo "==> Starting Postgres (127.0.0.1:5433)"
    "$SCRIPT_DIR/pg-start.sh"

    echo "==> Starting RustFS (127.0.0.1:9000)"
    "$SCRIPT_DIR/rustfs-start.sh"
    ;;
  compose)
    command -v docker >/dev/null 2>&1 \
      || { echo "ERROR: ICEGRES_STACK=compose needs docker" >&2; exit 1; }
    COMPOSE=(docker compose -f "$INFRA_DIR/compose.yaml")
    echo "==> Starting Postgres, RustFS and Lakekeeper containers (infra/compose.yaml)"
    "${COMPOSE[@]}" up -d
    wait_http "RustFS" http://127.0.0.1:9000/ 60 \
      || { "${COMPOSE[@]}" logs rustfs | tail -n 30 >&2; exit 1; }
    ;;
  *)
    echo "ERROR: unknown ICEGRES_STACK=$STACK (expected local or compose)" >&2
    exit 1
    ;;
esac

# Ensure the "lakehouse" bucket exists (idempotent; needs awscli).
if command -v aws >/dev/null 2>&1; then
  AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfssecret AWS_DEFAULT_REGION=us-east-1 \
    aws --endpoint-url http://127.0.0.1:9000 s3api head-bucket --bucket lakehouse 2>/dev/null || \
  AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfssecret AWS_DEFAULT_REGION=us-east-1 \
    aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://lakehouse
else
  echo "ERROR: aws CLI not found — required to ensure the 'lakehouse' bucket exists (install awscli)" >&2
  exit 1
fi

echo "==> Starting Lakekeeper (127.0.0.1:8181)"
if [ "$STACK" = compose ]; then
  # The container waits for Postgres and runs its migrations first.
  for _ in $(seq 1 90); do
    curl -sf -o /dev/null http://127.0.0.1:8181/health && break
    sleep 1
  done
  curl -sf -o /dev/null http://127.0.0.1:8181/health || {
    "${COMPOSE[@]}" logs lakekeeper-migrate lakekeeper | tail -n 40 >&2
    echo "ERROR: lakekeeper did not become healthy within 90s" >&2
    exit 1
  }
else
  "$SCRIPT_DIR/lakekeeper-start.sh"
fi

# Bootstrap (only succeeds once; ignore failures on re-run).
curl -sf -X POST http://127.0.0.1:8181/management/v1/bootstrap \
  -H 'Content-Type: application/json' \
  -d '{"accept-terms-of-use": true}' >/dev/null 2>&1 || true

# Create warehouse "lakehouse" if it does not exist yet.
if ! curl -sf "http://127.0.0.1:8181/catalog/v1/config?warehouse=lakehouse" >/dev/null 2>&1; then
  echo "==> Creating warehouse 'lakehouse'"
  resp=$(curl -s -w '\n%{http_code}' -X POST http://127.0.0.1:8181/management/v1/warehouse \
    -H 'Content-Type: application/json' -d '{
      "warehouse-name": "lakehouse",
      "project-id": "00000000-0000-0000-0000-000000000000",
      "storage-profile": {
        "type": "s3",
        "bucket": "lakehouse",
        "key-prefix": "warehouse",
        "endpoint": "http://127.0.0.1:9000",
        "region": "us-east-1",
        "path-style-access": true,
        "flavor": "s3-compat",
        "sts-enabled": false
      },
      "storage-credential": {
        "type": "s3",
        "credential-type": "access-key",
        "access-key-id": "rustfsadmin",
        "secret-access-key": "rustfssecret"
      }
    }') || true
  http_code=${resp##*$'\n'}
  case "$http_code" in
    2*) ;;
    *)
      echo "ERROR: warehouse creation failed (HTTP ${http_code:-none}): ${resp%$'\n'*}" >&2
      exit 1
      ;;
  esac
fi

echo "==> Health checks"
FAIL=0

if psql -h 127.0.0.1 -p 5433 -U lakekeeper -d lakekeeper -tAc 'select 1' 2>/dev/null | grep -q 1; then
  echo "  [ok] postgres      postgresql://lakekeeper:lakekeeper@127.0.0.1:5433/lakekeeper"
else
  echo "  [FAIL] postgres on 127.0.0.1:5433"; FAIL=1
fi

if curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:9000 | grep -qE '^(200|403)$'; then
  echo "  [ok] rustfs s3     http://127.0.0.1:9000 (rustfsadmin/rustfssecret, path-style)"
else
  echo "  [FAIL] rustfs on 127.0.0.1:9000"; FAIL=1
fi

if curl -sf -o /dev/null http://127.0.0.1:8181/health; then
  echo "  [ok] lakekeeper    http://127.0.0.1:8181 (health)"
else
  echo "  [FAIL] lakekeeper on 127.0.0.1:8181"; FAIL=1
fi

if curl -sf "http://127.0.0.1:8181/catalog/v1/config?warehouse=lakehouse" >/dev/null; then
  PREFIX=$(curl -sf "http://127.0.0.1:8181/catalog/v1/config?warehouse=lakehouse" | sed -n 's/.*"prefix":"\([^"]*\)".*/\1/p')
  echo "  [ok] iceberg rest  http://127.0.0.1:8181/catalog (warehouse=lakehouse, prefix=$PREFIX)"
else
  echo "  [FAIL] iceberg rest catalog config for warehouse=lakehouse"; FAIL=1
fi

exit $FAIL
