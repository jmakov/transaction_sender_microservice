#!/usr/bin/env bash
# Exercise the migration and sender against an isolated loopback database.
set -euo pipefail
cd "$(dirname "$0")/.."
pg=$(podman run -d --rm -p 127.0.0.1::5432 \
  -e POSTGRES_DB=sender_test -e POSTGRES_USER=sender -e POSTGRES_PASSWORD=fixture-only \
  docker.io/library/postgres:17-alpine)
trap 'podman stop "$pg" >/dev/null' EXIT
port=$(podman port "$pg" 5432/tcp)
export TEST_DATABASE_URL="postgres://sender:fixture-only@${port}/sender_test?sslmode=disable"
migrate() {
  podman run --rm --network "container:$pg" -v "$PWD/db:/db:ro,Z" ghcr.io/amacneil/dbmate:2.28.0 \
    --url 'postgres://sender:fixture-only@localhost/sender_test?sslmode=disable' --wait --wait-timeout 30s \
    --migrations-dir /db/migrations --no-dump-schema "$@"
}
migrate migrate
migrate rollback
migrate migrate
migrate status --exit-code
podman exec "$pg" psql -U sender -d sender_test -v ON_ERROR_STOP=1 \
  -c "INSERT INTO sender_lanes(chain,sender,start_nonce) VALUES ('fixture','fixture',0)" >/dev/null
if output=$(migrate rollback 2>&1); then
  echo 'populated rollback unexpectedly succeeded' >&2
  exit 1
fi
if [[ $output != *'rollback would destroy sender ownership or request history'* ]]; then
  echo "$output" >&2
  exit 1
fi
migrate status --exit-code
cargo +stable nextest run --workspace --all-targets
