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
migrate rollback
migrate rollback
migrate migrate
migrate status --exit-code
migrate rollback
migrate rollback
podman exec "$pg" psql -U sender -d sender_test -v ON_ERROR_STOP=1 \
  -c "INSERT INTO sender_lanes(chain,sender,start_nonce,frozen) VALUES ('fixture','fixture',0,true);
      INSERT INTO intents(id,idem_key,chain,sender,body,fee_ceiling,cutoff_ms,call_limit,revision)
      VALUES ('00000000-0000-0000-0000-000000000001','fixture','fixture','fixture','{}','0',0,1,7)" >/dev/null
migrate migrate
fixture_sql() {
  podman exec "$pg" psql -U sender -d sender_test -v ON_ERROR_STOP=1 -Atqc "$1"
}
fixture_sql "UPDATE sender_lanes SET frozen=true WHERE chain='fixture'"
[[ $(fixture_sql "SELECT i.revision+l.lane_revision FROM intents i JOIN sender_lanes l USING(chain,sender)") == 8 ]]
migrate rollback
migrate rollback
[[ $(fixture_sql "SELECT revision FROM intents WHERE idem_key='fixture'") == 8 ]]
if output=$(migrate rollback 2>&1); then
  echo 'populated rollback unexpectedly succeeded' >&2
  exit 1
fi
if [[ $output != *'rollback would destroy sender ownership or request history'* ]]; then
  echo "$output" >&2
  exit 1
fi
migrate migrate
migrate rollback
fixture_sql "UPDATE sender_lanes SET checkpoint='{\"height\":8,\"hash\":\"checkpoint\"}';
    INSERT INTO observations(request_id,evidence)
      SELECT i.id,v.evidence::jsonb FROM intents i CROSS JOIN (VALUES
        ('{\"receipt\":{\"blockNumber\":\"0x2\",\"blockHash\":\"published\"}}'),
        ('{\"receipt\":{\"blockNumber\":\"0x2\",\"blockHash\":\"orphan\"}}'),
        ('{\"finality\":\"finalized\",\"block_hash\":\"published\"}')) v(evidence)"
migrate migrate
[[ $(fixture_sql "SELECT string_agg(hash,',' ORDER BY height) FROM finalized_blocks") == published,checkpoint ]]
if output=$(migrate rollback 2>&1); then
  echo 'finalized evidence rollback unexpectedly succeeded' >&2
  exit 1
fi
if [[ $output != *'rollback would destroy finalized block evidence'* ]]; then
  echo "$output" >&2
  exit 1
fi
migrate status --exit-code
cargo +stable nextest run --workspace --lib --test cli --test workflow
