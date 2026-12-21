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

# Run the pinned dbmate release on the disposable database's loopback interface.
migrate() {
  podman run --rm --network "container:$pg" -v "$PWD/db:/db:ro,Z" ghcr.io/amacneil/dbmate:2.28.0 \
    --url 'postgres://sender:fixture-only@localhost/sender_test?sslmode=disable' --wait --wait-timeout 30s \
    --migrations-dir /db/migrations --no-dump-schema "$@"
}

# Return unformatted fixture values for exact comparisons and fail on any SQL error.
fixture_sql() {
  podman exec "$pg" psql -U sender -d sender_test -v ON_ERROR_STOP=1 -Atqc "$1"
}

# Recreate an older schema for upgrade tests and fail if its version is absent.
rollback_to() {
  local current
  while true; do
    current=$(fixture_sql "SELECT coalesce(max(version::bigint),0) FROM schema_migrations")
    if (( current == $1 )); then return; fi
    if (( current < $1 )); then echo "missing migration $1" >&2; return 1; fi
    migrate rollback
  done
}

# Every migration must round-trip on an empty database.
migrate migrate
rollback_to 0
migrate migrate
migrate status --exit-code

# Preserve polling revisions across upgrades and guard populated ownership history.
rollback_to 20261221154952
podman exec "$pg" psql -U sender -d sender_test -v ON_ERROR_STOP=1 \
  -c "INSERT INTO sender_lanes(chain,sender,start_nonce,frozen) VALUES ('fixture','fixture',0,true);
      INSERT INTO intents(id,idem_key,chain,sender,body,fee_ceiling,cutoff_ms,call_limit,revision)
      VALUES ('00000000-0000-0000-0000-000000000001','fixture','fixture','fixture','{}','0',0,1,7)" >/dev/null
migrate migrate
fixture_sql "UPDATE sender_lanes SET frozen=true WHERE chain='fixture'"
[[ $(fixture_sql "SELECT i.revision+l.lane_revision FROM intents i JOIN sender_lanes l USING(chain,sender)") == 8 ]]
rollback_to 20261221154952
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

# Backfill finalized evidence and check both backlog counts as a request changes stage.
rollback_to 20261221210246
fixture_sql "UPDATE sender_lanes SET checkpoint='{\"height\":8,\"hash\":\"checkpoint\"}';
    INSERT INTO observations(request_id,evidence)
      SELECT i.id,v.evidence::jsonb FROM intents i CROSS JOIN (VALUES
        ('{\"receipt\":{\"blockNumber\":\"0x2\",\"blockHash\":\"published\"}}'),
        ('{\"receipt\":{\"blockNumber\":\"0x2\",\"blockHash\":\"orphan\"}}'),
        ('{\"finality\":\"finalized\",\"block_hash\":\"published\"}')) v(evidence)"
migrate migrate
[[ $(fixture_sql "SELECT string_agg(hash,',' ORDER BY height) FROM finalized_blocks") == published,checkpoint ]]
[[ $(fixture_sql "SELECT awaiting_inclusion,outstanding FROM lane_backlogs") == '1|1' ]]
fixture_sql "UPDATE intents SET stage='included'"
[[ $(fixture_sql "SELECT awaiting_inclusion,outstanding FROM lane_backlogs") == '0|1' ]]
fixture_sql "UPDATE intents SET stage='tracking'"
[[ $(fixture_sql "SELECT awaiting_inclusion,outstanding FROM lane_backlogs") == '1|1' ]]
fixture_sql "UPDATE intents SET stage='disputed'"
[[ $(fixture_sql "SELECT awaiting_inclusion,outstanding FROM lane_backlogs") == '0|1' ]]

# A downgrade must protect retained finalized block hashes.
rollback_to 20261221212102
if output=$(migrate rollback 2>&1); then
  echo 'finalized evidence rollback unexpectedly succeeded' >&2
  exit 1
fi
if [[ $output != *'rollback would destroy finalized block evidence'* ]]; then
  echo "$output" >&2
  exit 1
fi
migrate migrate
[[ $(fixture_sql "SELECT awaiting_inclusion,outstanding FROM lane_backlogs") == '0|1' ]]
migrate status --exit-code

# Conflicting old checkpoints must quarantine existing and future senders on that chain alone.
rollback_to 20261221212341
fixture_sql "INSERT INTO sender_lanes(chain,sender,checkpoint) VALUES
    ('fixture','second','{\"height\":8,\"hash\":\"different\"}'),('healthy','other',NULL);
    UPDATE intents SET stage='final' WHERE idem_key='fixture'"
migrate migrate
fixture_sql "INSERT INTO sender_lanes(chain,sender) VALUES ('fixture','new')"
[[ $(fixture_sql "SELECT count(*) FROM sender_lanes WHERE chain='fixture' AND frozen") == 3 ]]
[[ $(fixture_sql "SELECT frozen FROM sender_lanes WHERE chain='healthy'") == f ]]
[[ $(fixture_sql "SELECT stage FROM intents WHERE idem_key='fixture'") == disputed ]]
rollback_to 20261221213618
if output=$(migrate rollback 2>&1); then
  echo 'chain quarantine rollback unexpectedly succeeded' >&2
  exit 1
fi
[[ $output == *'rollback would discard chain quarantine'* ]]
migrate migrate

# Prevent a downgrade from bringing a live retry forward, then allow it after expiry.
rollback_to 20261221221719
fixture_sql "INSERT INTO intents(id,idem_key,chain,sender,body,fee_ceiling,cutoff_ms,call_limit,
    stage,nonce,owned,signed_bytes,hash,calls,last_send_head,retry_from_head) VALUES
    ('00000000-0000-0000-0000-000000000002','retry','healthy','other','{}','0',9223372036854775807,
    4,'tracking',0,true,'fixture','fixture',1,5,8)"
if output=$(migrate rollback 2>&1); then
  echo 'active retry interval rollback unexpectedly succeeded' >&2
  exit 1
fi
[[ $output == *'rollback would shorten an active retry interval'* ]]
fixture_sql "UPDATE intents SET cutoff_ms=0 WHERE idem_key='retry'"
migrate rollback
[[ $(fixture_sql "SELECT calls,last_send_head FROM intents WHERE idem_key='retry'") == '1|5' ]]
migrate migrate
[[ $(fixture_sql "SELECT count(admitted_at) FROM intents") == 0 ]]

# Keep legacy admission times unknown and protect timestamps recorded after upgrade.
rollback_to 20261221230354
fixture_sql "INSERT INTO intents(id,idem_key,chain,sender,body,fee_ceiling,cutoff_ms,call_limit)
    VALUES ('00000000-0000-0000-0000-000000000003','timed','healthy','other','{}','0',0,1)"
[[ $(fixture_sql "SELECT admitted_at IS NOT NULL FROM intents WHERE idem_key='timed'") == t ]]
if output=$(migrate rollback 2>&1); then
  echo 'admission history rollback unexpectedly succeeded' >&2
  exit 1
fi
[[ $output == *'rollback would destroy recorded admission times'* ]]
[[ $(fixture_sql "SELECT admitted_at IS NOT NULL FROM intents WHERE idem_key='timed'") == t ]]

# Pin available block contents and quarantine a chain if matching hashes disagree on contents.
fixture_sql "UPDATE sender_lanes SET checkpoint='{\"height\":9,\"hash\":\"newer\",\"block\":{\"transaction_count\":2}}'
    WHERE chain='healthy';
    INSERT INTO sender_lanes(chain,sender,checkpoint) VALUES
    ('contents','a','{\"height\":5,\"hash\":\"same\",\"block\":{\"transaction_count\":2}}'),
    ('contents','b','{\"height\":5,\"hash\":\"same\",\"block\":{\"transaction_count\":1}}')"
migrate migrate
[[ $(fixture_sql "SELECT block->>'transaction_count' FROM finalized_blocks WHERE chain='healthy'") == 2 ]]
[[ $(fixture_sql "SELECT count(block) FROM finalized_blocks WHERE chain='fixture'") == 0 ]]
[[ $(fixture_sql "SELECT count(*) FROM sender_lanes WHERE chain='contents' AND frozen") == 2 ]]
[[ $(fixture_sql "SELECT frozen FROM sender_lanes WHERE chain='healthy'") == f ]]
if output=$(migrate rollback 2>&1); then
  echo 'finalized contents rollback unexpectedly succeeded' >&2
  exit 1
fi
[[ $output == *'rollback would destroy finalized block contents'* ]]
[[ $(fixture_sql "SELECT block->>'transaction_count' FROM finalized_blocks WHERE chain='healthy'") == 2 ]]
migrate status --exit-code

# Opt into the database-backed target only for this run against the disposable server.
cargo +stable nextest run --workspace --lib --test cli --test openapi --test workflow
