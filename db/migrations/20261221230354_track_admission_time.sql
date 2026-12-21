-- migrate:up
-- A solver deadline may shorten the send window. It cannot recover an old admission time.
ALTER TABLE intents ADD COLUMN admitted_at timestamptz;
ALTER TABLE intents ALTER COLUMN admitted_at SET DEFAULT clock_timestamp();
CREATE INDEX lane_unresolved_nonce ON intents(chain,sender,nonce)
    WHERE owned AND stage IN ('signed','tracking');

-- migrate:down
DO $guard$
BEGIN
    IF EXISTS (SELECT FROM intents WHERE admitted_at IS NOT NULL) THEN
        RAISE EXCEPTION 'rollback would destroy recorded admission times';
    END IF;
END $guard$;
DROP INDEX lane_unresolved_nonce;
ALTER TABLE intents DROP COLUMN admitted_at;
