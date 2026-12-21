-- migrate:up
-- Keep one unfinalized path per lane, shared by every outstanding retry.
ALTER TABLE sender_lanes ADD COLUMN retry_tip text, ADD COLUMN retry_path jsonb;
ALTER TABLE intents ADD COLUMN retry_from_head numeric(20,0);

-- migrate:down
-- Downgrading an active upward rebase could let the old sender retry too early.
DO $guard$
BEGIN
    IF EXISTS (SELECT FROM intents WHERE retry_from_head > last_send_head
        AND stage IN ('tracking','included') AND calls < call_limit
        AND cutoff_ms > floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint) THEN
        RAISE EXCEPTION 'rollback would shorten an active retry interval';
    END IF;
END $guard$;
ALTER TABLE intents DROP COLUMN retry_from_head;
ALTER TABLE sender_lanes DROP COLUMN retry_path, DROP COLUMN retry_tip;
