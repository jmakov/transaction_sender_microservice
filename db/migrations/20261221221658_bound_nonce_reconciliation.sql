-- migrate:up
-- NULL makes the first audit of an existing lane verify the entire owned prefix.
ALTER TABLE sender_lanes ADD COLUMN verified_owner_nonce numeric(20,0);
CREATE INDEX lane_unfinalized_holds ON intents(chain,sender,nonce)
    WHERE owned AND stage <> 'final';

-- migrate:down
DROP INDEX lane_unfinalized_holds;
ALTER TABLE sender_lanes DROP COLUMN verified_owner_nonce;
