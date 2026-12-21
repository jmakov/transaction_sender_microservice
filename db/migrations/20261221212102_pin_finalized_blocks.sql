-- migrate:up
-- Keep both hashes if historical publications already disagree at one height.
CREATE TABLE finalized_blocks (
    chain text NOT NULL,
    sender text NOT NULL,
    height numeric(20,0) NOT NULL CHECK (height >= 0),
    hash text NOT NULL,
    PRIMARY KEY (chain, sender, height, hash),
    FOREIGN KEY (chain, sender) REFERENCES sender_lanes
);

CREATE FUNCTION pin_finalized_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO finalized_blocks VALUES
        (NEW.chain, NEW.sender, (NEW.checkpoint->>'height')::numeric, NEW.checkpoint->>'hash')
        ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$;
CREATE TRIGGER pin_checkpoint AFTER INSERT OR UPDATE OF checkpoint ON sender_lanes
    FOR EACH ROW WHEN (NEW.checkpoint IS NOT NULL) EXECUTE FUNCTION pin_finalized_checkpoint();

CREATE FUNCTION pin_finalized_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO finalized_blocks VALUES
        (NEW.chain, NEW.sender, (NEW.receipt->>'blockNumber')::numeric, NEW.receipt->>'blockHash')
        ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$;
CREATE TRIGGER pin_receipt AFTER INSERT OR UPDATE OF stage,receipt ON intents
    FOR EACH ROW WHEN (NEW.stage='final' AND NEW.receipt IS NOT NULL) EXECUTE FUNCTION pin_finalized_receipt();

INSERT INTO finalized_blocks
    SELECT chain, sender, (checkpoint->>'height')::numeric, checkpoint->>'hash'
    FROM sender_lanes WHERE checkpoint IS NOT NULL;

-- A retracted final may remain only in history. Pair its assessment with the
-- receipt for that exact block, never an orphan or a later inclusion.
WITH receipts AS (
    SELECT id, receipt AS body FROM intents WHERE receipt IS NOT NULL
    UNION ALL SELECT request_id, evidence->'receipt' FROM observations WHERE evidence ? 'receipt'
), publications AS (
    SELECT id, receipt->>'blockHash' AS hash FROM intents WHERE stage='final' AND receipt IS NOT NULL
    UNION SELECT request_id, evidence->>'block_hash' FROM observations WHERE evidence->>'finality'='finalized'
)
INSERT INTO finalized_blocks
    SELECT i.chain, i.sender, (r.body->>'blockNumber')::numeric, p.hash
    FROM publications p JOIN receipts r ON r.id=p.id AND r.body->>'blockHash'=p.hash
    JOIN intents i ON i.id=p.id
    ON CONFLICT DO NOTHING;


-- migrate:down
DO $$ BEGIN
    IF EXISTS (SELECT FROM finalized_blocks) THEN
        RAISE EXCEPTION 'rollback would destroy finalized block evidence';
    END IF;
END $$;
DROP TRIGGER pin_receipt ON intents;
DROP TRIGGER pin_checkpoint ON sender_lanes;
DROP FUNCTION pin_finalized_receipt(), pin_finalized_checkpoint();
DROP TABLE finalized_blocks;
