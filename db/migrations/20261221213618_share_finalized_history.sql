-- migrate:up
-- Header evidence is shared by all accounts using a chain. Account values stay on their lane.
CREATE TABLE chain_finality (
    chain text PRIMARY KEY,
    conflict jsonb
);
CREATE INDEX chain_finalized_height ON finalized_blocks(chain,height DESC,hash);
INSERT INTO chain_finality(chain) SELECT DISTINCT chain FROM sender_lanes;

CREATE FUNCTION register_finality_chain() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO chain_finality(chain) VALUES (NEW.chain) ON CONFLICT DO NOTHING;
    IF (SELECT conflict IS NOT NULL FROM chain_finality WHERE chain=NEW.chain FOR SHARE) THEN
        NEW.frozen := true;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER register_chain BEFORE INSERT ON sender_lanes
    FOR EACH ROW EXECUTE FUNCTION register_finality_chain();

CREATE FUNCTION dispute_finalized_history(network text, account text, previous jsonb, reported jsonb)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
    updated_requests bigint;
    updated_lanes bigint;
    evidence jsonb := jsonb_build_object('dispute','finalized_history_conflict',
        'previous',previous,'reported',reported,'reported_hash',reported->>'hash',
        'reported_nonce',reported->>'nonce');
BEGIN
    IF account IS NULL THEN
        UPDATE chain_finality SET conflict=evidence WHERE chain=network AND conflict IS NULL;
        IF NOT FOUND THEN RETURN false; END IF;
    END IF;
    -- Match worker lock order: chain, then lanes, then requests.
    PERFORM 1 FROM sender_lanes WHERE chain=network AND (account IS NULL OR sender=account)
        ORDER BY sender FOR UPDATE;
    WITH owners AS (
        SELECT i.id,l.frozen,i.stage='final' OR EXISTS (
            SELECT FROM observations o WHERE o.request_id=i.id AND o.evidence->>'finality'='finalized'
        ) AS published FROM intents i JOIN sender_lanes l USING(chain,sender)
        WHERE i.chain=network AND (account IS NULL OR i.sender=account) AND (i.owned OR i.stage='final')
    ), affected AS (
        UPDATE intents i SET revision=i.revision+CASE WHEN o.frozen THEN 1 ELSE 0 END,
            stage=CASE WHEN o.published THEN 'disputed' ELSE i.stage END,
            reason=CASE WHEN o.published THEN 'finalized_history_conflict' ELSE i.reason END,
            canonicality=CASE WHEN o.published THEN 'unknown' ELSE i.canonicality END,
            finality=CASE WHEN o.published THEN 'unconfirmed' ELSE i.finality END
        FROM owners o WHERE o.id=i.id AND (account IS NULL OR NOT o.frozen OR (o.published AND i.stage<>'disputed'))
        RETURNING i.id
    ) INSERT INTO observations(request_id,evidence) SELECT id,evidence FROM affected;
    GET DIAGNOSTICS updated_requests = ROW_COUNT;
    UPDATE sender_lanes SET frozen=true WHERE chain=network AND (account IS NULL OR sender=account) AND NOT frozen;
    GET DIAGNOSTICS updated_lanes = ROW_COUNT;
    RETURN account IS NULL OR updated_requests>0 OR updated_lanes>0;
END $$;

-- Existing pins and previously reported same-height contradictions are both evidence.
WITH conflicts AS (
    SELECT chain,jsonb_build_object('height',height,'hash',min(hash)) AS previous,
        jsonb_build_object('height',height,'hash',max(hash)) AS reported
    FROM finalized_blocks GROUP BY chain,height HAVING min(hash)<>max(hash)
    UNION ALL
    SELECT i.chain,o.evidence->'previous',o.evidence->'reported'
    FROM observations o JOIN intents i ON i.id=o.request_id
    WHERE o.evidence->>'dispute'='finalized_history_conflict'
      AND o.evidence->'previous'->>'height'=o.evidence->'reported'->>'height'
      AND o.evidence->'previous'->>'hash'<>o.evidence->'reported'->>'hash'
), first_conflict AS (
    SELECT DISTINCT ON (chain) * FROM conflicts ORDER BY chain,previous,reported
)
SELECT dispute_finalized_history(chain,NULL,previous,reported) FROM first_conflict;

-- migrate:down
DO $$ BEGIN
    IF EXISTS (SELECT FROM chain_finality WHERE conflict IS NOT NULL) THEN
        RAISE EXCEPTION 'rollback would discard chain quarantine';
    END IF;
END $$;
DROP TRIGGER register_chain ON sender_lanes;
DROP FUNCTION register_finality_chain(), dispute_finalized_history(text,text,jsonb,jsonb);
DROP INDEX chain_finalized_height;
DROP TABLE chain_finality;
