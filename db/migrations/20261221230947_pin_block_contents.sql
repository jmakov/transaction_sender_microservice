-- migrate:up
-- Legacy checkpoints may have a summary. A hash alone cannot recover older block contents.
ALTER TABLE finalized_blocks ADD COLUMN block jsonb;
UPDATE finalized_blocks b SET block=l.checkpoint->'block'
FROM sender_lanes l
WHERE (b.chain,b.sender)=(l.chain,l.sender) AND jsonb_typeof(l.checkpoint->'block')='object'
    AND b.height=(l.checkpoint->>'height')::numeric AND b.hash=l.checkpoint->>'hash';

-- A disagreement already present at upgrade must be visible before the first GET.
WITH conflicts AS (
    SELECT DISTINCT ON (a.chain) a.chain,
        to_jsonb(a)-'chain'-'sender' AS previous, to_jsonb(b)-'chain'-'sender' AS reported
    FROM finalized_blocks a JOIN finalized_blocks b USING (chain,height,hash)
    WHERE a.sender<b.sender AND a.block<>b.block
    ORDER BY a.chain,a.height,a.sender,b.sender
)
SELECT dispute_finalized_history(chain,NULL,previous,reported) FROM conflicts;

-- migrate:down
DO $guard$
BEGIN
    IF EXISTS (SELECT FROM finalized_blocks WHERE block IS NOT NULL) THEN
        RAISE EXCEPTION 'rollback would destroy finalized block contents';
    END IF;
END $guard$;
ALTER TABLE finalized_blocks DROP COLUMN block;
