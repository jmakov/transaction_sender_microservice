-- migrate:up
ALTER TABLE sender_lanes ADD COLUMN lane_revision bigint NOT NULL DEFAULT 0;
UPDATE sender_lanes SET lane_revision=1 WHERE frozen;

CREATE FUNCTION advance_lane_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.lane_revision := OLD.lane_revision + 1;
    RETURN NEW;
END;
$$;
CREATE TRIGGER lane_freeze_changed BEFORE UPDATE OF frozen ON sender_lanes
    FOR EACH ROW WHEN (OLD.frozen IS DISTINCT FROM NEW.frozen)
    EXECUTE FUNCTION advance_lane_revision();

-- migrate:down
-- Older readers see only the request counter. Preserve each published revision.
UPDATE intents i SET revision=i.revision+l.lane_revision FROM sender_lanes l
    WHERE (i.chain,i.sender)=(l.chain,l.sender) AND l.lane_revision>0;
DROP TRIGGER lane_freeze_changed ON sender_lanes;
DROP FUNCTION advance_lane_revision();
ALTER TABLE sender_lanes DROP COLUMN lane_revision;
