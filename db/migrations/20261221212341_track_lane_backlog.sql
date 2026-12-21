-- migrate:up
-- Keep admission independent of the number of receipts awaiting finality.
CREATE TABLE lane_backlogs (
    chain text NOT NULL,
    sender text NOT NULL,
    awaiting_inclusion bigint NOT NULL DEFAULT 0 CHECK (awaiting_inclusion >= 0),
    outstanding bigint NOT NULL DEFAULT 0 CHECK (outstanding >= awaiting_inclusion),
    PRIMARY KEY (chain, sender),
    FOREIGN KEY (chain, sender) REFERENCES sender_lanes ON DELETE CASCADE
);

CREATE FUNCTION backlog_weight(stage text, OUT awaiting integer, OUT outstanding integer)
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN stage IN ('accepted','signed','tracking') THEN 1 ELSE 0 END,
           CASE WHEN stage IN ('accepted','signed','tracking','included','disputed') THEN 1 ELSE 0 END
$$;

CREATE FUNCTION init_lane_backlog() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO lane_backlogs(chain,sender) VALUES (NEW.chain,NEW.sender);
    RETURN NULL;
END $$;
CREATE TRIGGER init_backlog AFTER INSERT ON sender_lanes
    FOR EACH ROW EXECUTE FUNCTION init_lane_backlog();

CREATE FUNCTION update_lane_backlog() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE lane_backlogs b SET awaiting_inclusion=b.awaiting_inclusion+d.awaiting,
                               outstanding=b.outstanding+d.outstanding
    FROM (
        SELECT v.chain,v.sender,sum(v.sign*w.awaiting) AS awaiting,sum(v.sign*w.outstanding) AS outstanding
        FROM (VALUES (OLD.chain,OLD.sender,OLD.stage,-1),(NEW.chain,NEW.sender,NEW.stage,1))
             AS v(chain,sender,stage,sign)
        CROSS JOIN LATERAL backlog_weight(v.stage) w
        WHERE v.chain IS NOT NULL GROUP BY v.chain,v.sender
    ) d
    WHERE (b.chain,b.sender)=(d.chain,d.sender) AND (d.awaiting<>0 OR d.outstanding<>0);
    RETURN NULL;
END $$;
CREATE TRIGGER update_backlog AFTER INSERT OR DELETE OR UPDATE OF chain,sender,stage ON intents
    FOR EACH ROW EXECUTE FUNCTION update_lane_backlog();

INSERT INTO lane_backlogs(chain,sender,awaiting_inclusion,outstanding)
    SELECT l.chain,l.sender,sum(w.awaiting),sum(w.outstanding)
    FROM sender_lanes l LEFT JOIN intents i USING(chain,sender)
    CROSS JOIN LATERAL backlog_weight(i.stage) w GROUP BY l.chain,l.sender;


-- migrate:down
-- Counts can be rebuilt from the retained intent rows on upgrade.
DROP TRIGGER update_backlog ON intents;
DROP TRIGGER init_backlog ON sender_lanes;
DROP FUNCTION update_lane_backlog(), init_lane_backlog(), backlog_weight(text);
DROP TABLE lane_backlogs;
