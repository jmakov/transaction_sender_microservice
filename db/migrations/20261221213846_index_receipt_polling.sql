-- migrate:up
CREATE INDEX lane_receipt_cursor ON intents(chain,sender,id)
    WHERE calls>0 AND stage IN ('tracking','included');

-- migrate:down
DROP INDEX lane_receipt_cursor;
