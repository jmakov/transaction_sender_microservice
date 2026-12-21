-- migrate:up
CREATE TABLE sender_lanes (
    chain text NOT NULL,
    sender text NOT NULL,
    start_nonce numeric(20,0),
    checkpoint jsonb,
    frozen boolean NOT NULL DEFAULT false,
    PRIMARY KEY (chain, sender)
);
CREATE TABLE intents (
    id uuid PRIMARY KEY,
    idem_key text NOT NULL UNIQUE,
    chain text NOT NULL,
    sender text NOT NULL,
    body jsonb NOT NULL,
    fee_ceiling text NOT NULL,
    cutoff_ms bigint NOT NULL,
    stage text NOT NULL DEFAULT 'accepted' CHECK (stage IN
        ('accepted','signed','tracking','included','final','disputed','expired_before_broadcast','refused')),
    reason text,
    nonce numeric(20,0),
    owned boolean NOT NULL DEFAULT false,
    native_hold numeric(78,0) NOT NULL DEFAULT 0 CHECK (native_hold >= 0),
    execution_fee numeric(78,0),
    signed_bytes bytea,
    hash text,
    call_limit integer NOT NULL CHECK (call_limit > 0),
    calls integer NOT NULL DEFAULT 0 CHECK (calls BETWEEN 0 AND call_limit),
    last_send_head numeric(20,0),
    receipt jsonb,
    canonicality text NOT NULL DEFAULT 'unknown',
    finality text NOT NULL DEFAULT 'unconfirmed',
    revision bigint NOT NULL DEFAULT 1,
    FOREIGN KEY (chain, sender) REFERENCES sender_lanes,
    CHECK (NOT owned OR (nonce IS NOT NULL AND signed_bytes IS NOT NULL AND hash IS NOT NULL)),
    CHECK (calls = 0 OR owned)
);
CREATE UNIQUE INDEX one_nonce_owner ON intents(chain,sender,nonce) WHERE owned;
CREATE INDEX lane_work ON intents(chain,sender,stage);
CREATE TABLE observations (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    request_id uuid NOT NULL REFERENCES intents,
    evidence jsonb NOT NULL
);
CREATE INDEX request_evidence ON observations(request_id,seq);

-- migrate:down
DO $guard$
BEGIN
    IF EXISTS (SELECT FROM intents) OR EXISTS (SELECT FROM sender_lanes WHERE start_nonce IS NOT NULL) THEN
        RAISE EXCEPTION 'rollback would destroy sender ownership or request history';
    END IF;
END $guard$;
DROP TABLE observations, intents, sender_lanes;
