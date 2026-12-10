CREATE TABLE IF NOT EXISTS confirmations (
    serial_no bigserial UNIQUE,
    request_id text PRIMARY KEY,
    subscription text NOT NULL,
    shard integer NOT NULL,
    offset_value bigint NOT NULL CHECK (offset_value > 0),
    revision bigint NOT NULL CHECK (revision > 0),
    epoch integer NOT NULL CHECK (epoch > 0),
    origin text NOT NULL CHECK (origin IN ('east', 'west')),
    mirror_due boolean NOT NULL,
    UNIQUE (subscription, shard, revision)
);
CREATE INDEX IF NOT EXISTS confirmation_mirror_queue ON confirmations (serial_no) WHERE mirror_due;
