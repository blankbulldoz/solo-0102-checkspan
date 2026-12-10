CREATE TABLE IF NOT EXISTS rollbacks (
    request_id text PRIMARY KEY,
    serial_no bigint NOT NULL DEFAULT nextval('confirmations_serial_no_seq'),
    subscription text NOT NULL,
    shard integer NOT NULL,
    from_offset bigint NOT NULL CHECK (from_offset >= 0),
    from_revision bigint NOT NULL CHECK (from_revision >= 0),
    to_offset bigint NOT NULL CHECK (to_offset >= 0),
    to_revision bigint NOT NULL CHECK (to_revision = from_revision + 1),
    epoch integer NOT NULL CHECK (epoch > 0),
    origin text NOT NULL CHECK (origin IN ('east', 'west')),
    mirror_due boolean NOT NULL,
    recorded_us bigint NOT NULL
);
CREATE INDEX IF NOT EXISTS rollback_mirror_queue ON rollbacks (serial_no) WHERE mirror_due;
