CREATE TABLE IF NOT EXISTS group_receipts (
    request_id text PRIMARY KEY,
    subscription text NOT NULL,
    body_fingerprint text NOT NULL,
    member_count integer NOT NULL CHECK (member_count BETWEEN 2 AND 8),
    epoch integer NOT NULL CHECK (epoch > 0),
    origin text NOT NULL CHECK (origin IN ('east', 'west')),
    mirror_due boolean NOT NULL,
    serial_no bigserial UNIQUE
);
CREATE INDEX IF NOT EXISTS group_receipt_queue ON group_receipts (serial_no) WHERE mirror_due;

CREATE TABLE IF NOT EXISTS group_receipt_members (
    group_request_id text NOT NULL REFERENCES group_receipts(request_id),
    ordinal integer NOT NULL CHECK (ordinal BETWEEN 0 AND 7),
    request_id text NOT NULL UNIQUE,
    shard integer NOT NULL CHECK (shard BETWEEN 0 AND 9999),
    offset_value bigint NOT NULL CHECK (offset_value > 0),
    revision bigint NOT NULL CHECK (revision > 0),
    PRIMARY KEY (group_request_id, ordinal),
    UNIQUE (group_request_id, shard)
);
