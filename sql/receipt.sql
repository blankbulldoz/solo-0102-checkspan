CREATE TABLE IF NOT EXISTS confirmations (
    serial_no bigserial UNIQUE,
    request_id text PRIMARY KEY,
    subscription text NOT NULL,
    shard integer NOT NULL,
    offset_value bigint NOT NULL CHECK (offset_value >= 0),
    revision bigint NOT NULL CHECK (revision > 0),
    epoch integer NOT NULL CHECK (epoch > 0),
    origin text NOT NULL CHECK (origin IN ('east', 'west')),
    mirror_due boolean NOT NULL,
    range_start bigint,
    range_end bigint,
    CONSTRAINT confirmations_range_shape_check CHECK ((range_start IS NULL) = (range_end IS NULL)),
    CONSTRAINT confirmations_range_bounds_check
        CHECK (range_start IS NULL OR (range_start > 0 AND range_end >= range_start)),
    UNIQUE (subscription, shard, revision)
);
-- Upgrade an earlier point-only deployment whose constraint required offset_value > 0.
-- On a fresh database the >= 0 constraint already exists under the same auto-name.
ALTER TABLE confirmations DROP CONSTRAINT IF EXISTS confirmations_offset_value_check;
ALTER TABLE confirmations ADD CONSTRAINT IF NOT EXISTS confirmations_offset_value_check
    CHECK (offset_value >= 0);
ALTER TABLE confirmations ADD COLUMN IF NOT EXISTS range_start bigint;
ALTER TABLE confirmations ADD COLUMN IF NOT EXISTS range_end bigint;
ALTER TABLE confirmations DROP CONSTRAINT IF EXISTS confirmations_range_shape_check;
ALTER TABLE confirmations ADD CONSTRAINT IF NOT EXISTS confirmations_range_shape_check
    CHECK ((range_start IS NULL) = (range_end IS NULL));
ALTER TABLE confirmations DROP CONSTRAINT IF EXISTS confirmations_range_bounds_check;
ALTER TABLE confirmations ADD CONSTRAINT IF NOT EXISTS confirmations_range_bounds_check
    CHECK (range_start IS NULL OR (range_start > 0 AND range_end >= range_start));
CREATE INDEX IF NOT EXISTS confirmation_mirror_queue ON confirmations (serial_no) WHERE mirror_due;
