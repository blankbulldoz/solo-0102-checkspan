CREATE TABLE IF NOT EXISTS confirmations (
    serial_no bigserial UNIQUE,
    request_id text PRIMARY KEY,
    subscription text NOT NULL,
    shard integer NOT NULL,
    offset_value bigint NOT NULL CHECK (offset_value > 0),
    target_value bigint NOT NULL CHECK (target_value > 0),
    revision bigint NOT NULL CHECK (revision > 0),
    epoch integer NOT NULL CHECK (epoch > 0),
    origin text NOT NULL CHECK (origin IN ('east', 'west')),
    target_mode boolean NOT NULL DEFAULT false,
    target_mark boolean NOT NULL DEFAULT false,
    covering_request_id text,
    mirror_due boolean NOT NULL
);
-- Bring a volume created before target mode up to the current shape.
ALTER TABLE confirmations ADD COLUMN IF NOT EXISTS target_value bigint;
ALTER TABLE confirmations ADD COLUMN IF NOT EXISTS target_mode boolean NOT NULL DEFAULT false;
ALTER TABLE confirmations ADD COLUMN IF NOT EXISTS target_mark boolean NOT NULL DEFAULT false;
ALTER TABLE confirmations ADD COLUMN IF NOT EXISTS covering_request_id text;
UPDATE confirmations SET target_value = offset_value WHERE target_value IS NULL;
ALTER TABLE confirmations ALTER COLUMN target_value SET NOT NULL;
-- The baseline tied one confirmation to each revision for every row.  Satisfied
-- target marks share the revision of the confirmation that already met them, so the
-- plain constraint is replaced by a partial unique index over real confirmations.
ALTER TABLE confirmations DROP CONSTRAINT IF EXISTS confirmations_subscription_shard_revision_key;
CREATE UNIQUE INDEX IF NOT EXISTS confirmation_revision
    ON confirmations (subscription, shard, revision) WHERE NOT target_mark;
CREATE INDEX IF NOT EXISTS confirmation_mirror_queue ON confirmations (serial_no) WHERE mirror_due;
