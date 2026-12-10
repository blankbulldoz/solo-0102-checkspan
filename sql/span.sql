CREATE TABLE IF NOT EXISTS shard_ranges (
    subscription text NOT NULL,
    shard integer NOT NULL,
    range_start bigint NOT NULL CHECK (range_start > 0),
    range_end bigint NOT NULL CHECK (range_end >= range_start),
    PRIMARY KEY (subscription, shard, range_start)
);
