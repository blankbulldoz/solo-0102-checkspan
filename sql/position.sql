CREATE TABLE IF NOT EXISTS positions (
    subscription text NOT NULL,
    shard integer NOT NULL,
    offset_value bigint NOT NULL DEFAULT 0 CHECK (offset_value >= 0),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    PRIMARY KEY (subscription, shard)
);
