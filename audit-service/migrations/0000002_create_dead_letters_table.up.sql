-- Every message any service gave up on (see pkg/kafkax) lands here, so a
-- human can inspect it and replay it once the cause is fixed.
CREATE TABLE IF NOT EXISTS dead_letters (
    id                 BIGSERIAL PRIMARY KEY,
    dlq_partition      INT NOT NULL,
    dlq_offset         BIGINT NOT NULL,
    consumer           TEXT NOT NULL,
    original_topic     TEXT NOT NULL,
    original_partition INT NOT NULL,
    original_offset    BIGINT NOT NULL,
    reason             TEXT NOT NULL,
    error              TEXT NOT NULL,
    body               JSONB NOT NULL,
    recorded_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    -- the DLQ message's own position: a redelivered dead letter is stored once
    UNIQUE (dlq_partition, dlq_offset)
);
