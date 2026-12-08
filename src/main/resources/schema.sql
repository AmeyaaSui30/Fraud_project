-- Run by the sink at startup. Every statement is safe to run again.

CREATE TABLE IF NOT EXISTS decisions (
  -- The primary key is what makes the sink's writes idempotent:
  -- a redelivered decision hits ON CONFLICT DO NOTHING and changes nothing.
  transaction_id    TEXT PRIMARY KEY,
  user_id           TEXT NOT NULL,
  amount            NUMERIC(14,2) NOT NULL,
  merchant_category TEXT,
  channel           TEXT,
  velocity_1h       INT NOT NULL,
  distance_km       DOUBLE PRECISION,
  speed_kmh         DOUBLE PRECISION,
  score             INT NOT NULL,
  decision          TEXT NOT NULL,
  reason_codes      TEXT[] NOT NULL,
  event_time        TIMESTAMPTZ NOT NULL,
  sent_at           TIMESTAMPTZ NOT NULL,  -- generator clock
  decided_at        TIMESTAMPTZ NOT NULL,  -- Streams app clock
  stored_at         TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()  -- DB clock, per row
);
CREATE INDEX IF NOT EXISTS decisions_stored_at ON decisions (stored_at);

CREATE TABLE IF NOT EXISTS dead_letters (
  -- A DLQ record's position in its source topic identifies it, so this is idempotent too.
  src_topic     TEXT   NOT NULL,
  src_partition INT    NOT NULL,
  src_offset    BIGINT NOT NULL,
  reason        TEXT   NOT NULL,
  payload       TEXT,
  stored_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (src_topic, src_partition, src_offset)
);
