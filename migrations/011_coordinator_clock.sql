ALTER TABLE coordinator_history ADD COLUMN invocation_at timestamptz NOT NULL DEFAULT transaction_timestamp();
ALTER TABLE coordinator_history ADD COLUMN caller_clock bigint NOT NULL DEFAULT 0;
ALTER TABLE coordinator_history ADD COLUMN logical_time bigint NOT NULL DEFAULT 0;
UPDATE coordinator_history SET logical_time=seq,invocation_at=at;
CREATE TABLE coordinator_clock (
  role text PRIMARY KEY REFERENCES coordinator_fence,
  tick bigint NOT NULL CHECK(tick>=0)
);
INSERT INTO coordinator_clock SELECT 'seat-distributor',coalesce(max(logical_time),0) FROM coordinator_history;
