CREATE TABLE request_limits (
  scope text NOT NULL,
  identity text NOT NULL,
  window_no bigint NOT NULL,
  used integer NOT NULL CHECK(used > 0),
  expires_at timestamptz NOT NULL,
  PRIMARY KEY(scope,identity,window_no)
);
CREATE INDEX request_limits_expiry ON request_limits(expires_at);
