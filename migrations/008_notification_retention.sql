ALTER TABLE notifications ADD COLUMN created_at timestamptz NOT NULL DEFAULT now();
CREATE INDEX notifications_expiry ON notifications(created_at,member_id);
CREATE TABLE notification_retention(
  member_id text PRIMARY KEY REFERENCES members,
  through bigint NOT NULL DEFAULT 0
);
CREATE TABLE gateway_presence(
  gateway text NOT NULL,
  session_token text NOT NULL REFERENCES sessions ON DELETE CASCADE,
  member_id text NOT NULL REFERENCES members,
  expires_at timestamptz NOT NULL,
  PRIMARY KEY(gateway,session_token)
);
CREATE INDEX gateway_presence_member ON gateway_presence(member_id,expires_at);
