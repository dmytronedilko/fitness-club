-- Web lab 5: live notifications. Positions of the feed, tickets of WebSocket connections, routes of gateways.

-- Position of a notification in the feed of ONE user. It is not the bigserial `id`: a sequence hands out
-- numbers before the transaction commits, so a smaller number may become visible later than a bigger one,
-- and a reader that remembered the bigger one would skip it. Here the position is taken by incrementing
-- the user's counter row inside the transaction that writes the notification. The row stays locked until
-- the commit, so a transaction of the same user that wants the next position waits: positions of one user
-- become visible in the same order, without gaps.
CREATE TABLE notification_feed (
  user_id    text   PRIMARY KEY REFERENCES app_user (id) ON DELETE CASCADE,
  last_pos   bigint NOT NULL DEFAULT 0,
  purged_pos bigint NOT NULL DEFAULT 0   -- the largest position removed by the retention (D5.8)
);

ALTER TABLE notifications ADD COLUMN pos bigint;
UPDATE notifications n SET pos = r.pos
  FROM (SELECT id, row_number() OVER (PARTITION BY user_id ORDER BY id) AS pos FROM notifications) r
 WHERE n.id = r.id;
ALTER TABLE notifications ALTER COLUMN pos SET NOT NULL;
ALTER TABLE notifications ADD CONSTRAINT notifications_user_pos UNIQUE (user_id, pos);
INSERT INTO notification_feed (user_id, last_pos)
  SELECT user_id, max(pos) FROM notifications GROUP BY user_id;
CREATE INDEX notifications_created ON notifications (created_at);

-- O5.1: a one-time ticket for the WebSocket handshake. The browser cannot send an Authorization header
-- with `new WebSocket`, and a cookie of another origin must not be enough, so the page first asks the API
-- for a ticket (with its cookie or token) and shows it in the URL of the connection. The database keeps
-- the SHA-256 of the ticket. `session_ref` ties the connection to the session or JWT that asked for it:
-- logging out names that reference, and the gateways close the connections that carry it.
CREATE TABLE ws_ticket (
  token_hash  text        PRIMARY KEY,
  user_id     text        NOT NULL REFERENCES app_user (id) ON DELETE CASCADE,
  session_ref text        NOT NULL,
  valid_until timestamptz NOT NULL,   -- the end of the session or JWT: a connection does not outlive it
  expires_at  timestamptz NOT NULL,   -- the ticket itself: 30 s
  used_at     timestamptz
);
CREATE INDEX ws_ticket_expiry ON ws_ticket (expires_at);

-- D5.1: which gateway holds connections of which user. A route lives while its lease is renewed.
CREATE TABLE gateway_route (
  gateway     text        NOT NULL,
  user_id     text        NOT NULL REFERENCES app_user (id) ON DELETE CASCADE,
  connections integer     NOT NULL,
  lease_until timestamptz NOT NULL,
  PRIMARY KEY (gateway, user_id)
);
CREATE INDEX gateway_route_user ON gateway_route (user_id, lease_until);
