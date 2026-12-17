-- Web lab 3: sessions, revoked JWTs, users that come from an OpenID Connect provider,
-- and a class that exists to demonstrate the staff action without touching the other demo classes.

-- The cookie holds a random token; the database holds only its SHA-256, so a copy of the table
-- does not let anybody in.
CREATE TABLE session (
  token_hash text        PRIMARY KEY,
  user_id    text        NOT NULL REFERENCES app_user (id) ON DELETE CASCADE,
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz NOT NULL
);
CREATE INDEX session_expiry ON session (expires_at);
CREATE INDEX session_of_user ON session (user_id);

-- Д3.1: a JWT whose id is here is refused until it would have expired anyway.
CREATE TABLE revoked_token (
  jti        text        PRIMARY KEY,
  expires_at timestamptz NOT NULL
);
CREATE INDEX revoked_token_expiry ON revoked_token (expires_at);

-- Д3.2: a user of the provider is identified by the pair (issuer, subject), never by name or e-mail.
ALTER TABLE app_user
  ADD COLUMN oidc_issuer  text,
  ADD COLUMN oidc_subject text,
  ADD CONSTRAINT app_user_oidc_pair CHECK ((oidc_issuer IS NULL) = (oidc_subject IS NULL)),
  ADD CONSTRAINT app_user_oidc_identity UNIQUE (oidc_issuer, oidc_subject);

-- One row per started login at the provider; the callback takes it with DELETE, so it works once.
CREATE TABLE oidc_login (
  state         text        PRIMARY KEY,
  nonce         text        NOT NULL,
  code_verifier text        NOT NULL,
  expires_at    timestamptz NOT NULL
);
CREATE INDEX oidc_login_expiry ON oidc_login (expires_at);

INSERT INTO gym_class (id, club_id, trainer_id, title, starts_at, duration_min, capacity, price_kopecks)
VALUES ('class-stretching', 'club-saltivka', 'u-trainer1', 'Стретчинг', now() + interval '33 days', 45, 15, 20000);
