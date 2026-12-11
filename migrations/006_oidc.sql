CREATE TABLE oidc_flows(
  state text PRIMARY KEY,
  verifier text NOT NULL,
  nonce text NOT NULL,
  expires_at timestamptz NOT NULL
);
CREATE TABLE oidc_grants(
  code text PRIMARY KEY,
  member_id text NOT NULL REFERENCES members,
  expires_at timestamptz NOT NULL
);
