CREATE TABLE IF NOT EXISTS specs (
  spec_id TEXT PRIMARY KEY,
  service_id TEXT NOT NULL,
  version TEXT NOT NULL,
  raw_spec TEXT NOT NULL,
  metadata TEXT NOT NULL,
  created_at_unix_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS routes (
  route_id TEXT PRIMARY KEY,
  spec_id TEXT NOT NULL,
  operation_id TEXT NOT NULL,
  compiled_route TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS upstreams (
  upstream_id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  targets TEXT NOT NULL,
  lb_policy TEXT NOT NULL,
  health_policy TEXT NOT NULL,
  tls_policy TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS policies (
  policy_id TEXT PRIMARY KEY,
  type TEXT NOT NULL,
  config_json TEXT NOT NULL,
  scope TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS config_versions (
  version_id TEXT PRIMARY KEY,
  created_at_unix_ms INTEGER NOT NULL,
  created_by TEXT NOT NULL,
  checksum TEXT NOT NULL,
  status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshots (
  version_id TEXT PRIMARY KEY,
  snapshot_blob BLOB NOT NULL
);
