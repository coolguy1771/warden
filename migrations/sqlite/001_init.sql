PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS specs (
  spec_id TEXT PRIMARY KEY,
  service_id TEXT NOT NULL,
  version TEXT NOT NULL,
  raw_spec TEXT NOT NULL CHECK (json_valid(raw_spec)),
  metadata TEXT NOT NULL CHECK (json_valid(metadata)),
  created_at_unix_ms INTEGER NOT NULL,
  UNIQUE(service_id, version)
);

CREATE TABLE IF NOT EXISTS routes (
  route_id TEXT PRIMARY KEY,
  spec_id TEXT NOT NULL REFERENCES specs(spec_id) ON DELETE CASCADE ON UPDATE CASCADE,
  operation_id TEXT NOT NULL,
  compiled_route TEXT NOT NULL CHECK (json_valid(compiled_route))
);

CREATE TABLE IF NOT EXISTS upstreams (
  upstream_id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  targets TEXT NOT NULL CHECK (json_valid(targets)),
  lb_policy TEXT NOT NULL,
  health_policy TEXT NOT NULL CHECK (json_valid(health_policy)),
  tls_policy TEXT NOT NULL CHECK (json_valid(tls_policy))
);

CREATE TABLE IF NOT EXISTS policies (
  policy_id TEXT PRIMARY KEY,
  type TEXT NOT NULL,
  config_json TEXT NOT NULL CHECK (json_valid(config_json)),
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
  version_id TEXT PRIMARY KEY REFERENCES config_versions(version_id) ON DELETE CASCADE ON UPDATE CASCADE,
  snapshot_blob BLOB NOT NULL
);
