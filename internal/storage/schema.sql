-- hospital-endpoint-enroll · SQLite schema
-- 4 tables + 2 indexes + 2 triggers + 1 schema_version table
-- Fields per spec §3.1, §3.2, §3.3 and gateway pending_itsm_audit
-- Idempotent: every CREATE uses IF NOT EXISTS so the file can be re-run safely

-- ===========================================================================
-- schema_version: migration bookkeeping (consumed by internal/storage/migrate.go)
-- ===========================================================================
CREATE TABLE IF NOT EXISTS schema_version (
    version     INTEGER PRIMARY KEY,
    hash        TEXT    NOT NULL,
    applied_at  DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

-- ===========================================================================
-- endpoint_registry: master registration table (spec §3.1)
-- endpoint_id = sha256(serial_no + asset_no + bastion_account) Hex 32 bytes
-- ===========================================================================
CREATE TABLE IF NOT EXISTS endpoint_registry (
    endpoint_id            TEXT    PRIMARY KEY,                                      -- sha256(...) Hex 32B
    serial_no              TEXT    NOT NULL,
    asset_no               TEXT    NOT NULL,
    endpoint_class         TEXT    NOT NULL                                          -- self_service / checkup / print / iot
                                CHECK (endpoint_class IN ('self_service','checkup','print','iot')),
    manifest_json          TEXT    NOT NULL,                                         -- JSON snapshot
    endpoint_config_version INTEGER NOT NULL,                                        -- monotonic; ≥ 1
    config_schema_version  TEXT    NOT NULL,                                         -- semver e.g. 1.4.0
    current_state          TEXT    NOT NULL                                          -- pending / connected / checking / disconnected / disabled
                                CHECK (current_state IN ('pending','connected','checking','disconnected','disabled')),
    bastion_account        TEXT    NOT NULL,                                         -- hashed prefix only
    bastion_ref            TEXT    NOT NULL,
    mdm_ref                TEXT    NOT NULL,
    last_seen_at           DATETIME,
    created_at             DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    updated_at             DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    ack_at                 DATETIME,                                                 -- NULL = not acked
    UNIQUE(endpoint_id, endpoint_config_version)
);

-- ===========================================================================
-- endpoint_config_event: append-only config change log (spec §3.2)
-- Order: AUTOINCREMENT event_id is the canonical order; UPDATE blocked by trigger
-- ===========================================================================
CREATE TABLE IF NOT EXISTS endpoint_config_event (
    event_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint_id   TEXT    NOT NULL
                          REFERENCES endpoint_registry(endpoint_id),
    prev_yaml     TEXT,                                                              -- NULL for first row (initial enroll)
    next_yaml     TEXT    NOT NULL,
    operator      TEXT    NOT NULL,                                                  -- e.g. info-tech-alice / system:auto_enroll / system:rollback / system:mdm_reconcile
    requires_v    TEXT    NOT NULL,                                                  -- manifest ConfigSchemaVersion
    ack_at        DATETIME,                                                      -- operator's manual approval
    applied_at    DATETIME,                                                      -- time written to bastion / MDM
    state_after   TEXT    NOT NULL
                          CHECK (state_after IN ('pending','connected','checking','disconnected','disabled'))
);

-- ===========================================================================
-- heartbeat_log: heartbeat stream (spec §3.3); monthly log rotation handled in app
-- ===========================================================================
CREATE TABLE IF NOT EXISTS heartbeat_log (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint_id     TEXT    NOT NULL
                              REFERENCES endpoint_registry(endpoint_id),
    received_at     DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    rtt_ms          INTEGER,
    payload_digest  TEXT,
    bastion_status  TEXT    CHECK (bastion_status IN ('unknown','reachable','auth_denied','unreachable'))
);

-- ===========================================================================
-- pending_itsm_audit: outbound ITSM retry queue (gateway §3)
-- Failed POST /api/v1/incidents lands here; background retry every 5 min
-- ===========================================================================
CREATE TABLE IF NOT EXISTS pending_itsm_audit (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint_id       TEXT    NOT NULL
                                REFERENCES endpoint_registry(endpoint_id),
    incident_payload  TEXT    NOT NULL,                                              -- JSON body
    retry_count       INTEGER NOT NULL DEFAULT 0,
    last_error        TEXT,
    next_retry_at     DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    created_at        DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

-- ===========================================================================
-- Deepening tables: idempotency / staged pipeline / review / replay / policy
-- All CREATE IF NOT EXISTS so Migrate stays idempotent on an existing DB.
-- ===========================================================================

-- T15: write-path idempotency. First result is cached under (scope, key).
CREATE TABLE IF NOT EXISTS idempotency_record (
    scope        TEXT NOT NULL,
    idem_key     TEXT NOT NULL,
    result_json  TEXT NOT NULL,
    created_at   DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    PRIMARY KEY (scope, idem_key)
);

-- T17: per-stage attempt log for the 5-段流水线 (resume / replay).
CREATE TABLE IF NOT EXISTS pipeline_stage_run (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint_id     TEXT NOT NULL,
    stage           TEXT NOT NULL,
    attempt         INTEGER NOT NULL DEFAULT 1,
    status          TEXT NOT NULL CHECK (status IN ('ok','failed','skipped')),
    latency_ms      INTEGER NOT NULL DEFAULT 0,
    error_code      TEXT,
    manifest_digest TEXT,
    created_at      DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE INDEX IF NOT EXISTS pipeline_stage_run_endpoint ON pipeline_stage_run(endpoint_id, stage, id);

-- T18/T24: manual-review queue for low-confidence / policy require_ack.
CREATE TABLE IF NOT EXISTS manual_review (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint_id  TEXT NOT NULL,
    reason_code  TEXT NOT NULL,
    detail_json  TEXT,
    rule_version TEXT,
    resolved_at  DATETIME,
    created_at   DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE INDEX IF NOT EXISTS manual_review_endpoint ON manual_review(endpoint_id, id);

-- T19: state write-back throttle bookkeeping.
CREATE TABLE IF NOT EXISTS state_write_throttle (
    endpoint_id   TEXT PRIMARY KEY,
    last_write_at DATETIME NOT NULL,
    pending_state TEXT,
    pending_flush INTEGER NOT NULL DEFAULT 0
);

-- T20/T14/T25: drift / digest mismatch / reconcile / fork / audit events.
CREATE TABLE IF NOT EXISTS drift_event (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint_id  TEXT NOT NULL,
    expected     TEXT NOT NULL,
    actual       TEXT NOT NULL,
    last_event_id INTEGER,
    detail_json  TEXT,
    created_at   DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE IF NOT EXISTS reconcile_event (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint_id  TEXT NOT NULL,
    kind         TEXT NOT NULL,
    detail_json  TEXT,
    created_at   DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE IF NOT EXISTS audit_log (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint_id  TEXT,
    component    TEXT NOT NULL,
    action       TEXT NOT NULL,
    detail_json  TEXT,
    created_at   DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE INDEX IF NOT EXISTS audit_log_endpoint ON audit_log(endpoint_id, id);

-- T21: schema-version migration matrix hints.
CREATE TABLE IF NOT EXISTS schema_migrations (
    from_version TEXT NOT NULL,
    to_version   TEXT NOT NULL,
    fields_json  TEXT NOT NULL,
    PRIMARY KEY (from_version, to_version)
);

-- T30: local mirror of ITSM incident status lookups.
CREATE TABLE IF NOT EXISTS incident_map (
    incident_id    TEXT PRIMARY KEY,
    endpoint_id    TEXT NOT NULL,
    payload_digest TEXT,
    status         TEXT,
    updated_at     DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

-- ===========================================================================
-- Indexes (spec §3.3 explicit + endpoint_config_event lookup)
-- ===========================================================================
CREATE INDEX IF NOT EXISTS heartbeat_endpoint_time
    ON heartbeat_log(endpoint_id, received_at DESC);

CREATE INDEX IF NOT EXISTS config_event_endpoint
    ON endpoint_config_event(endpoint_id, event_id DESC);

-- ===========================================================================
-- Triggers
-- ===========================================================================

-- T-block: endpoint_config_event is append-only; no UPDATE allowed
-- Spec §3.2 calls out: "顺序追加不可改写"
CREATE TRIGGER IF NOT EXISTS trigger_endpoint_config_event_no_update
BEFORE UPDATE ON endpoint_config_event
BEGIN
    SELECT RAISE(ABORT, 'config_event immutable');
END;

-- T-block: disabled endpoint cannot be reactivated except via admin trigger
-- Reactivate flow is allowed only when NEW.current_state = 'disabled'
CREATE TRIGGER IF NOT EXISTS trigger_endpoint_registry_no_op_when_disabled
BEFORE UPDATE ON endpoint_registry
WHEN OLD.current_state = 'disabled' AND NEW.current_state != 'disabled'
BEGIN
    SELECT RAISE(ABORT, 'disabled endpoint cannot be reactivated');
END;

-- ===========================================================================
-- Bootstrap row for schema_version (T3 will hash and update)
-- ===========================================================================
INSERT OR IGNORE INTO schema_version(version, hash)
VALUES (1, 'initial-v1');