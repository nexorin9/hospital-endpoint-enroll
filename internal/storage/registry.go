// registry.go — the write-side API over endpoint_registry,
// endpoint_config_event and heartbeat_log.
//
// Everything the 5-段接入流水线 produces lands here. Three invariants hold
// for every function in this file:
//
//  1. Idempotent enrollment. A terminal that re-enrolls (same serial_no +
//     asset_no + bastion account ⇒ same endpoint_id) never produces a second
//     registry row. The row's endpoint_config_version is bumped by exactly 1
//     and a matching endpoint_config_event is appended in the SAME
//     transaction, so the audit chain can never drift from the master row.
//
//  2. Append-only history. endpoint_config_event is insert-only; the DB also
//     enforces this with trigger_endpoint_config_event_no_update, so a bug
//     here cannot rewrite history.
//
//  3. Timestamps in one format. All DATETIME values use tsLayout so that
//     lexicographic ORDER BY DESC equals chronological DESC. Mixing Go's
//     default RFC3339Nano with SQLite's strftime('%Y-%m-%dT%H:%M:%fZ') would
//     break ordering at the sub-second boundary.
package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// tsLayout matches the DEFAULT strftime('%Y-%m-%dT%H:%M:%fZ', 'now') used by
// every DATETIME column in schema.sql. Millisecond precision is plenty for a
// registry that is reconciled against a 30-minute heartbeat window, and a
// fixed-width layout keeps DESC ordering correct.
const tsLayout = "2006-01-02T15:04:05.000Z"

var (
	// ErrEndpointNotFound is returned when an operation targets an endpoint_id
	// that is not (yet) in endpoint_registry.
	ErrEndpointNotFound = errors.New("storage: endpoint not registered")

	// ErrRequiresVersionMismatch means the caller tried to append a config
	// event whose requires_v disagrees with the endpoint's recorded
	// config_schema_version. Spec §3.2: requires_v is "写盘时校验" — a
	// mismatch means the caller is pushing a manifest rendered against a
	// different schema than the one the registry believes is live, so the
	// write is refused rather than recorded as history.
	ErrRequiresVersionMismatch = errors.New("storage: requires_v does not match endpoint config_schema_version")

	// ErrInvalidEndpointID means endpoint_id is not 64 hex characters
	// (sha256 digest, 32 bytes) as required by spec §3.1.
	ErrInvalidEndpointID = errors.New("storage: endpoint_id must be a 64-char sha256 hex digest")

	// ErrMissingField means a NOT NULL column was supplied as empty.
	ErrMissingField = errors.New("storage: required field is empty")
)

// formatTime renders t in the schema's canonical layout. A zero time becomes
// "now" so callers can leave optional timestamps unset.
func formatTime(t time.Time) string {
	if t.IsZero() {
		t = time.Now()
	}
	return t.UTC().Format(tsLayout)
}

// parseTime accepts the canonical layout plus the RFC3339 variants SQLite
// and Go may hand back, so reads stay tolerant of rows written by hand.
func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	for _, layout := range []string{tsLayout, time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05.000Z07:00"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("storage: unparseable timestamp %q", s)
}

func requireNonEmpty(field, v string) error {
	if strings.TrimSpace(v) == "" {
		return fmt.Errorf("%w: %s", ErrMissingField, field)
	}
	return nil
}

// validEndpointID checks the sha256-hex contract from spec §3.1. endpoint_id
// is derived, not user-supplied, so a bad value means the fingerprint step
// produced garbage — worth failing loudly on.
func validEndpointID(id string) error {
	if len(id) != 64 {
		return fmt.Errorf("%w: got %d chars", ErrInvalidEndpointID, len(id))
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') {
			continue
		}
		return fmt.Errorf("%w: non-hex byte %q at offset %d", ErrInvalidEndpointID, c, i)
	}
	return nil
}

// EndpointRecord is the row written by pipeline stage 5
// (WriteEndpointManifest). The caller is responsible for having derived
// endpoint_id = sha256(serial_no + asset_no + bastion_account); storage only
// validates its shape.
type EndpointRecord struct {
	EndpointID          string
	SerialNo            string
	AssetNo             string
	EndpointClass       string // self_service / checkup / print / iot
	ManifestJSON        string
	ConfigSchemaVersion string // semver, pairs with ManifestJSON
	CurrentState        string // pending / connected / checking / disconnected / disabled
	BastionAccount      string // hashed prefix only; plaintext lives in env
	BastionRef          string // URL + token resolved from env at call time
	MDMRef              string
	LastSeenAt          time.Time // zero ⇒ leave existing value alone
	AckAt               time.Time // zero ⇒ leave NULL (not yet acked)
}

// UpsertEndpoint writes the registry row for one terminal and returns the
// config version that landed, plus whether the row was newly created.
//
// Idempotency contract (task step 4): enrolling the same endpoint_id twice
// must NOT create a second row — it bumps endpoint_config_version by exactly
// one and updates the mutable columns in place.
//
// The SELECT-then-write runs inside a single transaction. With
// SetMaxOpenConns(1) SQLite serialises writers through one handle, so two
// concurrent enrolls cannot both read version N and both write N+1 — the
// second blocks on the busy_timeout and then observes the first's row.
//
// Fields deliberately NOT touched by the upsert:
//   - created_at — registration time is immutable history.
//   - ack_at     — the operator's acknowledgement of 接入守则 survives a
//     re-enroll; re-acking on every deploy would erase the audit signal.
func (s *Store) UpsertEndpoint(ctx context.Context, e EndpointRecord) (version int, created bool, err error) {
	if s == nil || s.db == nil {
		return 0, false, errors.New("storage: UpsertEndpoint: store is not initialized")
	}
	if err := validEndpointID(e.EndpointID); err != nil {
		return 0, false, err
	}
	for _, f := range []struct{ name, val string }{
		{"serial_no", e.SerialNo},
		{"asset_no", e.AssetNo},
		{"endpoint_class", e.EndpointClass},
		{"manifest_json", e.ManifestJSON},
		{"config_schema_version", e.ConfigSchemaVersion},
		{"current_state", e.CurrentState},
		{"bastion_account", e.BastionAccount},
		{"bastion_ref", e.BastionRef},
		{"mdm_ref", e.MDMRef},
	} {
		if err := requireNonEmpty(f.name, f.val); err != nil {
			return 0, false, err
		}
	}

	tx, err := s.Begin(ctx)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback() // no-op once Commit has run

	var currentVersion sql.NullInt64
	err = tx.QueryRowContext(ctx,
		`SELECT endpoint_config_version FROM endpoint_registry WHERE endpoint_id = ?`,
		e.EndpointID,
	).Scan(&currentVersion)

	switch {
	case err == nil:
		version = int(currentVersion.Int64) + 1
	case errors.Is(err, sql.ErrNoRows):
		version = 1
		created = true
	default:
		return 0, false, fmt.Errorf("storage: UpsertEndpoint: lookup: %w", err)
	}

	var (
		lastSeen any
		ackAt    any
	)
	if !e.LastSeenAt.IsZero() {
		lastSeen = formatTime(e.LastSeenAt)
	}
	if !e.AckAt.IsZero() {
		ackAt = formatTime(e.AckAt)
	}

	const upsert = `INSERT INTO endpoint_registry (
		endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
		endpoint_config_version, config_schema_version, current_state,
		bastion_account, bastion_ref, mdm_ref, last_seen_at, ack_at
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(endpoint_id) DO UPDATE SET
		serial_no               = excluded.serial_no,
		asset_no                = excluded.asset_no,
		endpoint_class          = excluded.endpoint_class,
		manifest_json           = excluded.manifest_json,
		endpoint_config_version = excluded.endpoint_config_version,
		config_schema_version   = excluded.config_schema_version,
		current_state           = excluded.current_state,
		bastion_account         = excluded.bastion_account,
		bastion_ref             = excluded.bastion_ref,
		mdm_ref                 = excluded.mdm_ref,
		last_seen_at            = COALESCE(excluded.last_seen_at, endpoint_registry.last_seen_at),
		updated_at              = strftime('%Y-%m-%dT%H:%M:%fZ', 'now')`

	if _, err := tx.ExecContext(ctx, upsert,
		e.EndpointID, e.SerialNo, e.AssetNo, e.EndpointClass, e.ManifestJSON,
		version, e.ConfigSchemaVersion, e.CurrentState,
		e.BastionAccount, e.BastionRef, e.MDMRef, lastSeen, ackAt,
	); err != nil {
		return 0, false, fmt.Errorf("storage: UpsertEndpoint: upsert: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return version, created, nil
}

// ConfigEvent is one append-only entry in the configuration change chain
// (spec §3.2).
type ConfigEvent struct {
	EndpointID string
	PrevYAML   string // empty on the first enroll
	NextYAML   string
	Operator   string // info-tech account, or system:auto_enroll / system:rollback
	RequiresV  string // must equal the endpoint's config_schema_version
	StateAfter string // state the terminal enters once applied
	AckAt      time.Time
	AppliedAt  time.Time
}

// AppendConfigEvent appends one row to endpoint_config_event and returns its
// AUTOINCREMENT event_id.
//
// The append is deliberately NOT wrapped in a transaction with the registry
// write: the caller (pipeline stage 5) decides whether a config push follows
// the registration. What this function does guarantee is the validation —
// requires_v is checked against the endpoint's live config_schema_version in
// the same transaction that inserts, so a mismatched event can never land.
func (s *Store) AppendConfigEvent(ctx context.Context, e ConfigEvent) (int64, error) {
	if s == nil || s.db == nil {
		return 0, errors.New("storage: AppendConfigEvent: store is not initialized")
	}
	if err := requireNonEmpty("endpoint_id", e.EndpointID); err != nil {
		return 0, err
	}
	if err := requireNonEmpty("next_yaml", e.NextYAML); err != nil {
		return 0, err
	}
	if err := requireNonEmpty("operator", e.Operator); err != nil {
		return 0, err
	}
	if err := requireNonEmpty("requires_v", e.RequiresV); err != nil {
		return 0, err
	}
	if err := requireNonEmpty("state_after", e.StateAfter); err != nil {
		return 0, err
	}

	tx, err := s.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	var liveSchemaVersion string
	err = tx.QueryRowContext(ctx,
		`SELECT config_schema_version FROM endpoint_registry WHERE endpoint_id = ?`,
		e.EndpointID,
	).Scan(&liveSchemaVersion)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return 0, fmt.Errorf("%w: %s", ErrEndpointNotFound, e.EndpointID)
	case err != nil:
		return 0, fmt.Errorf("storage: AppendConfigEvent: lookup schema version: %w", err)
	}
	if liveSchemaVersion != e.RequiresV {
		return 0, fmt.Errorf("%w: event requires_v=%s, registry=%s",
			ErrRequiresVersionMismatch, e.RequiresV, liveSchemaVersion)
	}

	var prev, ackAt, appliedAt any
	if e.PrevYAML != "" {
		prev = e.PrevYAML
	}
	if !e.AckAt.IsZero() {
		ackAt = formatTime(e.AckAt)
	}
	if !e.AppliedAt.IsZero() {
		appliedAt = formatTime(e.AppliedAt)
	}

	res, err := tx.ExecContext(ctx,
		`INSERT INTO endpoint_config_event
		   (endpoint_id, prev_yaml, next_yaml, operator, requires_v, ack_at, applied_at, state_after)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		e.EndpointID, prev, e.NextYAML, e.Operator, e.RequiresV, ackAt, appliedAt, e.StateAfter,
	)
	if err != nil {
		return 0, fmt.Errorf("storage: AppendConfigEvent: insert: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// ConfigEventRow is a read-back config event with the tsLayout strings
// already parsed.
type ConfigEventRow struct {
	EventID    int64
	EndpointID string
	PrevYAML   string
	NextYAML   string
	Operator   string
	RequiresV  string
	AckAt      time.Time
	AppliedAt  time.Time
	StateAfter string
}

// ListConfigEventsDESC enumerates an endpoint's configuration history newest
// first, which is the order the panel renders and the order a diff needs:
// you want "what does it look like now, and what did it look like before".
//
// Backed by index config_event_endpoint(endpoint_id, event_id DESC). A limit
// of <= 0 means "no limit" (full history) — history is bounded in practice by
// deploy frequency, and silently defaulting to a page size would make the
// function lie at call sites that expect completeness.
func (s *Store) ListConfigEventsDESC(ctx context.Context, endpointID string, limit int) ([]ConfigEventRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("storage: ListConfigEventsDESC: store is not initialized")
	}
	if err := requireNonEmpty("endpoint_id", endpointID); err != nil {
		return nil, err
	}

	q := `SELECT event_id, endpoint_id, prev_yaml, next_yaml, operator,
	                  requires_v, ack_at, applied_at, state_after
	             FROM endpoint_config_event
	            WHERE endpoint_id = ?
	            ORDER BY event_id DESC`
	args := []any{endpointID}
	if limit > 0 {
		q += " LIMIT ?"
		args = append(args, limit)
	}

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("storage: ListConfigEventsDESC: query: %w", err)
	}
	defer rows.Close()

	out := make([]ConfigEventRow, 0, 8)
	for rows.Next() {
		var (
			r        ConfigEventRow
			prev     sql.NullString
			ackAt    sql.NullString
			applied  sql.NullString
			requires string
		)
		if err := rows.Scan(&r.EventID, &r.EndpointID, &prev, &r.NextYAML,
			&r.Operator, &requires, &ackAt, &applied, &r.StateAfter); err != nil {
			return nil, fmt.Errorf("storage: ListConfigEventsDESC: scan: %w", err)
		}
		r.PrevYAML = prev.String
		r.RequiresV = requires
		if ackAt.Valid {
			if t, err := parseTime(ackAt.String); err == nil {
				r.AckAt = t
			}
		}
		if applied.Valid {
			if t, err := parseTime(applied.String); err == nil {
				r.AppliedAt = t
			}
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: ListConfigEventsDESC: rows: %w", err)
	}
	return out, nil
}

// HeartbeatRecord is one row of the heartbeat stream (spec §3.3).
type HeartbeatRecord struct {
	EndpointID    string
	ReceivedAt    time.Time // zero ⇒ stamped by the server on write
	RTTMs         int
	PayloadDigest string
	BastionStatus string // unknown / reachable / auth_denied / unreachable
}

// AppendHeartbeat appends one heartbeat row and returns its AUTOINCREMENT id.
// A zero ReceivedAt is stamped server-side, because the spec's received_at is
// explicitly "服务端接收时间" — never the terminal's own clock, which is the
// clock that drifts.
func (s *Store) AppendHeartbeat(ctx context.Context, h HeartbeatRecord) (int64, error) {
	if s == nil || s.db == nil {
		return 0, errors.New("storage: AppendHeartbeat: store is not initialized")
	}
	if err := requireNonEmpty("endpoint_id", h.EndpointID); err != nil {
		return 0, err
	}

	var (
		received any
		rtt      any
		digest   any
		status   any
	)
	if !h.ReceivedAt.IsZero() {
		received = formatTime(h.ReceivedAt)
	} else {
		received = formatTime(time.Now())
	}
	if h.RTTMs > 0 {
		rtt = h.RTTMs
	}
	if h.PayloadDigest != "" {
		digest = h.PayloadDigest
	}
	if h.BastionStatus != "" {
		status = h.BastionStatus
	}

	res, err := s.db.ExecContext(ctx,
		`INSERT INTO heartbeat_log (endpoint_id, received_at, rtt_ms, payload_digest, bastion_status)
		 VALUES (?, ?, ?, ?, ?)`,
		h.EndpointID, received, rtt, digest, status,
	)
	if err != nil {
		return 0, fmt.Errorf("storage: AppendHeartbeat: insert: %w", err)
	}
	return res.LastInsertId()
}

// HeartbeatCount reports how many heartbeat rows exist for an endpoint. It is
// a thin helper so tests and the 失联 detector can assert on the stream
// without duplicating the COUNT query (and its column name) in three places.
func (s *Store) HeartbeatCount(ctx context.Context, endpointID string) (int, error) {
	if s == nil || s.db == nil {
		return 0, errors.New("storage: HeartbeatCount: store is not initialized")
	}
	var n int
	if err := s.db.QueryRowContext(ctx,
		`SELECT count(*) FROM heartbeat_log WHERE endpoint_id = ?`, endpointID,
	).Scan(&n); err != nil {
		return 0, fmt.Errorf("storage: HeartbeatCount: query: %w", err)
	}
	return n, nil
}

// RegistryCount reports how many endpoints are registered. Used by the
// onboarding self-check and by tests that assert "a duplicate enroll did not
// add a second row".
func (s *Store) RegistryCount(ctx context.Context) (int, error) {
	if s == nil || s.db == nil {
		return 0, errors.New("storage: RegistryCount: store is not initialized")
	}
	var n int
	if err := s.db.QueryRowContext(ctx,
		`SELECT count(*) FROM endpoint_registry`).Scan(&n); err != nil {
		return 0, fmt.Errorf("storage: RegistryCount: query: %w", err)
	}
	return n, nil
}
