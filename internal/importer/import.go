package importer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// Constants mirror pipeline/write.go so an imported ledger row is
// indistinguishable, at the schema level, from one enrolled through the
// pipeline. They are local rather than imported to keep this package's build
// free of semver / jsonschema / cobra (see doc.go).
const (
	DefaultRequiresV = "1.0.0"
	DefaultOperator  = "system:asset_ledger_import"
	InitialState     = "pending"
	InitialVersion   = 1

	BastionRefPending = "pending://bastion"
	MDMRefPending     = "pending://mdm"
)

// EndpointIDFromFingerprint is byte-for-byte pipeline.EndpointIdFromFingerprint:
// sha256(serial_no + NUL + asset_no + NUL + bastion_account) as 64 hex chars.
// The NUL separators prevent ("AB","C") and ("A","BC") from colliding.
func EndpointIDFromFingerprint(serialNo, assetNo, bastionAccount string) string {
	h := sha256.New()
	h.Write([]byte(serialNo))
	h.Write([]byte{0})
	h.Write([]byte(assetNo))
	h.Write([]byte{0})
	h.Write([]byte(bastionAccount))
	return hex.EncodeToString(h.Sum(nil))
}

// HashAccountPrefix keeps the bastion account plaintext out of the database:
// spec §3.1 says only a hash prefix is stored, plaintext lives in env. The
// full account still participates in EndpointIDFromFingerprint above, so
// importer and pipeline derive the same identity from the same input.
func HashAccountPrefix(account string) string {
	sum := sha256.Sum256([]byte(account))
	return hex.EncodeToString(sum[:])[:8]
}

// ImportOptions tunes the metadata stamped on every imported row.
type ImportOptions struct {
	RequiresV string
	Operator  string
}

func (o ImportOptions) withDefaults() ImportOptions {
	if strings.TrimSpace(o.RequiresV) == "" {
		o.RequiresV = DefaultRequiresV
	}
	if strings.TrimSpace(o.Operator) == "" {
		o.Operator = DefaultOperator
	}
	return o
}

// ReportRow is one line of the import report, keyed to the source row.
type ReportRow struct {
	Line       int
	Status     string
	Reason     string
	SerialNo   string
	EndpointID string
	Detail     string
}

// Report summarises one Import call. Inserted/Skipped/Failed are derived from
// Rows so the CSV artifact and the in-memory summary can never disagree.
type Report struct {
	Rows                      []ReportRow
	Inserted, Skipped, Failed int
}

// pendingRow joins validation outcomes and import outcomes into one ordered
// stream, so the report follows the source file line by line even when a table
// contains a mix of good and dirty rows.
type pendingRow struct {
	line  int
	valid *ValidRecord
	skip  *SkippedRecord
}

// Import validates every table and lands all valid rows in ONE transaction.
// Each row is idempotent: an endpoint_id already present in the registry (or
// seen earlier in the same import) is skipped instead of inserted. A per-row
// SAVEPOINT keeps a single failed INSERT from poisoning the rest of the batch
// while still commuting the whole batch atomically at the end.
func Import(ctx context.Context, store *storage.Store, tables []*Table, opts ImportOptions) (*Report, error) {
	if store == nil {
		return nil, errors.New("importer: Import: store is nil")
	}
	opts = opts.withDefaults()

	var pending []pendingRow
	for _, t := range tables {
		if t == nil {
			continue
		}
		valid, skipped := Validate(t)
		validByLine := make(map[int]ValidRecord, len(valid))
		for _, v := range valid {
			validByLine[v.Line] = v
		}
		skipByLine := make(map[int]SkippedRecord, len(skipped))
		for _, s := range skipped {
			s.Detail = fmt.Sprintf("[%s] %s", t.Format, s.Detail)
			skipByLine[s.Line] = s
		}
		// Walk the source rows so the report, the validation outcome and the
		// original file line up even when good and dirty rows are interleaved.
		for _, src := range t.Rows {
			if v, ok := validByLine[src.Line]; ok {
				v := v
				pending = append(pending, pendingRow{line: v.Line, valid: &v})
				continue
			}
			if s, ok := skipByLine[src.Line]; ok {
				s := s
				pending = append(pending, pendingRow{line: s.Line, skip: &s})
			}
		}
	}

	report := &Report{}
	tx, err := store.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback() // no-op after a successful Commit

	seen := make(map[string]bool, len(pending))
	sp := 0
	for _, p := range pending {
		if p.skip != nil {
			report.Rows = append(report.Rows, ReportRow{
				Line: p.line, Status: StatusSkipped, Reason: p.skip.Reason, Detail: p.skip.Detail,
			})
			continue
		}
		rec := *p.valid
		id := EndpointIDFromFingerprint(rec.SerialNo, rec.AssetNo, rec.BastionAccount)

		if seen[id] {
			report.Rows = append(report.Rows, ReportRow{
				Line: p.line, Status: StatusSkipped, Reason: ReasonDuplicateID,
				SerialNo: rec.SerialNo, EndpointID: id,
				Detail: "同一批次内重复，幂等跳过（未新增行）",
			})
			continue
		}
		var probe int
		lookupErr := tx.QueryRowContext(ctx,
			`SELECT 1 FROM endpoint_registry WHERE endpoint_id = ?`, id,
		).Scan(&probe)
		switch {
		case lookupErr == nil:
			report.Rows = append(report.Rows, ReportRow{
				Line: p.line, Status: StatusSkipped, Reason: ReasonDuplicateID,
				SerialNo: rec.SerialNo, EndpointID: id,
				Detail: "endpoint_id 已存在，幂等跳过（未新增行）",
			})
			continue
		case !errors.Is(lookupErr, sql.ErrNoRows):
			report.Rows = append(report.Rows, ReportRow{
				Line: p.line, Status: StatusFailed, Reason: ReasonDBError,
				SerialNo: rec.SerialNo, EndpointID: id,
				Detail: "查询 endpoint_id 失败: " + lookupErr.Error(),
			})
			continue
		}

		manifest, err := buildManifest(rec, opts)
		if err != nil {
			report.Rows = append(report.Rows, ReportRow{
				Line: p.line, Status: StatusFailed, Reason: ReasonDBError,
				SerialNo: rec.SerialNo, EndpointID: id, Detail: err.Error(),
			})
			continue
		}

		sp++
		spName := fmt.Sprintf("importer_row_%d", sp)
		if _, err := tx.ExecContext(ctx, "SAVEPOINT "+spName); err != nil {
			return nil, fmt.Errorf("importer: SAVEPOINT: %w", err)
		}
		writeErr := writeRow(ctx, tx, id, rec, manifest, opts)
		if writeErr != nil {
			_, _ = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+spName)
			_, _ = tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName)
			report.Rows = append(report.Rows, ReportRow{
				Line: p.line, Status: StatusFailed, Reason: ReasonDBError,
				SerialNo: rec.SerialNo, EndpointID: id, Detail: writeErr.Error(),
			})
			continue
		}
		if _, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+spName); err != nil {
			return nil, fmt.Errorf("importer: RELEASE SAVEPOINT: %w", err)
		}
		seen[id] = true
		report.Rows = append(report.Rows, ReportRow{
			Line: p.line, Status: StatusSuccess, Reason: "IMPORTED",
			SerialNo: rec.SerialNo, EndpointID: id,
			Detail: fmt.Sprintf("新增注册行与首条 config_event（%s 第 %d 行）", rec.SourceFormat, rec.Line),
		})
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("importer: commit: %w", err)
	}
	for _, r := range report.Rows {
		switch r.Status {
		case StatusSuccess:
			report.Inserted++
		case StatusSkipped:
			report.Skipped++
		case StatusFailed:
			report.Failed++
		}
	}
	return report, nil
}

// writeRow inserts the registry row and its first config_event. prev_yaml is
// SQL NULL — the "初始 manifest" marker used everywhere else in the system.
func writeRow(ctx context.Context, tx *storage.Tx, id string, rec ValidRecord, manifest string, opts ImportOptions) error {
	const insertRegistry = `INSERT INTO endpoint_registry (
		endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
		endpoint_config_version, config_schema_version, current_state,
		bastion_account, bastion_ref, mdm_ref
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if _, err := tx.ExecContext(ctx, insertRegistry,
		id, rec.SerialNo, rec.AssetNo, rec.EndpointClass, manifest,
		InitialVersion, opts.RequiresV, InitialState,
		HashAccountPrefix(rec.BastionAccount), BastionRefPending, MDMRefPending,
	); err != nil {
		return fmt.Errorf("upsert registry: %w", err)
	}
	const insertEvent = `INSERT INTO endpoint_config_event (
		endpoint_id, prev_yaml, next_yaml, operator, requires_v, state_after
	) VALUES (?, NULL, ?, ?, ?, ?)`
	if _, err := tx.ExecContext(ctx, insertEvent,
		id, manifest, opts.Operator, opts.RequiresV, InitialState,
	); err != nil {
		return fmt.Errorf("append initial config_event: %w", err)
	}
	return nil
}

// buildManifest renders the minimum registry snapshot. JSON is a subset of
// YAML, so the same bytes are valid in next_yaml; keys are sorted by
// encoding/json for deterministic re-import comparison.
func buildManifest(rec ValidRecord, opts ImportOptions) (string, error) {
	doc := map[string]any{
		"serial_no":             rec.SerialNo,
		"asset_no":              rec.AssetNo,
		"endpoint_class":        rec.EndpointClass,
		"bastion_account":       HashAccountPrefix(rec.BastionAccount),
		"config_schema_version": opts.RequiresV,
		"imported_from": map[string]any{
			"format": rec.SourceFormat,
			"line":   rec.Line,
		},
	}
	b, err := json.Marshal(doc)
	if err != nil {
		return "", fmt.Errorf("importer: render manifest: %w", err)
	}
	return string(b), nil
}

// WriteReport writes reports/import_report.csv. Columns are stable so the
// artifact can be diffed between runs and opened directly in Excel.
func WriteReport(outPath string, r *Report) error {
	if r == nil {
		return errors.New("importer: WriteReport: report is nil")
	}
	if dir := filepath.Dir(outPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("importer: mkdir %s: %w", dir, err)
		}
	}
	f, err := os.Create(outPath)
	if err != nil {
		return fmt.Errorf("importer: create report %s: %w", outPath, err)
	}
	defer f.Close()

	w := csv.NewWriter(f)
	if err := w.Write([]string{"line_no", "status", "reason_code", "serial_no", "endpoint_id", "detail"}); err != nil {
		return err
	}
	for _, row := range r.Rows {
		if err := w.Write([]string{
			fmt.Sprintf("%d", row.Line), row.Status, row.Reason,
			row.SerialNo, row.EndpointID, row.Detail,
		}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}
