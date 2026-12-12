// Package heartbeat — log.go
//
// §3 heartbeat log writer + monthly archive rotation.
//
// The listener (T21) and the watcher (T22) both call AppendHeartbeat
// to record a heartbeat_log row. We centralise the INSERT here so the
// bastion_status enum pre-flight, the rtt / digest / bastion NULL
// handling, and the per-month JSONL archive line are all applied
// uniformly. The archive file is the "long tail" copy of every
// heartbeat that landed in the DB; the DB is the authoritative
// source for the panel's recent-history view (heartbeat_endpoint_time
// index limits the panel to a 30-day window), the JSONL file is what
// the operator feeds to the on-call SFTP share every month for cold
// storage / DRP.
//
// Rotation rule: each calendar month owns one file
// "heartbeat-archive/YYYY-MM.jsonl". The writer opens the file with
// O_APPEND | O_CREATE so an existing month's file is appended to
// (operator-side append-only contract). When the clock crosses into a
// new month, the next AppendHeartbeat opens a new file — old files
// are never truncated, renamed, or deleted by this code.
//
// What lives outside this file:
//
//   - The HTTP wire-up of POST /api/v1/endpoints/{id}/heartbeat lives
//     in internal/api/handlers_heartbeat.go (T34); AppendHeartbeat
//     only writes the log row, it does not touch last_seen_at,
//     current_state, or the SSE event — those are listener.go's
//     responsibility because only the listener performs a state
//     transition. Watcher-side heartbeats (bastion_status=unreachable
//     for the 30min→checking promotion) also call AppendHeartbeat via
//     SQLStateTrans.ToChecking (watcher.go).
//   - The "monthly archive shipped to backup SFTP" job is a separate
//     cron (T42) that reads *.jsonl files and rsyncs them; this
//     file only writes.
package heartbeat

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Sentinel errors AppendHeartbeat can return. They compose via
// fmt.Errorf with %w so callers can branch on the broad class with
// errors.Is and read err.Error() for the specifics.
var (
	// ErrHeartbeatLogStoreMissing is returned when the caller
	// hands in a nil Store. We refuse to silently fall back to a
	// fresh in-memory DB; the log row is the audit source of
	// truth and must land somewhere the operator controls.
	ErrHeartbeatLogStoreMissing = errors.New("heartbeat.Log: store is required")

	// ErrHeartbeatLogEndpointIDMissing is returned when the
	// endpoint_id is empty. Mirrors listener.go's
	// ErrEndpointIDMissing so callers can branch on the same
	// semantic.
	ErrHeartbeatLogEndpointIDMissing = errors.New("heartbeat.Log: endpoint_id is required")

	// ErrHeartbeatLogBastionStatusInvalid is returned when the
	// payload supplies a bastion_status that is not in the
	// closed enum ("unknown","reachable","auth_denied",
	// "unreachable"). The heartbeat_log CHECK constraint
	// would refuse the INSERT anyway, so we pre-flight to give
	// the caller a clear message.
	ErrHeartbeatLogBastionStatusInvalid = errors.New("heartbeat.Log: bastion_status must be one of unknown|reachable|auth_denied|unreachable")

	// ErrHeartbeatLogArchiveDirMissing is returned when the
	// caller hands in a nil or zero-value LogConfig. The
	// archive directory is part of the durable contract (the
	// on-call SFTP share reads from it), so an unset path
	// cannot be treated as "skip archiving".
	ErrHeartbeatLogArchiveDirMissing = errors.New("heartbeat.Log: archive directory is required")

	// ErrHeartbeatLogArchive wraps I/O failures from the
	// per-month JSONL append. A failed archive write is a
	// durable-storage problem: the DB row may have already
	// committed (we write the DB first), so the caller is
	// expected to log the error and rely on the
	// reconcile-from-DB cron (T42) to backfill the archive
	// file. We never silently swallow the error.
	ErrHeartbeatLogArchive = errors.New("heartbeat.Log: archive write failed")
)

// insertHeartbeatLogBareSQL is the canonical INSERT into
// heartbeat_log. We accept nil rtt / nil digest / empty bastion
// (defaulted to "unknown" before binding) so caller sites don't have
// to special-case pointer types. The column order matches schema.sql.
const insertHeartbeatLogBareSQL = `INSERT INTO heartbeat_log
    (endpoint_id, received_at, rtt_ms, payload_digest, bastion_status)
    VALUES (?, ?, ?, ?, ?)`

// LogConfig configures the archive root. ArchiveDir is the directory
// the per-month JSONL files live in; the file is
// "{ArchiveDir}/YYYY-MM.jsonl". The directory is created on first
// write if it does not exist; we never delete or rotate inside this
// package (the cron at T42 ships old files to backup SFTP).
type LogConfig struct {
	// ArchiveDir is the directory the per-month JSONL files
	// live in. Required.
	ArchiveDir string
}

// Log bundles the storage seam and the archive config so the
// AppendHeartbeat entrypoint does not need both arguments on every
// call. The mutex guards archive-file appends: the underlying
// *os.File is not safe for concurrent use, and a real concurrent
// burst (parallel goroutines for two endpoints racing on the same
// month) would otherwise interleave JSONL bytes.
type Log struct {
	mu     sync.Mutex
	store  Store
	cfg    LogConfig
	clock  func() time.Time
}

// NewLog constructs a Log writer. Store must be non-nil; cfg.ArchiveDir
// must be non-empty. clock may be nil (defaults to time.Now) — the
// watcher tests inject a fake clock via the WithClock option (so the
// archive filename is deterministic in tests).
func NewLog(store Store, cfg LogConfig) (*Log, error) {
	if store == nil {
		return nil, ErrHeartbeatLogStoreMissing
	}
	if strings.TrimSpace(cfg.ArchiveDir) == "" {
		return nil, ErrHeartbeatLogArchiveDirMissing
	}
	return &Log{store: store, cfg: cfg, clock: time.Now}, nil
}

// WithClock replaces the time source. Used by tests so archive
// filenames are deterministic; nil is treated as "keep current
// clock".
func (l *Log) WithClock(clock func() time.Time) *Log {
	if l == nil {
		return nil
	}
	if clock != nil {
		l.clock = clock
	}
	return l
}

// AppendHeartbeat writes a single heartbeat_log row and appends a
// matching JSONL line to the per-month archive file.
//
//   - id must be non-empty (trimmed); empty →
//     ErrHeartbeatLogEndpointIDMissing.
//   - rttMs may be nil (recorded as NULL); pass &v to record.
//   - payloadDigest may be empty (recorded as NULL).
//   - bastionStatus must be one of the closed enum
//     ("unknown","reachable","auth_denied","unreachable"); empty is
//     defaulted to "unknown". An unrecognised non-empty value
//     returns ErrHeartbeatLogBastionStatusInvalid *before* any DB or
//     archive write.
//
// Order: the DB INSERT is issued first; the archive append happens
// only after ExecContext succeeds. If the archive append fails, the
// DB row is preserved and the error is returned as a wrapped
// ErrHeartbeatLogArchive. The reconcile-from-DB cron (T42) is the
// repair path; we never roll back the DB row to "undo" the archive
// failure (audit chain beats archive completeness).
//
// receivedAt is the time source: the JSONL line records the same
// instant as the DB column. Callers that want a specific instant
// should use AppendHeartbeatAt.
func (l *Log) AppendHeartbeat(
	ctx context.Context,
	id string,
	rttMs *int,
	payloadDigest string,
	bastionStatus string,
) error {
	return l.AppendHeartbeatAt(ctx, id, rttMs, payloadDigest, bastionStatus, l.clock())
}

// AppendHeartbeatAt is AppendHeartbeat with an explicit receivedAt.
// Watcher tests use this to plant rows with a fake clock; production
// callers should use AppendHeartbeat.
func (l *Log) AppendHeartbeatAt(
	ctx context.Context,
	id string,
	rttMs *int,
	payloadDigest string,
	bastionStatus string,
	receivedAt time.Time,
) error {
	if l == nil || l.store == nil {
		return ErrHeartbeatLogStoreMissing
	}
	endpointID := strings.TrimSpace(id)
	if endpointID == "" {
		return ErrHeartbeatLogEndpointIDMissing
	}
	// Default bastion_status to "unknown" so the CHECK constraint
	// is never violated by an empty value. An explicit non-empty
	// value that is not in the closed enum is rejected.
	bastion := strings.TrimSpace(bastionStatus)
	if bastion == "" {
		bastion = "unknown"
	}
	if _, ok := allowedBastionStatuses[bastion]; !ok {
		return fmt.Errorf("%w: got %q", ErrHeartbeatLogBastionStatusInvalid, bastion)
	}

	// Normalise receivedAt: we always persist UTC. The DB column
	// is DATETIME (no tz) but our canonical wire format is
	// RFC3339Nano UTC.
	receivedAt = receivedAt.UTC()

	// (1) DB INSERT first. A nil rtt / empty digest becomes SQL
	// NULL; we pass them as typed nils via `any`.
	var rtt any
	if rttMs != nil {
		rtt = *rttMs
	}
	var digest any
	if d := strings.TrimSpace(payloadDigest); d != "" {
		digest = d
	}
	if _, err := l.store.ExecContext(ctx, insertHeartbeatLogBareSQL,
		endpointID, receivedAt, rtt, digest, bastion,
	); err != nil {
		return fmt.Errorf("heartbeat.Log: insert heartbeat_log: %w", err)
	}

	// (2) Archive append. We serialise per-Log so two
	// concurrent goroutines on the same month cannot interleave
	// JSONL bytes. The DB row is the source of truth; if the
	// archive append fails, the reconcile-from-DB cron (T42)
	// backfills the file from the DB.
	if err := l.appendArchive(endpointID, receivedAt, rttMs, payloadDigest, bastion); err != nil {
		return err
	}
	return nil
}

// appendArchive writes a single JSONL line to
// "{ArchiveDir}/YYYY-MM.jsonl". The file is opened with O_APPEND so
// repeat writes in the same month land in the same file. The
// directory is created with 0o755 on first write.
func (l *Log) appendArchive(
	endpointID string,
	receivedAt time.Time,
	rttMs *int,
	payloadDigest string,
	bastionStatus string,
) error {
	// Build the JSONL line. We keep the shape flat and
	// consumer-friendly: every field is the same name the DB
	// column uses, plus an `archive_month` key so a downstream
	// consumer reading concatenated files can group by month
	// without parsing the filename.
	row := struct {
		EndpointID    string `json:"endpoint_id"`
		ReceivedAt    string `json:"received_at"`
		RTTMs         *int   `json:"rtt_ms,omitempty"`
		PayloadDigest string `json:"payload_digest,omitempty"`
		BastionStatus string `json:"bastion_status"`
		ArchiveMonth  string `json:"archive_month"`
	}{
		EndpointID:    endpointID,
		ReceivedAt:    receivedAt.Format(time.RFC3339Nano),
		RTTMs:         rttMs,
		PayloadDigest: payloadDigest,
		BastionStatus: bastionStatus,
		ArchiveMonth:  receivedAt.Format("2006-01"),
	}
	line, err := json.Marshal(row)
	if err != nil {
		return fmt.Errorf("%w: marshal: %v", ErrHeartbeatLogArchive, err)
	}
	line = append(line, '\n')

	path := monthlyArchivePath(l.cfg.ArchiveDir, receivedAt)

	// Serialise file appends: os.File.Write is not safe for
	// concurrent use on the same *os.File handle, and
	// open-write-close per call is too expensive for the
	// 60s-tick heartbeats we expect.
	l.mu.Lock()
	defer l.mu.Unlock()

	if err := os.MkdirAll(l.cfg.ArchiveDir, 0o755); err != nil {
		return fmt.Errorf("%w: mkdir %s: %v", ErrHeartbeatLogArchive, l.cfg.ArchiveDir, err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("%w: open %s: %v", ErrHeartbeatLogArchive, path, err)
	}
	// Buffered writer keeps the per-call syscall cost low for
	// bursts. We flush + close so a reader (the T42 cron)
	// sees the line on disk immediately.
	bw := bufio.NewWriter(f)
	if _, err := bw.Write(line); err != nil {
		_ = f.Close()
		return fmt.Errorf("%w: write %s: %v", ErrHeartbeatLogArchive, path, err)
	}
	if err := bw.Flush(); err != nil {
		_ = f.Close()
		return fmt.Errorf("%w: flush %s: %v", ErrHeartbeatLogArchive, path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("%w: close %s: %v", ErrHeartbeatLogArchive, path, err)
	}
	return nil
}

// monthlyArchivePath returns the per-month JSONL file path. Public
// so tests (and the T42 reconcile cron) can compute the same path
// the writer uses.
func monthlyArchivePath(archiveDir string, t time.Time) string {
	return filepath.Join(archiveDir, t.UTC().Format("2006-01")+".jsonl")
}

// readArchiveLines is a small helper for the integration tests and
// the T42 reconcile cron: it reads a JSONL file line-by-line. The
// returned slice is empty (not nil) for an absent file — an
// "operator deleted the archive file" is recoverable, not an error.
func readArchiveLines(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []string{}, nil
		}
		return nil, err
	}
	defer f.Close()
	var out []string
	sc := bufio.NewScanner(f)
	// Heartbeat archive lines are short (≤ 256 bytes), but a
	// payload_digest in a future schema could be larger. 1 MiB is
	// a safe upper bound for a single JSONL line.
	sc.Buffer(make([]byte, 0, 1024), 1<<20)
	for sc.Scan() {
		out = append(out, sc.Text())
	}
	if err := sc.Err(); err != nil {
		return out, err
	}
	return out, nil
}

// ensure io is referenced — the bufio.Scanner above is the primary
// reader, but a future caller (the T42 cron) may want to stream
// directly. Suppress the "imported and not used" warning without
// pulling in another file.
var _ = io.EOF
