package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
)

// DB is a thin alias used internally so callers can pass either a real
// *sql.DB or a Tx interchangeably. It exists so business code can write:
//
//	tx, err := storage.Tx(ctx, db)
//	defer storage.Rollback(tx)
//
// without caring whether the underlying type is sql.DB or sql.Tx — both
// satisfy the same interface for Exec/Query/QueryContext.
type DB interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Tx wraps sql.Tx so callers can defer Rollback without thinking about
// whether Commit has already fired. If Commit succeeded, Rollback is a
// documented no-op (returns sql.ErrTxDone), which we swallow to keep the
// defer pattern clean.
type Tx struct {
	tx     *sql.Tx
	done   bool
	parent *sql.DB
}

// Begin starts a transaction on the given DB. Returns error if the DB is
// nil or already in a transaction (modernc/sqlite serializes anyway).
func (s *Store) Begin(ctx context.Context) (*Tx, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("storage: Begin: store is not initialized")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("storage: BeginTx: %w", err)
	}
	return &Tx{tx: tx, parent: s.db}, nil
}

// ExecContext delegates to the underlying *sql.Tx.
func (t *Tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if t == nil || t.tx == nil {
		return nil, errors.New("storage: Tx.ExecContext: tx is nil")
	}
	return t.tx.ExecContext(ctx, query, args...)
}

// QueryContext delegates to the underlying *sql.Tx.
func (t *Tx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if t == nil || t.tx == nil {
		return nil, errors.New("storage: Tx.QueryContext: tx is nil")
	}
	return t.tx.QueryContext(ctx, query, args...)
}

// QueryRowContext delegates to the underlying *sql.Tx.
func (t *Tx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	if t == nil || t.tx == nil {
		return nil
	}
	return t.tx.QueryRowContext(ctx, query, args...)
}

// Commit closes the transaction. Idempotent: a second call returns nil
// without re-committing.
func (t *Tx) Commit() error {
	if t == nil || t.tx == nil {
		return errors.New("storage: Tx.Commit: tx is nil")
	}
	if t.done {
		return nil
	}
	if err := t.tx.Commit(); err != nil {
		return fmt.Errorf("storage: tx.Commit: %w", err)
	}
	t.done = true
	return nil
}

// Rollback closes the transaction. Safe to call after Commit (returns nil).
func (t *Tx) Rollback() error {
	if t == nil || t.tx == nil {
		return errors.New("storage: Tx.Rollback: tx is nil")
	}
	if t.done {
		return nil
	}
	if err := t.tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return fmt.Errorf("storage: tx.Rollback: %w", err)
	}
	t.done = true
	return nil
}

// Store wraps a *sql.DB plus a tiny bit of bookkeeping (path the DB was
// opened from, mainly for logging). Allocate via NewStore.
type Store struct {
	db   *sql.DB
	path string
}

// NewStore opens a DB and runs migrations in one call. Convenience for
// server startup and the migrate-smoke binary; tests prefer Open + Migrate
// separately so they can poke schema state between steps.
func NewStore(ctx context.Context) (*Store, error) {
	db, err := Open(ctx)
	if err != nil {
		return nil, err
	}
	if err := Migrate(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, path: dbAddrFromEnv()}, nil
}

// DB returns the underlying *sql.DB. Business code that just wants to
// execute a one-shot read or write uses this; multi-statement work goes
// through Begin.
func (s *Store) DB() *sql.DB { return s.db }

// ExecContext delegates to the underlying *sql.DB. Its presence lets a
// *Store satisfy the small ExecContext/QueryContext/QueryRowContext interfaces
// declared by the gateway and heartbeat packages without a wrapper, so those
// packages can take a single store value whether tests hand them a raw
// *sql.DB or the production *storage.Store.
func (s *Store) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return s.db.ExecContext(ctx, query, args...)
}

// QueryContext delegates to the underlying *sql.DB (see ExecContext).
func (s *Store) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return s.db.QueryContext(ctx, query, args...)
}

// QueryRowContext delegates to the underlying *sql.DB (see ExecContext).
func (s *Store) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return s.db.QueryRowContext(ctx, query, args...)
}

// Path returns the DB_PATH the store was opened from. Useful for logs.
func (s *Store) Path() string { return s.path }

// Close releases the underlying *sql.DB. Safe to call multiple times.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

// Tx is an alias kept at package scope so callers can write
// `storage.Tx` without stuttering.
type TxFn = Tx

// dbAddrFromEnv is a private helper for log/diagnostic output.
func dbAddrFromEnv() string {
	return os.Getenv("DB_PATH")
}
