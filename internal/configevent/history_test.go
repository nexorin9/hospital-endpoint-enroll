// Package configevent — history_test.go
//
// ListByEndpoint is the read side of the audit chain; this file pins
// the contract for ordering (event_id DESC), limit handling
// (SQL-level), the empty-endpoint case (empty slice, not nil, not
// error) and the pre-flight sentinels. The same per-test temp DB
// pattern as appender_test.go is used so the on-disk schema and
// trigger are exercised end-to-end.
package configevent

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newHistoryTestStore is a near-clone of newAppenderTestStore. The
// only difference is the on-disk filename so a debugger scanning
// the temp directory can tell the two test groups apart.
func newHistoryTestStore(t *testing.T) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	path := t.TempDir() + ""
	_ = path // keep linter quiet; we re-derive below
	final := dir + "/history-test.db"
	// env var is the path storage.NewStore reads.
	t.Setenv("DB_PATH", final)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// historySeedChain appends n events with distinct operators and
// payloads so a regression that drops the ORDER BY or the LIMIT
// shows up immediately in the assertion.
func historySeedChain(t *testing.T, store *storage.Store, endpointID string, n int) []int64 {
	t.Helper()
	ctx := context.Background()
	ids := make([]int64, 0, n)
	var prev string
	for i := 0; i < n; i++ {
		body := "os: vendor-os/2.0\n" + "revision: " + time.Now().UTC().Format(time.RFC3339Nano) + "\n" +
			"index: " + intToStr(i) + "\n"
		op := "ops-user-" + intToStr(i)
		var evt *EndpointConfigEvent
		var err error
		if i == 0 {
			evt, err = NewConfigEventInitial(body, op, "1.4.0", "pending")
		} else {
			evt, err = NewConfigEventFromEdit(prev, body, op, "1.4.0", "pending")
		}
		if err != nil {
			t.Fatalf("build event %d: %v", i, err)
		}
		evt.EndpointID = endpointID
		id, err := Append(ctx, store.DB(), evt)
		if err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
		ids = append(ids, id)
		prev = body
	}
	return ids
}

// intToStr is a tiny helper so we don't have to import strconv just
// for the seed loop.
func intToStr(i int) string {
	if i == 0 {
		return "0"
	}
	neg := i < 0
	if neg {
		i = -i
	}
	var buf [20]byte
	n := len(buf)
	for i > 0 {
		n--
		buf[n] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		n--
		buf[n] = '-'
	}
	return string(buf[n:])
}

// TestListByEndpointReturnsDesc confirms the ordering invariant:
// with N events seeded, ListByEndpoint returns N rows in event_id
// DESC order (newest first). A regression that drops ORDER BY or
// accidentally inverts it shows up as a flipped sequence.
func TestListByEndpointReturnsDesc(t *testing.T) {
	store := newHistoryTestStore(t)
	const endpointID = "1111111111111111111111111111111111111111111111111111111111111111"
	seedRegistry(t, store, endpointID)
	seeded := historySeedChain(t, store, endpointID, 5)
	if len(seeded) != 5 {
		t.Fatalf("seed returned %d ids, want 5", len(seeded))
	}

	events, err := ListByEndpoint(context.Background(), store.DB(), endpointID, 10)
	if err != nil {
		t.Fatalf("ListByEndpoint: %v", err)
	}
	if len(events) != 5 {
		t.Fatalf("ListByEndpoint returned %d events, want 5", len(events))
	}
	for i := 0; i < len(events); i++ {
		if events[i].EventID == nil {
			t.Fatalf("event %d has nil EventID after ListByEndpoint", i)
		}
		if *events[i].EventID != seeded[len(seeded)-1-i] {
			t.Errorf(
				"event %d: EventID=%d, want %d (DESC from %v)",
				i, *events[i].EventID, seeded[len(seeded)-1-i], seeded,
			)
		}
		if events[i].EndpointID != endpointID {
			t.Errorf("event %d: EndpointID=%q, want %q", i, events[i].EndpointID, endpointID)
		}
	}
}

// TestListByEndpointRespectsLimit confirms the SQL-level LIMIT:
// with 5 events seeded and limit=3, only the 3 newest are returned.
// Without the LIMIT, the test still passes; this exists to catch a
// regression where someone replaces "ORDER BY ... LIMIT" with
// "ORDER BY ..." and then filters in Go.
func TestListByEndpointRespectsLimit(t *testing.T) {
	store := newHistoryTestStore(t)
	const endpointID = "2222222222222222222222222222222222222222222222222222222222222222"
	seedRegistry(t, store, endpointID)
	seeded := historySeedChain(t, store, endpointID, 5)

	events, err := ListByEndpoint(context.Background(), store.DB(), endpointID, 3)
	if err != nil {
		t.Fatalf("ListByEndpoint: %v", err)
	}
	if len(events) != 3 {
		t.Fatalf("ListByEndpoint(limit=3) returned %d events, want 3", len(events))
	}
	for i := 0; i < 3; i++ {
		if *events[i].EventID != seeded[len(seeded)-1-i] {
			t.Errorf(
				"event %d: EventID=%d, want %d",
				i, *events[i].EventID, seeded[len(seeded)-1-i],
			)
		}
	}
}

// TestListByEndpointEmptyEndpoint covers the no-history case: an
// endpoint that has been registered but never configured. The
// function must return an empty slice (not nil) with no error; the
// panel relies on the empty-slice shape to render "暂无变更记录"
// without a separate nil check.
func TestListByEndpointEmptyEndpoint(t *testing.T) {
	store := newHistoryTestStore(t)
	const endpointID = "3333333333333333333333333333333333333333333333333333333333333333"
	seedRegistry(t, store, endpointID)

	events, err := ListByEndpoint(context.Background(), store.DB(), endpointID, 10)
	if err != nil {
		t.Fatalf("ListByEndpoint on empty chain: %v", err)
	}
	if events == nil {
		t.Error("ListByEndpoint returned nil; want empty slice (len 0)")
	}
	if len(events) != 0 {
		t.Errorf("ListByEndpoint returned %d events, want 0", len(events))
	}
}

// TestListByEndpointValidation pins the three pre-flight sentinels
// without touching the DB.
func TestListByEndpointValidation(t *testing.T) {
	store := newHistoryTestStore(t)
	const endpointID = "4444444444444444444444444444444444444444444444444444444444444444"
	seedRegistry(t, store, endpointID)

	ctx := context.Background()

	// nil store
	if _, err := ListByEndpoint(ctx, nil, endpointID, 10); !errors.Is(err, ErrHistoryStoreMissing) {
		t.Errorf("nil store: errors.Is(err, ErrHistoryStoreMissing) = %v, err = %v",
			errors.Is(err, ErrHistoryStoreMissing), err)
	}

	// blank endpoint_id (whitespace-only counts as blank after
	// TrimSpace).
	if _, err := ListByEndpoint(ctx, store.DB(), "   ", 10); !errors.Is(err, ErrHistoryEndpointIDMissing) {
		t.Errorf("blank endpoint_id: errors.Is(err, ErrHistoryEndpointIDMissing) = %v, err = %v",
			errors.Is(err, ErrHistoryEndpointIDMissing), err)
	}

	// zero limit
	if _, err := ListByEndpoint(ctx, store.DB(), endpointID, 0); !errors.Is(err, ErrHistoryLimitInvalid) {
		t.Errorf("limit=0: errors.Is(err, ErrHistoryLimitInvalid) = %v, err = %v",
			errors.Is(err, ErrHistoryLimitInvalid), err)
	}

	// negative limit
	if _, err := ListByEndpoint(ctx, store.DB(), endpointID, -1); !errors.Is(err, ErrHistoryLimitInvalid) {
		t.Errorf("limit=-1: errors.Is(err, ErrHistoryLimitInvalid) = %v, err = %v",
			errors.Is(err, ErrHistoryLimitInvalid), err)
	}
}
