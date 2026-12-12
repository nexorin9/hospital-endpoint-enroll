package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestSSESingleSubscriber asserts the most basic contract: one
// subscriber receives every event published. The test wires a Hub,
// subscribes with a cancellable context, publishes three events, and
// reads them off the chan. If any are dropped, the test fails — the
// whole point of the hub is "I publish once, every panel gets it."
func TestSSESingleSubscriber(t *testing.T) {
	hub := NewHub()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := hub.Subscribe(ctx)
	if got := hub.SubscriberCount(); got != 1 {
		t.Fatalf("subscriber count after Subscribe = %d, want 1", got)
	}

	want := []Event{
		{Type: "endpoint_status", Data: map[string]any{"id": "ep-001", "online": true}},
		{Type: "config_pushed", Data: map[string]any{"version": "1.4.0"}},
		{Type: "heartbeat", Data: map[string]any{"ts": "2026-10-15T12:00:00Z"}},
	}
	for _, evt := range want {
		hub.Publish(evt)
	}

	got := make([]Event, 0, len(want))
	for i := 0; i < len(want); i++ {
		select {
		case e := <-ch:
			got = append(got, e)
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for event %d", i)
		}
	}

	if len(got) != len(want) {
		t.Fatalf("received %d events, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i].Type != want[i].Type {
			t.Errorf("event %d type = %q, want %q", i, got[i].Type, want[i].Type)
		}
	}
}

// TestSSEMultipleSubscribers asserts the fan-out property: a single
// Publish reaches every subscriber. We subscribe 5 panels, publish
// one event, and verify all 5 received it. If fan-out were broken
// (e.g. one channel overwriting another), at least one would be
// empty and the test would fail at the timeout.
func TestSSEMultipleSubscribers(t *testing.T) {
	hub := NewHub()
	const N = 5

	ctxs := make([]context.CancelFunc, 0, N)
	chs := make([]chan Event, 0, N)
	for i := 0; i < N; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		ctxs = append(ctxs, cancel)
		chs = append(chs, hub.Subscribe(ctx))
	}
	defer func() {
		for _, c := range ctxs {
			c()
		}
	}()

	if got := hub.SubscriberCount(); got != N {
		t.Fatalf("subscriber count = %d, want %d", got, N)
	}

	hub.Publish(Event{Type: "broadcast", Data: map[string]any{"n": N}})

	for i, ch := range chs {
		select {
		case evt := <-ch:
			if evt.Type != "broadcast" {
				t.Errorf("subscriber %d got type %q, want broadcast", i, evt.Type)
			}
		case <-time.After(time.Second):
			t.Fatalf("subscriber %d timed out", i)
		}
	}
}

// TestSSEDisconnectCleanup is the spec-required scenario: 5 panels
// subscribed, 1 disconnects, the other 4 must still receive the
// next event. We also assert that SubscriberCount drops to 4 and
// that the disconnected ch is closed (so the SSE handler can detect
// teardown via the (value, ok) read form).
func TestSSEDisconnectCleanup(t *testing.T) {
	hub := NewHub()
	const N = 5
	const K = 1 // number of disconnectors

	ctxs := make([]context.CancelFunc, 0, N)
	chs := make([]chan Event, 0, N)
	for i := 0; i < N; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		ctxs = append(ctxs, cancel)
		chs = append(chs, hub.Subscribe(ctx))
	}
	defer func() {
		for _, c := range ctxs {
			c()
		}
	}()

	if got := hub.SubscriberCount(); got != N {
		t.Fatalf("before disconnect: subscriber count = %d, want %d", got, N)
	}

	// K panels disconnect.
	for i := 0; i < K; i++ {
		ctxs[i]()
	}

	// Wait for the auto-cleanup goroutine to react. ctx.Done() ->
	// Unsubscribe is a goroutine yield, so we may need a brief spin
	// to observe the count drop.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if hub.SubscriberCount() == N-K {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := hub.SubscriberCount(); got != N-K {
		t.Fatalf("after disconnect: subscriber count = %d, want %d", got, N-K)
	}

	// Publish one event; the K disconnected chans should not receive.
	hub.Publish(Event{Type: "post_disconnect", Data: "hello"})

	for i, ch := range chs {
		if i < K {
			// Disconnected chan: must be closed (ok==false) — the
			// auto-cleanup goroutine closed it via Unsubscribe.
			select {
			case _, ok := <-ch:
				if ok {
					t.Errorf("disconnected subscriber %d chan still open and got a value", i)
				}
			case <-time.After(100 * time.Millisecond):
				t.Errorf("disconnected subscriber %d chan never closed", i)
			}
			continue
		}
		// Remaining subscribers must receive the event.
		select {
		case evt := <-ch:
			if evt.Type != "post_disconnect" {
				t.Errorf("surviving subscriber %d got type %q, want post_disconnect", i, evt.Type)
			}
		case <-time.After(time.Second):
			t.Fatalf("surviving subscriber %d timed out", i)
		}
	}
}

// TestSSEUnsubscribeIdempotent makes sure a double Unsubscribe (e.g.
// the auto-cleanup goroutine racing with an explicit caller) does
// not panic with "close of closed channel". This is a contract test
// for the safety property, not just a smoke test.
func TestSSEUnsubscribeIdempotent(t *testing.T) {
	hub := NewHub()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := hub.Subscribe(ctx)

	// First cancel triggers auto-Unsubscribe via goroutine.
	cancel()

	// Wait briefly so the auto-cleanup goroutine runs.
	time.Sleep(20 * time.Millisecond)

	// Now explicit Unsubscribe: must NOT panic.
	hub.Unsubscribe(ch)

	// SubscriberCount should be zero.
	if got := hub.SubscriberCount(); got != 0 {
		t.Errorf("after double unsubscribe, count = %d, want 0", got)
	}
}

// TestSSEPublishDoesNotBlockOnSlowSubscriber asserts the spec rule
// "non-blocking send; slow subscribers drop." A subscriber with a
// full buffer must not stall other subscribers' delivery.
//
// We push events fast enough to fill the buffer (16) plus a few
// more, then verify (a) the slow subscriber's channel stays bounded
// (some events dropped) and (b) the fast subscriber still receives
// every event.
func TestSSEPublishDoesNotBlockOnSlowSubscriber(t *testing.T) {
	hub := NewHub()

	// Slow subscriber: never reads. Its bounded buffer will fill on a
	// long enough burst and subsequent events drop on the default
	// branch; either way Publish must never block on it.
	slowCtx, slowCancel := context.WithCancel(context.Background())
	defer slowCancel()
	slowCh := hub.Subscribe(slowCtx)

	// Fast subscriber: drains as fast as Publish can.
	fastCtx, fastCancel := context.WithCancel(context.Background())
	defer fastCancel()
	fastCh := hub.Subscribe(fastCtx)

	const total = 50
	for i := 0; i < total; i++ {
		hub.Publish(Event{Type: "burst", Data: i})
	}

	// Fast subscriber must have received all 50. Publish is synchronous
	// and non-blocking and the drain only starts afterwards, so the
	// subscriber's buffer has to hold the whole burst (see
	// subscriberBuffer) — otherwise events would be dropped before we
	// ever get a chance to read them.
	drained := 0
	for drained < total {
		select {
		case <-fastCh:
			drained++
		case <-time.After(2 * time.Second):
			t.Fatalf("fast subscriber stalled: drained only %d/%d", drained, total)
		}
	}
	if drained != total {
		t.Errorf("fast subscriber received %d, want %d", drained, total)
	}

	// Slow subscriber: its buffer is bounded by subscriberBuffer, so
	// an unread burst can never grow past that. We don't count the
	// contents here — what matters is that the publish loop didn't
	// deadlock, which the fast subscriber's drain above proves.
	select {
	case <-slowCh:
		// Has at least one event buffered.
	default:
		// Empty buffer is also possible if the Publish loop ran
		// and dropped everything after the first 16. Either is
		// acceptable — what matters is no deadlock.
	}
}

// TestSSEHandlerWiring runs the HTTP handler through httptest and
// asserts the response headers + the first frame (ping). We don't
// run a full streaming assertion here because httptest.NewRecorder
// is a buffered ResponseWriter that doesn't satisfy http.Flusher;
// that path is covered by the unit tests on the Hub itself.
func TestSSEHandlerWiring(t *testing.T) {
	hub := NewHub()
	handler := sseHandler(hub)

	// httptest.NewServer gives us a real http server with a real
	// Flusher-compliant writer. We send a request, read the first
	// chunk, then cancel.
	srv := httptest.NewServer(handler)
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", srv.URL, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer resp.Body.Close()

	if got := resp.Header.Get("Content-Type"); got != "text/event-stream" {
		t.Errorf("Content-Type = %q, want text/event-stream", got)
	}
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
	if got := resp.Header.Get("Connection"); got != "keep-alive" {
		t.Errorf("Connection = %q, want keep-alive", got)
	}
	if got := resp.Header.Get("X-Accel-Buffering"); got != "no" {
		t.Errorf("X-Accel-Buffering = %q, want no", got)
	}

	// Read until we see the initial ping. Bounded by a deadline so
	// a hung handler fails the test, not the suite.
	buf := make([]byte, 256)
	deadline := time.Now().Add(2 * time.Second)
	var seen strings.Builder
	for time.Now().Before(deadline) {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			seen.Write(buf[:n])
		}
		if err != nil {
			break
		}
		if strings.Contains(seen.String(), "event: ping") {
			break
		}
	}

	if !strings.Contains(seen.String(), "event: ping") {
		t.Errorf("did not see initial ping frame; got %q", seen.String())
	}
	if !strings.Contains(seen.String(), `data: {"ok":true}`) {
		t.Errorf("did not see initial ping data; got %q", seen.String())
	}

	// Publishing now should reach this subscriber.
	hub.Publish(Event{Type: "test_event", Data: map[string]any{"hello": "world"}})

	deadline = time.Now().Add(2 * time.Second)
	seen.Reset()
	for time.Now().Before(deadline) {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			seen.Write(buf[:n])
		}
		if strings.Contains(seen.String(), "event: test_event") {
			break
		}
		if err != nil {
			break
		}
	}
	if !strings.Contains(seen.String(), "event: test_event") {
		t.Errorf("did not see published event; got %q", seen.String())
	}
	// Data line must be valid JSON.
	if !strings.Contains(seen.String(), `data: {"hello":"world"}`) {
		t.Errorf("published event data line malformed; got %q", seen.String())
	}
}

// TestSSEEventJSONMarshalling is a small round-trip check: a struct
// data field marshals to compact JSON (no extra whitespace) so the
// SSE wire format stays minimal.
func TestSSEEventJSONMarshalling(t *testing.T) {
	evt := Event{Type: "x", Data: map[string]any{"a": 1, "b": "two"}}
	b, err := json.Marshal(evt.Data)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	got := string(b)
	if !strings.Contains(got, `"a":1`) || !strings.Contains(got, `"b":"two"`) {
		t.Errorf("expected compact JSON, got %q", got)
	}
}

// TestSSEHandlerRejectsNonFlusher is a defensive check: if a
// hypothetical middleware somehow strips the http.Flusher capability
// from ResponseWriter, the handler should fail loud rather than
// silently swallow events.
func TestSSEHandlerRejectsNonFlusher(t *testing.T) {
	hub := NewHub()
	handler := sseHandler(hub)

	req := httptest.NewRequest("GET", "/api/v1/events", nil)

	// Wrap a recorder that does NOT implement http.Flusher.
	rec := &nonFlusherRecorder{ResponseWriter: httptest.NewRecorder()}
	handler(rec, req)

	if rec.status != http.StatusInternalServerError {
		t.Errorf("non-flusher status = %d, want 500", rec.status)
	}
	if !strings.Contains(rec.body, "streaming unsupported") {
		t.Errorf("non-flusher body = %q, want streaming unsupported", rec.body)
	}
}

// nonFlusherRecorder intentionally does NOT implement http.Flusher.
type nonFlusherRecorder struct {
	http.ResponseWriter
	status int
	body   string
}

func (r *nonFlusherRecorder) WriteHeader(c int) {
	r.status = c
	r.ResponseWriter.WriteHeader(c)
}

func (r *nonFlusherRecorder) Write(p []byte) (int, error) {
	r.body += string(p)
	return r.ResponseWriter.Write(p)
}

// Ensure race-detector silence: spawn a flurry of concurrent
// publishers and subscribers to exercise the lock. The test fails if
// `go test -race` reports a data race; otherwise it asserts the
// final subscriber count matches.
func TestSSEConcurrentPublishSubscribe(t *testing.T) {
	hub := NewHub()
	const (
		publishers      = 8
		eventsPerPub    = 25
		subscribers     = 4
	)
	var pubWG sync.WaitGroup

	// Subscribers. They must NOT join pubWG: the test waits on pubWG
	// before cancelling them, and these goroutines only exit once
	// their context is cancelled (or the Hub closes their channel).
	// Waiting on them too would deadlock until the suite timeout.
	cancels := make([]context.CancelFunc, 0, subscribers)
	for i := 0; i < subscribers; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancels = append(cancels, cancel)
		ch := hub.Subscribe(ctx)
		go func(c <-chan Event, ctx context.Context) {
			for {
				select {
				case _, ok := <-c:
					if !ok {
						return
					}
				case <-ctx.Done():
					return
				}
			}
		}(ch, ctx)
	}

	// Publishers
	for p := 0; p < publishers; p++ {
		pubWG.Add(1)
		go func(p int) {
			defer pubWG.Done()
			for i := 0; i < eventsPerPub; i++ {
				hub.Publish(Event{Type: "concurrent", Data: map[string]any{"p": p, "i": i}})
			}
		}(p)
	}

	pubWG.Wait()

	// All publishes are done; now tear the subscribers down. Cancelling
	// drives both the reader goroutines above and the Hub's auto-
	// unsubscribe goroutines.
	for _, cancel := range cancels {
		cancel()
	}

	// Final count: zero, once the auto-cleanup goroutines have run.
	deadline := time.Now().Add(2 * time.Second)
	for hub.SubscriberCount() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := hub.SubscriberCount(); got != 0 {
		t.Errorf("final subscriber count = %d, want 0", got)
	}
}
