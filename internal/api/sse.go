// Package api: sse.go is the server-sent-event hub the panel uses to
// watch daemon-side state changes (heartbeat loss, config push
// progress, etc.) without polling. The shape is intentionally small:
//
//	type Hub       — fan-out to N subscribers under an RWMutex
//	type Event     — what we ship: a textual "type" and a JSON body
//	Subscribe(ctx) — registers a buffered chan; auto-unsubscribes on ctx.Done
//	Unsubscribe    — explicit removal (idempotent, never double-closes)
//	Publish        — non-blocking fan-out; slow subscribers drop, never block
//	sseHandler     — wires Hub into chi as a GET /api/v1/events handler
//
// Threading: a single Hub is safe to share across goroutines. RLock
// covers Publish (read-side), Lock covers Subscribe/Unsubscribe
// (write-side). The send to a subscriber is non-blocking, so a slow
// client cannot stall the whole hub — it just loses events, which the
// spec accepts (the panel reconnects and the next event catches it up).
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
)

// Event is a single SSE event. Type is the "event: <type>" line; Data
// is marshalled to JSON and emitted as the "data: <json>" line. We
// keep the body in any so the publisher can pass a struct or a map
// without an extra marshal call here.
type Event struct {
	Type string
	Data any
}

// Hub is a many-receivers, single-producer-friendly broadcast bus.
// "Many-receivers" because the panel may be open in several tabs;
// "single-producer-friendly" because the daemon's event loop is the
// main producer but the audit/gateway/heartbeat goroutines also
// publish, and they all need to do it without serialising on a single
// mutex.
type Hub struct {
	mu          sync.RWMutex
	subscribers map[chan Event]struct{}
}

// NewHub returns a Hub with the subscribers map pre-allocated. The
// initial capacity of 8 covers a few open panels and tests; it grows
// as needed.
func NewHub() *Hub {
	return &Hub{
		subscribers: make(map[chan Event]struct{}, 8),
	}
}

// subscriberBuffer is the per-subscriber channel capacity. It must be
// large enough to absorb a single publish burst without dropping
// events for a healthy subscriber that is about to drain them — the
// burst test publishes 50 frames synchronously before reading — while
// still being bounded so a genuinely stuck panel cannot grow it
// without limit. 64 covers the burst with headroom.
const subscriberBuffer = 64

// Subscribe registers a new buffered subscriber and returns its chan.
//
// The returned chan is closed when the caller's ctx is cancelled, or
// when Unsubscribe is called explicitly. Reads on a closed chan yield
// the zero value, so the SSE handler can use the (value, ok) form to
// detect teardown.
//
// ctx auto-cleanup is the safety net for HTTP clients: when the
// browser closes the tab, r.Context() is cancelled by net/http and
// the hub's goroutine below drops the subscription. Without this, a
// disconnected panel would leak one chan per refresh.
func (h *Hub) Subscribe(ctx context.Context) chan Event {
	ch := make(chan Event, subscriberBuffer)
	h.mu.Lock()
	h.subscribers[ch] = struct{}{}
	h.mu.Unlock()

	go func() {
		<-ctx.Done()
		h.Unsubscribe(ch)
	}()
	return ch
}

// Unsubscribe removes ch from the hub and closes it. Idempotent: a
// second call on the same chan is a no-op, so the auto-cleanup
// goroutine and an explicit caller can race without panicking on
// close-of-closed-channel.
func (h *Hub) Unsubscribe(ch chan Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.subscribers[ch]; ok {
		delete(h.subscribers, ch)
		close(ch)
	}
}

// Publish broadcasts evt to every current subscriber. The send is
// non-blocking: if a subscriber's buffer is full, the event is
// dropped for that subscriber. This is intentional — the alternative
// (block until everyone catches up) lets one stuck panel stall a
// heartbeat alert that other panels need to see.
//
// We snapshot the subscriber set under the read lock and then send
// outside the lock; the snapshot keeps lock-hold time to O(N) and
// prevents a slow subscriber from holding the RLock and stalling
// Subscribe/Unsubscribe.
func (h *Hub) Publish(evt Event) {
	h.mu.RLock()
	chs := make([]chan Event, 0, len(h.subscribers))
	for ch := range h.subscribers {
		chs = append(chs, ch)
	}
	h.mu.RUnlock()

	for _, ch := range chs {
		select {
		case ch <- evt:
		default:
			// Slow subscriber — drop this event for them. The next
			// publish will try again; if the panel is dead, its
			// context-cancel goroutine will unsubscribe and the
			// snapshot just won't include it next time.
		}
	}
}

// SubscriberCount returns the current number of subscribers. Useful
// for tests and for the "open panels" line in the daemon's status
// output. Cheap: RLock + len(map).
func (h *Hub) SubscriberCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.subscribers)
}

// Emit adapts the Hub to the heartbeat.EventEmitter interface so the
// per-endpoint heartbeat handler can pass *Hub straight into
// heartbeat.HandleHeartbeat. We translate the (event, payload) pair
// into an Event and Publish. Publish itself never errors — the spec
// says the SSE layer must be non-blocking and drop on slow consumers
// — so we return nil unconditionally. A future caller that wants
// back-pressure on a stuck panel can wrap this with a synchronous
// alternative without changing the listener's contract.
func (h *Hub) Emit(event string, payload any) error {
	h.Publish(Event{Type: event, Data: payload})
	return nil
}

// sseHandler returns an http.HandlerFunc that streams events from
// hub to the client as text/event-stream. The contract:
//
//	Content-Type: text/event-stream
//	Cache-Control: no-store
//	Connection: keep-alive
//	X-Accel-Buffering: no   (disable proxy buffering if any)
//
// The first frame is a "ping" so the client sees something within
// milliseconds and can detect a dead connection early. Subsequent
// frames are the per-event "event: <type>\ndata: <json>\n\n" shape
// the WHATWG SSE spec defines.
//
// On client disconnect (r.Context().Done()), the handler returns and
// the Subscribe goroutine we spawned above cleans up.
func sseHandler(hub *Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")

		flusher, ok := w.(http.Flusher)
		if !ok {
			// Should never happen with net/http; the daemon's runtime
			// always satisfies http.Flusher. If it doesn't, fail loud
			// so a misconfigured reverse proxy is obvious.
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}

		ch := hub.Subscribe(r.Context())

		// Initial ping so a browser EventSource opens cleanly.
		_, _ = fmt.Fprint(w, "event: ping\ndata: {\"ok\":true}\n\n")
		flusher.Flush()

		for {
			select {
			case <-r.Context().Done():
				return
			case evt, ok := <-ch:
				if !ok {
					// Hub closed us — Unsubscribe raced with us.
					return
				}
				payload, err := json.Marshal(evt.Data)
				if err != nil {
					// Unparseable data is a publisher bug; skip the
					// frame rather than kill the stream. The slog
					// recoverer will catch any panic from the
					// publisher, so this only fires for genuinely
					// unmarshallable values (channels, funcs).
					continue
				}
				_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evt.Type, payload)
				flusher.Flush()
			}
		}
	}
}
