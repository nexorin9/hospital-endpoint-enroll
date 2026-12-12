// Package configevent models the append-only chain of configuration
// changes that each endpoint has gone through. It is the audit spine of
// the registry: every state-affecting change — first enrollment, an
// operator edit, a heartbeat-timeout forced rollback, an admin disable
// — is materialised as one row in the endpoint_config_event table.
//
// The shape of the row is dictated by spec §3.2 (9 fields, AUTOINCREMENT
// PK, prev_yaml nullable). This file owns the *type* and the factory
// helpers; persistence is in appender.go (T18) and listing is in
// history.go (T19). The storage layer is responsible for the
// trigger_endpoint_config_event_no_update SQLite trigger that makes
// rows immutable once written; this package never reaches around it.
//
// Concurrency: a *EndpointConfigEvent is a value object handed from a
// factory to the appender. It is not safe to mutate one after the
// appender accepts it; the appender reads it under the SQLite writer
// goroutine and then drops the reference. Cross-goroutine hand-off
// must go through the appender's channel / callback.
package configevent

import (
	"fmt"
	"strings"
	"time"
)

// DefaultInitialStateAfter is the state_after we stamp on the very
// first event we write for a freshly enrolled endpoint. Spec §1 says
// enrollment always begins at pending; this constant keeps the
// factory call sites from having to hard-code the literal.
const DefaultInitialStateAfter = "pending"

// Sentinel returned by NewConfigEventFromEdit / NewConfigEventInitial
// when the caller hands in values that would corrupt the audit chain
// (empty operator, empty next_yaml / manifest, empty requires_v, or
// state_after not in the documented closed set). Surfaced via
// errors.Is so the appender can branch on it.
var ErrEventInvalid = fmt.Errorf("configevent: invalid event payload")

// allowedStateAfter is the closed set the spec defines for the
// state_after column. Duplicated here (rather than importing
// internal/state) so this package stays a leaf and can be loaded by
// the SQL driver or by mock tests without a state-machine bootstrap.
var allowedStateAfter = map[string]struct{}{
	"pending":      {},
	"connected":    {},
	"checking":     {},
	"disconnected": {},
	"disabled":     {},
}

// EndpointConfigEvent is the audit row. Field order, JSON tag style,
// and column name match spec §3.2 verbatim so an operator reading the
// schema file and the struct in parallel does not have to translate
// between naming conventions.
//
//   - EventID is the AUTOINCREMENT PK assigned by SQLite on Append.
//     It is left as a pointer so the zero value (nil) signals "not yet
//     written"; after Append returns, callers may rely on it being
//     non-nil.
//   - PrevYAML is the only nullable field on the row. The first
//     event for an endpoint (the "initial" event) sets it to nil;
//     every subsequent edit sets it to the previous next_yaml byte
//     for byte. We do not collapse equal consecutive values into a
//     single row — the chain is meant to be replayed.
//   - RequiresV is the ConfigSchemaVersion stamped at write time.
//     The storage layer (T18) refuses to Append an event whose
//     requires_v does not match the registry row's current
//     config_schema_version; the field is here so the chain survives
//     future schema upgrades (a doctor command can rebuild a
//     compatible chain).
//   - AckAt is when the operator explicitly confirmed the change on
//     the panel. AppliedAt is when the bastion / MDM was actually
//     patched. The two are usually equal but AckAt may come first
//     (operator ack'd the change, then the patcher ran a few seconds
//     later). Either may be the zero time if the event was written
//     without human ack (e.g. an automatic rollback).
//   - StateAfter is the post-write endpoint state. The factory
//     validates it against the closed enum; the appender trusts it.
type EndpointConfigEvent struct {
	EventID    *int64     `json:"event_id,omitempty"`
	EndpointID string     `json:"endpoint_id"`
	PrevYAML   *string    `json:"prev_yaml,omitempty"`
	NextYAML   string     `json:"next_yaml"`
	Operator   string     `json:"operator"`
	RequiresV  string     `json:"requires_v"`
	AckAt      *time.Time `json:"ack_at,omitempty"`
	AppliedAt  *time.Time `json:"applied_at,omitempty"`
	StateAfter string     `json:"state_after"`

	// keepAckAtNil is an internal hand-off between a system-event
	// call site (e.g. RollbackTo) and the appender. When set, Append
	// will not auto-stamp AckAt with "now", leaving ack_at SQL NULL
	// for events that have no human acknowledgement. It is
	// unexported so it is never serialised or persisted.
	keepAckAtNil bool

	// keepAppliedAtNil is the same hand-off for the two-step config
	// approval: step 1 (UpdateConfig) writes a pending event whose
	// applied_at must stay SQL NULL until step 2 (ConfirmConfig).
	// Only AppendPending sets it; callers in other packages cannot.
	keepAppliedAtNil bool
}

// TableName is the SQL table this struct maps to. Returning a constant
// keeps the appender / history / rollback code free of magic strings
// and lets a future rename of the table be a one-line change.
func (EndpointConfigEvent) TableName() string {
	return "endpoint_config_event"
}

// NewConfigEventFromEdit builds the audit row for an *edit*: prev and
// next both populated, operator and requires_v as supplied. The
// factory does not touch the DB; the appender (T18) does that and
// returns the assigned event_id.
//
// Validation: next, operator, requires_v must all be non-empty
// (whitespace-only is rejected). stateAfter must be in the closed
// enum. The function never panics and never returns nil unless the
// caller is misusing the API in a way the compiler should already
// have caught (a malformed stateAfter), in which case the returned
// error wraps ErrEventInvalid.
func NewConfigEventFromEdit(prev, next, operator, requiresV, stateAfter string) (*EndpointConfigEvent, error) {
	prevTrimmed := strings.TrimSpace(prev)
	nextTrimmed := strings.TrimSpace(next)
	opTrimmed := strings.TrimSpace(operator)
	reqTrimmed := strings.TrimSpace(requiresV)
	if nextTrimmed == "" {
		return nil, fmt.Errorf("%w: next_yaml is required (an edit event must record what we changed to)", ErrEventInvalid)
	}
	if opTrimmed == "" {
		return nil, fmt.Errorf("%w: operator is required (audit chain forbids anonymous edits)", ErrEventInvalid)
	}
	if reqTrimmed == "" {
		return nil, fmt.Errorf("%w: requires_v is required (config schema version must be stamped on every event)", ErrEventInvalid)
	}
	if _, ok := allowedStateAfter[stateAfter]; !ok {
		return nil, fmt.Errorf("%w: state_after=%q is not in the closed enum (pending/connected/checking/disconnected/disabled)", ErrEventInvalid, stateAfter)
	}
	// YAML is stored byte-for-byte so the audit chain stays
	// replayable: a trailing newline is part of the manifest, not
	// incidental whitespace we are free to drop. TrimSpace above is
	// only the emptiness check. A whitespace-only prev, however, is
	// normalised to "" so the nullable column keeps its meaning.
	prevCopy := prev
	if prevTrimmed == "" {
		prevCopy = ""
	}
	return &EndpointConfigEvent{
		EventID:    nil, // assigned by the appender
		EndpointID: "",  // set by the appender from the registry row
		PrevYAML:   &prevCopy,
		NextYAML:   next,
		Operator:   opTrimmed,
		RequiresV:  reqTrimmed,
		AckAt:      nil, // caller fills in once the operator confirms on the panel
		AppliedAt:  nil, // caller fills in once the bastion / MDM patcher returns
		StateAfter: stateAfter,
	}, nil
}

// NewConfigEventInitial builds the first audit row for a freshly
// enrolled endpoint: prev_yaml is nil (there is no prior state to
// diff against), next_yaml carries the bootstrap manifest, and
// stateAfter defaults to DefaultInitialStateAfter ("pending") if
// the caller passes the empty string. Spec §1 mandates pending as
// the entry state, but we accept an override so a future "import
// from legacy CSV" path can stamp the historical state_after
// without bypassing validation.
func NewConfigEventInitial(manifest, operator, requiresV, stateAfter string) (*EndpointConfigEvent, error) {
	manifestTrimmed := strings.TrimSpace(manifest)
	opTrimmed := strings.TrimSpace(operator)
	reqTrimmed := strings.TrimSpace(requiresV)
	if manifestTrimmed == "" {
		return nil, fmt.Errorf("%w: manifest is required (initial event must record the bootstrap manifest)", ErrEventInvalid)
	}
	if opTrimmed == "" {
		return nil, fmt.Errorf("%w: operator is required (initial event must record who enrolled this endpoint)", ErrEventInvalid)
	}
	if reqTrimmed == "" {
		return nil, fmt.Errorf("%w: requires_v is required (config schema version must be stamped on every event)", ErrEventInvalid)
	}
	state := stateAfter
	if state == "" {
		state = DefaultInitialStateAfter
	}
	if _, ok := allowedStateAfter[state]; !ok {
		return nil, fmt.Errorf("%w: state_after=%q is not in the closed enum (pending/connected/checking/disconnected/disabled)", ErrEventInvalid, state)
	}
	return &EndpointConfigEvent{
		EventID:    nil,
		EndpointID: "",
		PrevYAML:   nil, // first event has no predecessor
		NextYAML:   manifest,
		Operator:   opTrimmed,
		RequiresV:  reqTrimmed,
		AckAt:      nil,
		AppliedAt:  nil,
		StateAfter: state,
	}, nil
}
