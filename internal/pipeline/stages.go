package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrStageNotImplemented is the single sentinel every unimplemented pipeline
// stage returns. Enroll matches on it with errors.Is to distinguish "this stage
// is not built yet" (defer and continue) from "this stage failed" (abort before
// writing anything).
var ErrStageNotImplemented = errors.New("pipeline: stage not implemented yet")

// stage 2/3/4 identifiers, used in StageError, in the status stream and in the
// manifest's deferred_stages list so an operator reading the registry row can
// tell exactly which parts of the pipeline still need a run.
const (
	StageNumberFingerprint = 1
	StageNumberManifest    = 2
	StageNumberClassify    = 3
	StageNumberTransform   = 4
	StageNumberWrite       = 5
)

// StageError carries the stage number and stage name alongside the sentinel, so
// the message alone is enough to triage a failure from the panel without
// cross-referencing the source:
//
//	pipeline: stage 3 (classify) not implemented yet
//
// errors.Is(err, ErrStageNotImplemented) is true for every value of this type.
type StageError struct {
	Stage int
	Name  string
}

// Error implements error.
func (e StageError) Error() string {
	return fmt.Sprintf("pipeline: stage %d (%s) not implemented yet", e.Stage, e.Name)
}

// Is makes every StageError match ErrStageNotImplemented.
func (e StageError) Is(target error) bool { return target == ErrStageNotImplemented }

func stageNotImplemented(n int, name string) error { return StageError{Stage: n, Name: name} }

// EndpointManifest is stage 2's output: the parsed manifest plus the
// config-schema version it was rendered against. Spec §3.2 ties requires_v to
// the manifest that produced it — a manifest rendered against schema 1.4.0
// must not be pushed to an endpoint the registry believes is on 1.2.0, which is
// exactly what storage.AppendConfigEvent re-checks at write time.
type EndpointManifest struct {
	// Fields is the manifest document as parsed, ready to be rendered to YAML
	// for the bastion and to be embedded in the registry's manifest_json.
	Fields map[string]any
	// RequiresV is the config schema version the manifest was rendered against.
	RequiresV string
	// SchemaID identifies which manifest template matched, e.g.
	// "self_service/1.4.0". Filled in by stage 2 once templates land.
	SchemaID string
}

// Classification is stage 3's output: which endpoint_class the manifest belongs
// to and which adaptation strategy applies. Spec §3.1's CHECK constraint on
// endpoint_class is the authority for the allowed values.
type Classification struct {
	EndpointClass string // self_service / checkup / print / iot
	Strategy      string // adaptation strategy key, chosen from endpoint_class
	Reason        string // human-readable justification, rendered by the panel
	Confidence    int    // 0–100, from the classifier
}

// Transform is stage 4's output: the object that rewrites the manifest into the
// shape a given terminal's bastion account expects. Implemented per
// endpoint_class (self_service / checkup / print / iot), because the four
// classes differ in how they consume configuration — a self-service terminal
// pulls its profile, a print terminal needs the spool adapter stanza, an iot
// device needs the constrained field subset.
type Transform interface {
	// Name identifies the strategy in the status stream and in the registry.
	Name() string
	// Target is the symbolic destination this strategy writes to (bastion /
	// mdm / direct / manual queue). It is part of the interface because the
	// caller has to be able to tell the operator where the configuration is
	// going before it has been applied anywhere.
	Target() string
	// Apply rewrites fields into the adapted document for the target terminal.
	Apply(ctx context.Context, fields map[string]any) (map[string]any, error)
}

// Stages 2, 3 and 4 are implemented in their own files — InferEndpointManifest
// in manifest.go, Classify in classify.go, NewEndpointTransform in transform.go.
// This file keeps the stage contract they share: the numbers, the sentinel,
// and the two types (EndpointManifest / Classification) plus the Transform
// interface every stage hands to the next.
//
// ErrStageNotImplemented itself stays even though no stage returns it any more.
// deferStage in enroll.go matches on it with errors.Is to decide "defer this
// stage and keep enrolling" versus "abort before writing anything", and a later
// stage that cannot be reached in this build yet (the bastion write in stage 5)
// still reports itself through the same sentinel. Removing the sentinel would
// make that branch dead code.

// ValidEndpointClasses is the authoritative set, mirrored from the CHECK
// constraint on endpoint_registry.endpoint_class in internal/storage/schema.sql.
// Validating here rather than letting SQLite reject the row means the operator
// gets "unknown class" back before anything is written.
var ValidEndpointClasses = []string{"self_service", "checkup", "print", "iot"}

// ValidateEndpointClass rejects anything outside ValidEndpointClasses.
func ValidateEndpointClass(class string) error {
	c := strings.TrimSpace(class)
	for _, ok := range ValidEndpointClasses {
		if c == ok {
			return nil
		}
	}
	return fmt.Errorf("pipeline: unknown endpoint_class %q (want one of %s)",
		class, strings.Join(ValidEndpointClasses, ", "))
}
