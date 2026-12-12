package pipeline

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// Stage 2's test groups, one function per group so a failure names the rule it
// broke rather than a line number:
//
//	1. 缺字段      — a required field absent ⇒ ErrCodeSchemaValidation + its pointer
//	2. 类型不符    — a field of the wrong JSON type ⇒ the same, at the offending pointer
//	3. 未知字段    — additionalProperties:false ⇒ unknown keys are rejected, not ignored
//	4. requires_v 不合法 — three distinct shapes, three distinct error codes
//	5. 放行用例    — a valid document parses and carries requires_v through unchanged
//
// Every failure case asserts the *error code*, not just that an error happened.
// "it errored" is not a contract an operator can act on; "it told me /cpu is the
// wrong type" is.

// baseManifest is a minimal document that satisfies manifest-1.0.0's required
// list. Each failing case deletes or corrupts exactly one key from a copy, so a
// test cannot accidentally depend on a key another test removed.
func baseManifest() map[string]any {
	return map[string]any{
		"os":           "SAMPLE-Linux-6.1",
		"cpu":          "SAMPLE-ARM64-8core",
		"peripherals":  []string{"scanner:SAMPLE-barcode-2d", "card-reader:SAMPLE-IC-1"},
		"collected_at": "2026-01-05T08:30:00Z",
	}
}

func manifestErr(t *testing.T, err error) *ManifestError {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error, got nil")
	}
	var me *ManifestError
	if !errors.As(err, &me) {
		t.Fatalf("error is %T, want *ManifestError (errors.As failed): %v", err, err)
	}
	return me
}

// --- group 1: 缺字段 --------------------------------------------------------

func TestInferEndpointManifestRejectsMissingRequiredField(t *testing.T) {
	ctx := context.Background()
	for _, field := range []string{"os", "cpu", "peripherals", "collected_at"} {
		t.Run("missing "+field, func(t *testing.T) {
			raw := baseManifest()
			delete(raw, field)

			_, err := InferEndpointManifest(ctx, raw, "1.0.0")
			me := manifestErr(t, err)
			if got := ManifestErrorCode(err); got != ErrCodeSchemaValidation {
				t.Errorf("error code = %q, want %q", got, ErrCodeSchemaValidation)
			}
			want := "/" + field
			if me.Pointer != want {
				t.Errorf("pointer = %q, want %q (the operator must be told which field)", me.Pointer, want)
			}
		})
	}
}

// Several fields missing at once must all be reported in one pass: an operator
// fixing a manifest should not have to re-run once per absent key.
func TestInferEndpointManifestReportsEveryViolationAtOnce(t *testing.T) {
	raw := map[string]any{"peripherals": []string{"scanner:SAMPLE-barcode-2d"}}

	_, err := InferEndpointManifest(context.Background(), raw, "1.0.0")
	me := manifestErr(t, err)
	if got := ManifestErrorCode(err); got != ErrCodeSchemaValidation {
		t.Errorf("error code = %q, want %q", got, ErrCodeSchemaValidation)
	}
	seen := map[string]bool{}
	for _, ptr := range SchemaViolations(err) {
		seen[ptr] = true
	}
	for _, field := range []string{"/os", "/cpu", "/collected_at"} {
		if !seen[field] {
			t.Errorf("violation list %v is missing %s; want all three reported in one pass", SchemaViolations(err), field)
		}
	}
	if me.Pointer == "" {
		t.Error("ManifestError.Pointer is empty; the first failing field must be reachable from the top-level error")
	}
}

// --- group 2: 类型不符 ------------------------------------------------------

func TestInferEndpointManifestRejectsWrongTypes(t *testing.T) {
	cases := []struct {
		name  string
		field string
		value any
	}{
		{"os is a number", "os", 42},
		{"cpu is an array", "cpu", []string{"SAMPLE-ARM64-8core"}},
		{"peripherals is a string", "peripherals", "scanner:SAMPLE-barcode-2d"},
		{"peripherals holds non-strings", "peripherals", []any{7}},
		{"collected_at is an object", "collected_at", map[string]any{"at": "2026-01-05T08:30:00Z"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := baseManifest()
			raw[tc.field] = tc.value

			_, err := InferEndpointManifest(context.Background(), raw, "1.0.0")
			me := manifestErr(t, err)
			if got := ManifestErrorCode(err); got != ErrCodeSchemaValidation {
				t.Errorf("error code = %q, want %q", got, ErrCodeSchemaValidation)
			}
			if !strings.HasPrefix(me.Pointer, "/"+tc.field) {
				t.Errorf("pointer = %q, want it under /%s", me.Pointer, tc.field)
			}
		})
	}
}

// A peripheral entry is "<category>:<model>" — the pattern is what keeps
// "card-reader" from being conflated with "card-reader-2" downstream, so a
// malformed entry has to fail here rather than reach the classifier as an
// unrecognised category.
func TestInferEndpointManifestRejectsMalformedPeripheralEntry(t *testing.T) {
	for _, entry := range []string{"no-colon-here", "Printer:upper-case-category", "printer:"} {
		t.Run(entry, func(t *testing.T) {
			raw := baseManifest()
			raw["peripherals"] = []string{entry}

			_, err := InferEndpointManifest(context.Background(), raw, "1.0.0")
			me := manifestErr(t, err)
			if got := ManifestErrorCode(err); got != ErrCodeSchemaValidation {
				t.Errorf("error code = %q, want %q", got, ErrCodeSchemaValidation)
			}
			if !strings.HasPrefix(me.Pointer, "/peripherals/") {
				t.Errorf("pointer = %q, want it to address the offending array element", me.Pointer)
			}
		})
	}
}

// peripherals is minItems:1. A terminal with nothing attached cannot produce a
// manifest that says "no peripherals" — that state is representable as
// peripherals:[] only if the hospital's own schema allows it, and this one does
// not, so the operator is told here instead of getting a row that classifies as
// unknown for a reason the schema already rejected.
func TestInferEndpointManifestRejectsEmptyPeripherals(t *testing.T) {
	raw := baseManifest()
	raw["peripherals"] = []string{}

	_, err := InferEndpointManifest(context.Background(), raw, "1.0.0")
	me := manifestErr(t, err)
	if got := ManifestErrorCode(err); got != ErrCodeSchemaValidation {
		t.Errorf("error code = %q, want %q", got, ErrCodeSchemaValidation)
	}
	if me.Pointer != "/peripherals" {
		t.Errorf("pointer = %q, want /peripherals", me.Pointer)
	}
}

// --- group 3: 未知字段 ------------------------------------------------------

// additionalProperties:false is what stops a stale field from a previous
// schema version surviving a re-enrollment and being read back as if it were
// current. Silently dropping unknown keys would make that impossible to notice.
func TestInferEndpointManifestRejectsUnknownField(t *testing.T) {
	raw := baseManifest()
	raw["camera_policy_from_last_year"] = "on"

	_, err := InferEndpointManifest(context.Background(), raw, "1.0.0")
	me := manifestErr(t, err)
	if got := ManifestErrorCode(err); got != ErrCodeSchemaValidation {
		t.Errorf("error code = %q, want %q", got, ErrCodeSchemaValidation)
	}
	if me.Pointer != "/camera_policy_from_last_year" {
		t.Errorf("pointer = %q, want the offending key itself", me.Pointer)
	}
	if !strings.Contains(me.Detail, "camera_policy_from_last_year") {
		t.Errorf("detail = %q, want it to name the rejected field", me.Detail)
	}
}

// --- group 4: requires_v 不合法 ---------------------------------------------

func TestInferEndpointManifestRejectsInvalidRequiresV(t *testing.T) {
	// Shape is wrong ⇒ ErrCodeRequiresVInvalid. Shape is right but this build
	// ships no such schema ⇒ ErrCodeSchemaUnsupported. They are different
	// operator actions (fix the input vs upgrade the build) and must not share
	// a code.
	for _, v := range []string{"", "1", "1.0", "1.0.0.0", "a.b.c", "1.0.x", "-1.0.0", "1.0.-2"} {
		t.Run("malformed "+v, func(t *testing.T) {
			_, err := InferEndpointManifest(context.Background(), baseManifest(), v)
			me := manifestErr(t, err)
			if got := ManifestErrorCode(err); got != ErrCodeRequiresVInvalid {
				t.Errorf("requires_v=%q error code = %q, want %q", v, got, ErrCodeRequiresVInvalid)
			}
			if me.Pointer != "/config_schema_version" {
				t.Errorf("pointer = %q, want /config_schema_version", me.Pointer)
			}
		})
	}

	t.Run("well-formed but not shipped", func(t *testing.T) {
		_, err := InferEndpointManifest(context.Background(), baseManifest(), "9.9.9")
		me := manifestErr(t, err)
		if got := ManifestErrorCode(err); got != ErrCodeSchemaUnsupported {
			t.Errorf("error code = %q, want %q", got, ErrCodeSchemaUnsupported)
		}
		if !strings.Contains(me.Detail, "1.0.0") {
			t.Errorf("detail = %q, want it to list the versions this build does ship", me.Detail)
		}
	})
}

// A document body and a resolved version that came from different places is a
// provenance problem, not a schema problem. Overwriting the declared version
// would hide it, so stage 2 stops.
func TestInferEndpointManifestRejectsVersionConflict(t *testing.T) {
	raw := baseManifest()
	raw["config_schema_version"] = "1.4.0"

	_, err := InferEndpointManifest(context.Background(), raw, "1.0.0")
	me := manifestErr(t, err)
	if got := ManifestErrorCode(err); got != ErrCodeSchemaConflict {
		t.Errorf("error code = %q, want %q", got, ErrCodeSchemaConflict)
	}
	if me.Pointer != "/config_schema_version" {
		t.Errorf("pointer = %q, want /config_schema_version", me.Pointer)
	}
}

// A declared version that agrees with the resolved one is not a conflict — it is
// the normal re-enrollment case, and it must pass.
func TestInferEndpointManifestAcceptsAgreeingDeclaredVersion(t *testing.T) {
	raw := baseManifest()
	raw["config_schema_version"] = "1.0.0"

	m, err := InferEndpointManifest(context.Background(), raw, "1.0.0")
	if err != nil {
		t.Fatalf("InferEndpointManifest: %v", err)
	}
	if got := m.RequiresV; got != "1.0.0" {
		t.Errorf("RequiresV = %q, want 1.0.0", got)
	}
}

// --- group 5: nil / ctx / 放行 ---------------------------------------------

func TestInferEndpointManifestRejectsNilDocument(t *testing.T) {
	_, err := InferEndpointManifest(context.Background(), nil, "1.0.0")
	if got := ManifestErrorCode(err); got != ErrCodeManifestEmpty {
		t.Errorf("error code = %q, want %q", got, ErrCodeManifestEmpty)
	}
}

func TestInferEndpointManifestHonoursCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := InferEndpointManifest(ctx, baseManifest(), "1.0.0")
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

// The caller's map must come back untouched: Enroll hands the same raw document
// to stage 3 and stage 4, so a stage-2 side effect would be invisible at the
// call site.
func TestInferEndpointManifestDoesNotMutateTheCallersMap(t *testing.T) {
	raw := baseManifest()
	if _, err := InferEndpointManifest(context.Background(), raw, "1.0.0"); err != nil {
		t.Fatalf("InferEndpointManifest: %v", err)
	}
	if _, leaked := raw["config_schema_version"]; leaked {
		t.Error("stage 2 wrote config_schema_version into the caller's map; stages 3 and 4 read that same map")
	}
	if len(raw) != 4 {
		t.Errorf("caller's map now has %d keys, want the original 4", len(raw))
	}
}

func TestInferEndpointManifestAcceptsAValidDocument(t *testing.T) {
	m, err := InferEndpointManifest(context.Background(), baseManifest(), "1.0.0")
	if err != nil {
		t.Fatalf("InferEndpointManifest: %v", err)
	}
	if m.RequiresV != "1.0.0" {
		t.Errorf("RequiresV = %q, want 1.0.0", m.RequiresV)
	}
	if got := m.Fields["config_schema_version"]; got != "1.0.0" {
		t.Errorf("Fields[config_schema_version] = %v, want 1.0.0", got)
	}
	// SchemaID is what the panel shows as "按哪个版本的 schema 校验的".
	if m.SchemaID != "manifest/1.0.0" {
		t.Errorf("SchemaID = %q, want manifest/1.0.0", m.SchemaID)
	}
	peripherals, ok := ManifestFieldStrings(m.Fields, "peripherals")
	if !ok || len(peripherals) != 2 {
		t.Errorf("ManifestFieldStrings(peripherals) = %v, %v; want 2 entries, true", peripherals, ok)
	}
}

// Every version this build claims to support must actually load, or stage 2's
// unsupported-version error would be the only thing an operator ever sees.
func TestSupportedSchemaVersionsAllParse(t *testing.T) {
	versions := SupportedSchemaVersions()
	if len(versions) == 0 {
		t.Fatal("SupportedSchemaVersions() is empty; //go:embed matched no schema files")
	}
	raw := baseManifest()
	for _, v := range versions {
		t.Run(v, func(t *testing.T) {
			if _, err := InferEndpointManifest(context.Background(), raw, v); err != nil {
				t.Fatalf("schema %s is advertised as supported but rejected a valid document: %v", v, err)
			}
		})
	}
}
