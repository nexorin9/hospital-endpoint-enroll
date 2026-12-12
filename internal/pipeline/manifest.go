package pipeline

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"sync"
)

// Stage 2 — manifest 解析与 JSON Schema 校验.
//
// The rules this stage enforces, and why each one is a hard stop rather than a
// warning:
//
//   - A field the schema declares required but the fingerprint lacks is fatal.
//     The downstream stages (classification, transform, bastion delivery) all
//     read these fields by name; an absent os or peripherals would otherwise
//     surface as a silently mis-classified terminal sitting in the registry,
//     which is the failure mode a 飞检 reviewer catches first.
//   - A field whose type does not match the schema is fatal for the same
//     reason, plus one: a string where a CIDR list belongs would reach the
//     egress allowlist and be dropped by the bastion with no trace.
//   - A field the schema does not declare is fatal under
//     additionalProperties:false. Extra keys mean the document was produced
//     against a different schema version, and letting them through would make
//     manifest_json a superset that no schema version actually describes.
//
// The error always carries the RFC 6901 JSON Pointer of the offending field.
// spec §3.4 requires that; an operator enrolling a terminal at a ward station
// needs to be told *which* field to fix.

//go:embed schemas/*.json
var manifestSchemaFS embed.FS

// Manifest error codes. They are stable strings rather than sentinel errors so
// the panel, the CLI and the audit log can switch on a code without parsing an
// English message.
const (
	ErrCodeManifestEmpty     = "E_MANIFEST_EMPTY"
	ErrCodeManifestType      = "E_MANIFEST_TYPE"
	ErrCodeRequiresVInvalid  = "E_REQUIRES_V_INVALID"
	ErrCodeSchemaUnsupported = "E_SCHEMA_VERSION_UNSUPPORTED"
	ErrCodeSchemaConflict    = "E_SCHEMA_VERSION_CONFLICT"
	ErrCodeSchemaValidation  = "E_SCHEMA_VALIDATION"
)

// ManifestError is stage 2's error type. It carries a machine-readable Code, the
// JSON Pointer of the offending field when one is known, and the underlying
// cause.
type ManifestError struct {
	Code    string
	Pointer string // RFC 6901 pointer of the offending field, "" when not field-specific
	Detail  string
	Err     error
}

// Error implements error. The rendered message always leads with the code so a
// log line is triageable without a lookup table.
func (e *ManifestError) Error() string {
	var b strings.Builder
	b.WriteString("pipeline: manifest: ")
	b.WriteString(e.Code)
	if e.Pointer != "" {
		b.WriteString(" at ")
		b.WriteString(e.Pointer)
	}
	if e.Detail != "" {
		b.WriteString(": ")
		b.WriteString(e.Detail)
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	return b.String()
}

// Unwrap exposes the cause so errors.As can reach a *SchemaViolation.
func (e *ManifestError) Unwrap() error { return e.Err }

// ManifestErrorCode extracts the code from any error produced by stage 2,
// returning "" when the error did not come from this stage. Tests assert on it
// rather than on message text.
func ManifestErrorCode(err error) string {
	var me *ManifestError
	if errors.As(err, &me) {
		return me.Code
	}
	return ""
}

// schemaRegistry holds the parsed manifest schemas, keyed by the
// config_schema_version each one is written for.
type schemaRegistry struct {
	once    sync.Once
	byVer   map[string]*SchemaDoc
	ordered []string
	err     error
}

var manifestSchemas schemaRegistry

// load parses every schemas/manifest-*.json file. A schema that fails to parse
// is a build-time defect in this repository, so it is surfaced on every call
// rather than swallowed — a manifest silently skipping validation is worse than
// an enrollment that refuses to start.
func (r *schemaRegistry) load() {
	r.once.Do(func() {
		r.byVer = map[string]*SchemaDoc{}
		entries, err := fs.ReadDir(manifestSchemaFS, "schemas")
		if err != nil {
			r.err = fmt.Errorf("read embedded manifest schemas: %w", err)
			return
		}
		for _, e := range entries {
			name := e.Name()
			if !strings.HasPrefix(name, "manifest-") || !strings.HasSuffix(name, ".json") {
				continue
			}
			raw, err := manifestSchemaFS.ReadFile("schemas/" + name)
			if err != nil {
				r.err = fmt.Errorf("read embedded manifest schema %s: %w", name, err)
				return
			}
			doc, err := ParseSchema(raw)
			if err != nil {
				r.err = fmt.Errorf("parse embedded manifest schema %s: %w", name, err)
				return
			}
			props, _ := doc.Schema["properties"].(map[string]any)
			ver := ""
			if cv, ok := props["config_schema_version"].(map[string]any); ok {
				ver, _ = cv["const"].(string)
			}
			if ver == "" {
				r.err = fmt.Errorf("manifest schema %s has no properties/config_schema_version/const", name)
				return
			}
			r.byVer[ver] = doc
			r.ordered = append(r.ordered, ver)
		}
		sort.Strings(r.ordered)
		if len(r.ordered) == 0 {
			r.err = errors.New("no manifest schemas embedded")
		}
	})
}

// SupportedSchemaVersions returns the config_schema_version values this build can
// validate, ascending. Exported so the CLI can print them in its error message
// and so a test can assert an unsupported-version error names a real version.
func SupportedSchemaVersions() []string {
	manifestSchemas.load()
	out := make([]string, len(manifestSchemas.ordered))
	copy(out, manifestSchemas.ordered)
	return out
}

func schemaForVersion(v string) (*SchemaDoc, error) {
	manifestSchemas.load()
	if manifestSchemas.err != nil {
		return nil, manifestSchemas.err
	}
	doc, ok := manifestSchemas.byVer[v]
	if !ok {
		return nil, &ManifestError{
			Code:    ErrCodeSchemaUnsupported,
			Pointer: "/config_schema_version",
			Detail: fmt.Sprintf("no manifest schema for config_schema_version %q (this build validates %s)",
				v, strings.Join(manifestSchemas.ordered, ", ")),
		}
	}
	return doc, nil
}

// InferEndpointManifest is stage 2 (spec §3.4:
// InferEndpointManifest(manifest_json, requires_v) → validated manifest).
//
// raw is the fingerprint document produced by stage 1 (FingerprintDoc) possibly
// carrying an earlier manifest's policy fragments; requiresV is the resolved
// config schema version (ResolveRequiresV has already validated its shape).
//
// The returned EndpointManifest.Fields is a copy — the caller's map is never
// mutated, because Enroll hands the same raw document to stage 3 and stage 4 and
// a stage-2 side effect there would be invisible at the call site.
func InferEndpointManifest(ctx context.Context, raw map[string]any, requiresV string) (*EndpointManifest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, &ManifestError{
			Code:   ErrCodeManifestEmpty,
			Detail: "fingerprint document is nil; stage 1 produced nothing to parse",
		}
	}

	// The shape check lives here as well as in ResolveRequiresV: InferEndpointManifest
	// is exported, and an internal caller (a later replay tool, the panel's
	// re-validate action) may reach it without going through Enroll.
	if err := ValidateRequiresV(requiresV); err != nil {
		return nil, &ManifestError{
			Code:    ErrCodeRequiresVInvalid,
			Pointer: "/config_schema_version",
			Detail:  "requires_v is not a 3-component numeric version",
			Err:     err,
		}
	}

	schema, err := schemaForVersion(requiresV)
	if err != nil {
		return nil, err
	}

	fields := make(map[string]any, len(raw)+1)
	for k, v := range raw {
		fields[k] = v
	}

	// A pre-existing config_schema_version that disagrees with the resolved one
	// means the document body and the requested version came from different
	// places. Overwriting would hide that; stage 2 stops instead.
	if existing, ok := fields["config_schema_version"].(string); ok && existing != "" && existing != requiresV {
		return nil, &ManifestError{
			Code:    ErrCodeSchemaConflict,
			Pointer: "/config_schema_version",
			Detail: fmt.Sprintf("manifest declares config_schema_version %q but this enrollment resolved requires_v=%q",
				existing, requiresV),
		}
	}
	fields["config_schema_version"] = requiresV

	if err := schema.Validate(fields); err != nil {
		return nil, wrapSchemaViolation(err)
	}

	return &EndpointManifest{
		Fields:    fields,
		RequiresV: requiresV,
		SchemaID:  fmt.Sprintf("manifest/%s", requiresV),
	}, nil
}

// wrapSchemaViolation converts a *SchemaViolation into a ManifestError whose
// Pointer is the first failing field, so the panel's error banner can link
// straight to it. The full list stays reachable via errors.As.
func wrapSchemaViolation(err error) error {
	var sv *SchemaViolation
	if !errors.As(err, &sv) {
		return &ManifestError{Code: ErrCodeSchemaValidation, Detail: "manifest failed schema validation", Err: err}
	}
	pointer := ""
	if len(sv.Violations) > 0 {
		pointer = sv.Violations[0].Pointer
	}
	fields := make([]string, 0, len(sv.Violations))
	for _, e := range sv.Violations {
		fields = append(fields, e.Pointer)
	}
	return &ManifestError{
		Code:    ErrCodeSchemaValidation,
		Pointer: pointer,
		Detail: fmt.Sprintf("%d field(s) failed the %s schema: %s",
			len(sv.Violations), "manifest/"+schemaVersionOfPointer(pointer), strings.Join(fields, ", ")),
		Err: err,
	}
}

// schemaVersionOfPointer is only used to phrase the aggregate message; the
// version itself is already on the ManifestError's Code line in practice.
func schemaVersionOfPointer(pointer string) string {
	if pointer == "" {
		return "required"
	}
	return "field"
}

// SchemaViolations is a convenience accessor used by tests and by the panel's
// "why did this fail" detail drawer: it returns every JSON Pointer that failed,
// in the validator's stable sorted order.
func SchemaViolations(err error) []string {
	var sv *SchemaViolation
	if !errors.As(err, &sv) {
		return nil
	}
	out := make([]string, 0, len(sv.Violations))
	for _, e := range sv.Violations {
		out = append(out, e.Pointer)
	}
	return out
}

// ManifestFieldStrings returns a string field from a parsed manifest.
//
// It is written as a two-value return rather than a bare lookup because the
// transform in stage 4 treats "field absent" and "field present but not a
// string" as the same condition — both mean the manifest carries no usable
// policy fragment, and both fall back to the hospital default.
func ManifestFieldStrings(fields map[string]any, name string) ([]string, bool) {
	raw, ok := fields[name]
	if !ok || raw == nil {
		return nil, false
	}
	switch t := raw.(type) {
	case []string:
		return t, true
	case []any:
		out := make([]string, 0, len(t))
		for _, e := range t {
			str, ok := e.(string)
			if !ok {
				return nil, false
			}
			out = append(out, str)
		}
		return out, true
	default:
		return nil, false
	}
}

// ManifestFieldBool returns a bool field from a parsed manifest.
func ManifestFieldBool(fields map[string]any, name string) (bool, bool) {
	raw, ok := fields[name]
	if !ok || raw == nil {
		return false, false
	}
	b, ok := raw.(bool)
	return b, ok
}
