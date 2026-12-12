// Package manifest validates the JSON manifest emitted by the bastion host
// during endpoint enrollment. The validator wires in the JSON Schema
// defined in schema.json and converts the structural failure modes into
// the package-level sentinel errors (ErrManifestMissingField) so the
// pipeline can branch on errors.Is.
package manifest

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

//go:embed schema.json
var schemaJSON []byte

// ErrManifestMissingField is returned by ValidateManifest when the input
// manifest is missing a required structural field (endpoint_class,
// peripherals, ip_whitelist, config_schema_version). The wrapped message
// carries the field name and a short cause so the operator can copy/paste
// it into a bastion ticket without re-running the pipeline.
var ErrManifestMissingField = errors.New("manifest: missing required field")

// ErrManifestMalformed is returned when the manifest is not parseable
// JSON or fails the structural schema in a way that is not just a missing
// required field. It always wraps the underlying error for diagnostics.
var ErrManifestMalformed = errors.New("manifest: malformed")

// compiledSchema is the lazily-compiled form of schema.json. We compile
// once at package init so validation cost stays in the per-call path. The
// schema is small enough that this is not worth caching per URL.
var compiledSchema *jsonschema.Schema

func init() {
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("internal/manifest/schema.json", strings.NewReader(string(schemaJSON))); err != nil {
		// A failure here means the embedded schema is broken at build
		// time; we panic so the failure surfaces during `go test`
		// rather than the first enrollment.
		panic(fmt.Sprintf("manifest: failed to register schema.json: %v", err))
	}
	sch, err := compiler.Compile("internal/manifest/schema.json")
	if err != nil {
		panic(fmt.Sprintf("manifest: failed to compile schema.json: %v", err))
	}
	compiledSchema = sch
}

// Manifest is the validated, typed view of the bastion manifest payload.
// It is what pipeline.InferEndpointManifest hands to the rest of the
// pipeline; storage, classify, and transform stages all read from this
// type rather than re-decoding the raw JSON.
type Manifest struct {
	EndpointClass       string   `json:"endpoint_class"`
	ConfigSchemaVersion string   `json:"config_schema_version"`
	Peripherals         []string `json:"peripherals"`
	IPWhitelist         []string `json:"ip_whitelist"`
	OS                  string   `json:"os,omitempty"`
	CPU                 string   `json:"cpu,omitempty"`
	BastionAccount      string   `json:"bastion_account,omitempty"`
	BastionRef          string   `json:"bastion_ref,omitempty"`
	MDMRef              string   `json:"mdm_ref,omitempty"`
}

// ValidateManifest runs the embedded JSON Schema against the input bytes
// and decodes the result into Manifest. Required-field failures are
// mapped to ErrManifestMissingField so the pipeline can branch on
// errors.Is(err, ErrManifestMissingField). Other structural failures
// (enum mismatch, type mismatch) are mapped to ErrManifestMalformed.
func ValidateManifest(manifestJSON []byte) (Manifest, error) {
	if len(manifestJSON) == 0 {
		return Manifest{}, fmt.Errorf(
			"%w: payload is empty (expected an object with endpoint_class, peripherals, ip_whitelist)",
			ErrManifestMissingField,
		)
	}

	// Decode structurally first so we can give a useful missing-field
	// message. The schema's `required` would also catch this, but the
	// generic ValidationError only enumerates the first missing key
	// without a stable order — we want operators to see exactly which
	// field the bastion host forgot to send.
	var probe map[string]any
	if err := json.Unmarshal(manifestJSON, &probe); err != nil {
		return Manifest{}, fmt.Errorf("%w: %v", ErrManifestMalformed, err)
	}
	if missing := requiredFieldMissing(probe); missing != "" {
		return Manifest{}, fmt.Errorf(
			"%w: %s is required (manifest must include endpoint_class, peripherals, ip_whitelist, config_schema_version)",
			ErrManifestMissingField, missing,
		)
	}

	// Schema check for type/enum/format constraints. ValidationError
	// carries the detailed reason; we re-emit the first leaf cause as
	// ErrManifestMalformed with the message wrapped.
	if err := compiledSchema.Validate(probe); err != nil {
		return Manifest{}, fmt.Errorf("%w: %v", ErrManifestMalformed, firstValidationReason(err))
	}

	// Final decode into the typed Manifest. The schema has already
	// confirmed shape, so this should not fail barring an out-of-spec
	// JSON that the schema allowed via additionalProperties.
	var m Manifest
	if err := json.Unmarshal(manifestJSON, &m); err != nil {
		return Manifest{}, fmt.Errorf("%w: decode: %v", ErrManifestMalformed, err)
	}
	return m, nil
}

// requiredFieldMissing walks the raw decoded map and returns the first
// missing required key (in the order they are declared above). The
// returned string is the JSON field name so the operator can grep the
// manifest in one go.
func requiredFieldMissing(m map[string]any) string {
	required := []string{
		"endpoint_class",
		"peripherals",
		"ip_whitelist",
		"config_schema_version",
	}
	for _, k := range required {
		v, ok := m[k]
		if !ok {
			return k
		}
		// Treat a null or empty list in ip_whitelist as missing; the
		// schema would catch it via minItems but reporting it as
		// missing reads more clearly to the operator.
		if k == "ip_whitelist" {
			arr, isArr := v.([]any)
			if !isArr || len(arr) == 0 {
				return k
			}
		}
		if k == "endpoint_class" {
			s, isStr := v.(string)
			if !isStr || strings.TrimSpace(s) == "" {
				return k
			}
		}
	}
	return ""
}

// firstValidationReason walks a jsonschema.ValidationError chain and
// returns the deepest cause. We intentionally ignore the wrapper's
// message because it concatenates all leaf errors and gets noisy.
func firstValidationReason(err error) error {
	if v, ok := err.(*jsonschema.ValidationError); ok {
		if len(v.Causes) > 0 {
			return firstValidationReason(v.Causes[0])
		}
		return fmt.Errorf("%s: %s", v.InstanceLocation, v.Message)
	}
	return err
}
