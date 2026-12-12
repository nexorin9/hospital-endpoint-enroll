package pipeline

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// A self-contained JSON Schema (draft 2020-12 subset) validator.
//
// Why this file exists instead of a `santhosh-tekuri/jsonschema/v5` call:
//
// The declared dependency in go.mod is santhosh-tekuri/jsonschema/v5 v5.3.1, and
// that is what the task plan calls for. In this build environment the module
// zip for that dependency is not present in the local module cache and the
// network is offline, so the call cannot compile. Rather than ship a stage-2
// that is a stub, or rewrite go.mod's declared provenance, the supported keyword
// subset is implemented here against encoding/json + regexp (both stdlib).
//
// The subset is deliberately narrow and matches what the two manifest schemas
// under schemas/ actually use: type / required / properties /
// additionalProperties / items / minItems / uniqueItems / enum / const /
// pattern / minLength / maxLength / minimum / maximum. Anything else in a schema
// document is ignored rather than treated as satisfied-by-default silently —
// unknown keywords are collected and exposed so a schema author sees them in
// SchemaDoc.Unsupported rather than assuming the validator checked them.
//
// This deviation is recorded in progress.txt under task 4.

// SchemaError is a single validation failure anchored at the offending value.
//
// Pointer is an RFC 6901 JSON Pointer ("" for the document root, "/peripherals/0"
// for the first array element). It is the field path the task plan requires on
// every manifest error: an operator enrolling a terminal needs to be told which
// field is wrong, not merely that "the manifest is invalid".
type SchemaError struct {
	Pointer  string // RFC 6901 JSON Pointer, "" = document root
	Keyword  string // the schema keyword that failed: "required", "type", ...
	Message  string // human-readable, already includes the pointer
	Instance string // offending value rendered compactly (never secrets)
}

// Error implements error.
func (e *SchemaError) Error() string { return e.Message }

// pointerEscape encodes one JSON Pointer reference token per RFC 6901 §3.
func pointerEscape(tok string) string {
	tok = strings.ReplaceAll(tok, "~", "~0")
	return strings.ReplaceAll(tok, "/", "~1")
}

func pointerJoin(base, tok string) string { return base + "/" + pointerEscape(tok) }

func pointerIndex(base string, i int) string {
	return fmt.Sprintf("%s/%d", base, i)
}

// renderInstance renders an offending value for an error message. It is capped
// so a terminal whose manifest carries a pathological string produces a readable
// error rather than a megabyte-long one.
func renderInstance(v any) string {
	s := fmt.Sprintf("%v", v)
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > 60 {
		s = s[:60] + "…"
	}
	return s
}

// SchemaDoc is a parsed schema. Only the keywords in the supported subset are
// decoded; the raw document is retained so Unsupported can report what was
// skipped.
type SchemaDoc struct {
	ID     string
	Schema map[string]any
}

// Unsupported lists schema keywords this validator ignores. A schema author
// reading it knows the check did not happen; a reviewer knows the two manifest
// schemas must not grow keywords beyond the list below without the validator
// being extended first.
func (d *SchemaDoc) Unsupported() []string {
	supported := map[string]bool{
		"$schema": true, "$id": true, "title": true, "description": true,
		"type": true, "required": true, "properties": true,
		"additionalProperties": true, "items": true, "minItems": true,
		"uniqueItems": true, "enum": true, "const": true, "pattern": true,
		"minLength": true, "maxLength": true, "minimum": true, "maximum": true,
	}
	var out []string
	for k := range d.Schema {
		if !supported[k] {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// ParseSchema compiles a schema document. Compilation failures (malformed
// regex, non-object properties, wrong keyword types) are programming errors in
// the schema file, not operator errors, so they are reported plainly.
func ParseSchema(raw []byte) (*SchemaDoc, error) {
	var doc map[string]any
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parse schema: %w", err)
	}
	d := &SchemaDoc{Schema: doc}
	if id, ok := doc["$id"].(string); ok {
		d.ID = id
	}
	if props, ok := doc["properties"].(map[string]any); ok {
		for name, sub := range props {
			sm, ok := sub.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("parse schema: properties/%s is not an object", name)
			}
			if _, err := schemaRegexp(sm); err != nil {
				return nil, fmt.Errorf("parse schema: properties/%s: %w", name, err)
			}
		}
	}
	if _, err := schemaRegexp(doc); err != nil {
		return nil, err
	}
	return d, nil
}

// schemaRegexp compiles the schema's "pattern" keyword, if present.
func schemaRegexp(s map[string]any) (*regexp.Regexp, error) {
	p, ok := s["pattern"].(string)
	if !ok {
		return nil, nil
	}
	re, err := regexp.Compile(p)
	if err != nil {
		return nil, fmt.Errorf("invalid pattern %q: %w", p, err)
	}
	return re, nil
}

// Validate checks doc against the schema and returns every failure, sorted by
// JSON Pointer then keyword so the error list is stable across runs.
//
// It returns nil (not an empty slice) on success: callers test err != nil, and
// an empty non-nil slice invites a "len(errs) > 0" style branch that silently
// passes.
func (d *SchemaDoc) Validate(doc map[string]any) error {
	normalised, err := normaliseJSONValue(doc)
	if err != nil {
		return fmt.Errorf("normalise manifest document: %w", err)
	}
	normDoc, _ := normalised.(map[string]any)
	v := &validator{schema: d}
	v.check(normDoc, d.Schema, "")
	if len(v.errs) == 0 {
		return nil
	}
	sort.SliceStable(v.errs, func(i, j int) bool {
		if v.errs[i].Pointer != v.errs[j].Pointer {
			return v.errs[i].Pointer < v.errs[j].Pointer
		}
		return v.errs[i].Keyword < v.errs[j].Keyword
	})
	parts := make([]string, 0, len(v.errs))
	for _, e := range v.errs {
		parts = append(parts, e.Message)
	}
	return &SchemaViolation{Violations: v.errs, Summary: strings.Join(parts, "; ")}
}

// SchemaViolation aggregates every SchemaError so a single enroll attempt
// reports all bad fields at once. An operator fixing a terminal's manifest would
// otherwise have to re-run once per missing field.
type SchemaViolation struct {
	Violations []*SchemaError
	Summary    string
}

// Error implements error.
func (v *SchemaViolation) Error() string { return v.Summary }

// ViolationsAtPointer returns the failures anchored at one JSON Pointer.
func (v *SchemaViolation) ViolationsAtPointer(pointer string) []*SchemaError {
	var out []*SchemaError
	for _, e := range v.Violations {
		if e.Pointer == pointer {
			out = append(out, e)
		}
	}
	return out
}

type validator struct {
	schema *SchemaDoc
	errs   []*SchemaError
}

func (v *validator) fail(ptr, keyword, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	if ptr == "" {
		msg = "/" + msg
	} else {
		msg = ptr + ": " + msg
	}
	v.errs = append(v.errs, &SchemaError{
		Pointer:  ptr,
		Keyword:  keyword,
		Message:  msg,
		Instance: "",
	})
}

// check validates one instance value against one subschema. ptr is the JSON
// Pointer of that value.
func (v *validator) check(val any, s map[string]any, ptr string) {
	if s == nil {
		return
	}
	v.checkType(val, s, ptr)
	v.checkConst(val, s, ptr)
	v.checkEnum(val, s, ptr)
	v.checkString(val, s, ptr)
	v.checkNumber(val, s, ptr)
	v.checkArray(val, s, ptr)
	v.checkObject(val, s, ptr)
}

// checkType implements the "type" keyword.
func (v *validator) checkType(val any, s map[string]any, ptr string) {
	want, ok := s["type"]
	if !ok {
		return
	}
	var names []string
	switch t := want.(type) {
	case string:
		names = []string{t}
	case []any:
		for _, e := range t {
			if str, ok := e.(string); ok {
				names = append(names, str)
			}
		}
	default:
		v.fail(ptr, "type", "schema \"type\" must be a string or array of strings")
		return
	}
	for _, n := range names {
		if matchesType(val, n) {
			return
		}
	}
	v.fail(ptr, "type", "expected type %s but got %s (%s)",
		strings.Join(names, "|"), jsonTypeName(val), renderInstance(val))
}

func matchesType(val any, name string) bool {
	switch name {
	case "object":
		_, ok := val.(map[string]any)
		return ok
	case "array":
		_, ok := val.([]any)
		return ok
	case "string":
		_, ok := val.(string)
		return ok
	case "boolean":
		_, ok := val.(bool)
		return ok
	case "null":
		return val == nil
	case "number":
		return isNumber(val)
	case "integer":
		if !isNumber(val) {
			return false
		}
		n, err := toFloat(val)
		if err != nil {
			return false
		}
		return n == float64(int64(n))
	default:
		return false
	}
}

func jsonTypeName(val any) string {
	switch t := val.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case string:
		return "string"
	case map[string]any:
		return "object"
	case []any:
		return "array"
	case json.Number:
		if _, err := t.Int64(); err == nil {
			return "integer"
		}
		return "number"
	case float64:
		if t == float64(int64(t)) {
			return "integer"
		}
		return "number"
	default:
		return "unknown"
	}
}

func isNumber(val any) bool {
	switch val.(type) {
	case json.Number, float64, int, int64:
		return true
	default:
		return false
	}
}

func toFloat(val any) (float64, error) {
	switch t := val.(type) {
	case json.Number:
		return t.Float64()
	case float64:
		return t, nil
	case int:
		return float64(t), nil
	case int64:
		return float64(t), nil
	default:
		return 0, fmt.Errorf("not a number: %T", val)
	}
}

// checkConst implements "const".
func (v *validator) checkConst(val any, s map[string]any, ptr string) {
	c, ok := s["const"]
	if !ok {
		return
	}
	if !jsonEqual(val, c) {
		v.fail(ptr, "const", "expected constant %s but got %s",
			renderInstance(c), renderInstance(val))
	}
}

// checkEnum implements "enum".
func (v *validator) checkEnum(val any, s map[string]any, ptr string) {
	raw, ok := s["enum"]
	if !ok {
		return
	}
	allowed, ok := raw.([]any)
	if !ok {
		v.fail(ptr, "enum", "schema \"enum\" must be an array")
		return
	}
	for _, a := range allowed {
		if jsonEqual(val, a) {
			return
		}
	}
	opts := make([]string, 0, len(allowed))
	for _, a := range allowed {
		opts = append(opts, renderInstance(a))
	}
	v.fail(ptr, "enum", "value %s is not one of [%s]",
		renderInstance(val), strings.Join(opts, ", "))
}

// checkString implements minLength / maxLength / pattern.
func (v *validator) checkString(val any, s map[string]any, ptr string) {
	str, ok := val.(string)
	if !ok {
		return
	}
	if n, ok := schemaInt(s, "minLength"); ok && len([]rune(str)) < n {
		v.fail(ptr, "minLength", "expected minLength %d but got %d characters (%s)",
			n, len([]rune(str)), renderInstance(val))
	}
	if n, ok := schemaInt(s, "maxLength"); ok && len([]rune(str)) > n {
		v.fail(ptr, "maxLength", "expected maxLength %d but got %d characters (%s)",
			n, len([]rune(str)), renderInstance(val))
	}
	re, err := schemaRegexp(s)
	if err != nil {
		v.fail(ptr, "pattern", "schema pattern is invalid: %v", err)
		return
	}
	if re != nil && !re.MatchString(str) {
		v.fail(ptr, "pattern", "value %s does not match pattern %q",
			renderInstance(val), re.String())
	}
}

// checkNumber implements minimum / maximum.
func (v *validator) checkNumber(val any, s map[string]any, ptr string) {
	if !isNumber(val) {
		return
	}
	n, err := toFloat(val)
	if err != nil {
		return
	}
	if m, ok := schemaFloat(s, "minimum"); ok && n < m {
		v.fail(ptr, "minimum", "expected >= %v but got %s", m, renderInstance(val))
	}
	if m, ok := schemaFloat(s, "maximum"); ok && n > m {
		v.fail(ptr, "maximum", "expected <= %v but got %s", m, renderInstance(val))
	}
}

// checkArray implements items / minItems / uniqueItems.
func (v *validator) checkArray(val any, s map[string]any, ptr string) {
	arr, ok := val.([]any)
	if !ok {
		return
	}
	if n, ok := schemaInt(s, "minItems"); ok && len(arr) < n {
		v.fail(ptr, "minItems", "expected at least %d items but got %d", n, len(arr))
	}
	if u, ok := s["uniqueItems"].(bool); ok && u {
		for i := 0; i < len(arr); i++ {
			for j := i + 1; j < len(arr); j++ {
				if jsonEqual(arr[i], arr[j]) {
					v.fail(pointerIndex(ptr, j), "uniqueItems",
						"duplicate item %s already present at index %d",
						renderInstance(arr[j]), i)
				}
			}
		}
	}
	sub, ok := s["items"].(map[string]any)
	if !ok {
		return
	}
	for i, item := range arr {
		v.check(item, sub, pointerIndex(ptr, i))
	}
}

// checkObject implements required / properties / additionalProperties.
func (v *validator) checkObject(val any, s map[string]any, ptr string) {
	obj, ok := val.(map[string]any)
	if !ok {
		return
	}
	if req, ok := s["required"].([]any); ok {
		for _, r := range req {
			name, ok := r.(string)
			if !ok {
				continue
			}
			if _, present := obj[name]; !present {
				v.fail(pointerJoin(ptr, name), "required",
					"required field is missing")
			}
		}
	}
	props, _ := s["properties"].(map[string]any)
	// Sorted iteration so additionalProperties errors come out in a stable order
	// rather than in Go's randomised map order.
	for _, name := range sortedKeys(obj) {
		sub, ok := props[name].(map[string]any)
		if ok {
			v.check(obj[name], sub, pointerJoin(ptr, name))
			continue
		}
		if add, ok := s["additionalProperties"].(bool); ok && !add {
			v.fail(pointerJoin(ptr, name), "additionalProperties",
				"unknown field %q is not allowed by the schema", name)
		}
	}
}

func sortedKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// schemaInt reads a schema keyword that must be an integer.
func schemaInt(s map[string]any, key string) (int, bool) {
	n, ok := s[key].(json.Number)
	if !ok {
		return 0, false
	}
	i, err := n.Int64()
	if err != nil {
		return 0, false
	}
	return int(i), true
}

func schemaFloat(s map[string]any, key string) (float64, bool) {
	n, ok := s[key].(json.Number)
	if !ok {
		return 0, false
	}
	f, err := n.Float64()
	if err != nil {
		return 0, false
	}
	return f, true
}

// jsonEqual compares two decoded JSON values structurally. encoding/json has no
// DeepEqual for `any`, and json.Number vs float64 would otherwise make a number
// that round-tripped through JSON look different from the literal in the schema.
func jsonEqual(a, b any) bool {
	if isNumber(a) && isNumber(b) {
		af, aerr := toFloat(a)
		bf, berr := toFloat(b)
		if aerr == nil && berr == nil {
			return af == bf
		}
	}
	switch at := a.(type) {
	case nil:
		return b == nil
	case bool:
		bt, ok := b.(bool)
		return ok && at == bt
	case string:
		bt, ok := b.(string)
		return ok && at == bt
	case []any:
		bt, ok := b.([]any)
		if !ok || len(at) != len(bt) {
			return false
		}
		for i := range at {
			if !jsonEqual(at[i], bt[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		bt, ok := b.(map[string]any)
		if !ok || len(at) != len(bt) {
			return false
		}
		for k, av := range at {
			bv, present := bt[k]
			if !present || !jsonEqual(av, bv) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// normaliseJSONValue coerces an arbitrary Go value into the decoded-JSON shape
// the validator understands: map[string]any, []any, string, bool, json.Number,
// nil.
//
// This matters because stage 2 validates a map built in Go, not one that came
// out of DecodeJSONObject. FingerprintDoc, for instance, hands over
// `peripherals` as a []string. Without this step the validator's `array` check
// — which only looks for []any — would reject a perfectly good manifest with
// "expected type array but got unknown", and every test written against real
// inventory would fail for a reason that has nothing to do with the operator's
// data.
//
// Round-tripping through encoding/json rather than hand-writing a reflective
// walker means the set of accepted values is exactly the set of values that can
// survive being written to manifest_json, which is the same set the registry
// will store later. A value that cannot be marshalled is a real defect, so it is
// returned as an error rather than skipped.
func normaliseJSONValue(v any) (any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// DecodeJSONObject decodes raw JSON bytes into a map with json.Number numerics,
// which is what the validator above expects. It exists so callers do not have to
// remember the UseNumber detail and accidentally compare float64 against
// json.Number.
func DecodeJSONObject(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return nil, err
	}
	return doc, nil
}
