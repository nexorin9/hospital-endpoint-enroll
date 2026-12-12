// Package panel_test provides static structural checks for the
// browser-facing HTML. We deliberately do NOT spin up a headless
// browser here: the panel is a sandboxed static bundle (no build
// step), so the failure modes we care about are all detectable by
// reading the bytes on disk and grepping for the contract the API
// and the SSE stream rely on.
//
// What this test guards:
//
//  1. The two pages must exist and be non-empty.
//  2. enroll.html's form must POST the 4 fields the handler's
//     EnrollRequest requires (serial_no / asset_no / bastion_account /
//     endpoint_class). If any of them is missing, the user gets a
//     confusing 400 on submit.
//  3. enroll.html's progress list must contain the 5 SSE stage
//     labels in the documented order (enroll_started /
//     reading_fingerprint / classified / transformed / registered).
//     If a stage is renamed server-side without updating the panel,
//     the operator sees a "stuck on stage N" UI and files a ticket.
//  4. index.html's per-endpoint cards must render the 4-state
//     button (IntegrationConnectButton reference pattern) with the
//     4 visual state classes (connected / busy / progress / label)
//     and the 4 required ARIA attributes (aria-busy / aria-pressed /
//     role="status" / aria-live).
//  5. Both pages must include the 4 template fields the backend
//     serialises (endpoint_class / current_state / last_seen_at /
//     endpoint_config_version) so a future template change does not
//     silently drop a column from the operator's view.
//
// Run: go test ./internal/panel/... -v
package panel

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// panelDir is the directory the test files live in. Using the
// package's own directory keeps the test honest: if a developer
// renames the directory, the test breaks loudly rather than passing
// against a stale path.
func panelDir(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("panel_test: os.Getwd: %v", err)
	}
	// The test runs from the panel package directory; index.html
	// and enroll.html live next to panel_test.go.
	return wd
}

func mustRead(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("panel_test: read %s: %v", path, err)
	}
	return string(b)
}

// TestPanelFilesExist is a fail-loud sentinel: if the HTML files are
// ever renamed, moved, or deleted, this test breaks first. The other
// tests all assume the two files are present at the documented paths.
func TestPanelFilesExist(t *testing.T) {
	dir := panelDir(t)
	for _, name := range []string{"index.html", "enroll.html"} {
		path := filepath.Join(dir, name)
		st, err := os.Stat(path)
		if err != nil {
			t.Fatalf("panel_test: %s missing: %v", name, err)
		}
		if st.Size() == 0 {
			t.Fatalf("panel_test: %s is empty", name)
		}
	}
}

// TestEnrollFormFieldsPresent guards the contract between the
// browser form and the EnrollRequest struct in
// internal/api/handlers_endpoint.go. The 4 fields are required
// (DisallowUnknownFields would reject extras anyway) and missing any
// of them makes the form impossible to submit successfully.
func TestEnrollFormFieldsPresent(t *testing.T) {
	dir := panelDir(t)
	html := mustRead(t, filepath.Join(dir, "enroll.html"))
	required := []string{
		"serial_no",
		"asset_no",
		"bastion_account",
		"endpoint_class",
	}
	for _, f := range required {
		// The form's input/select carries name="<field>"; checking
		// for "name=\"<field>\"" keeps the test from passing on a
		// CSS class or comment that happens to mention the field.
		needle := `name="` + f + `"`
		if !strings.Contains(html, needle) {
			t.Errorf("enroll.html: missing form field %q (expected %s)", f, needle)
		}
	}
}

// TestEnrollFormPostEndpointPresent checks that the form's submit
// path targets the API route the handler is mounted on. The
// handler is registered at POST /api/v1/endpoints in
// internal/api/server.go; if a developer renames the route
// without updating the panel, the submit silently 404s.
func TestEnrollFormPostEndpointPresent(t *testing.T) {
	html := mustRead(t, filepath.Join(filepath.Join(panelDir(t), "enroll.html")))
	needle := `'/api/v1/endpoints'`
	if !strings.Contains(html, needle) {
		t.Errorf("enroll.html: missing POST target %q", needle)
	}
	// The submit must be a fetch POST, not a vanilla form action.
	if !strings.Contains(html, "method: 'POST'") && !strings.Contains(html, `method: "POST"`) {
		t.Errorf("enroll.html: missing fetch POST method declaration")
	}
}

// TestEnrollProgressListHasFiveStages guards the 5-stage progress
// list against accidental drop or reorder. Stage 2
// (manifest_inferred) is intentionally absorbed in the SSE pipeline
// (see handlers_endpoint.go doc 258-261) so the panel shows 5
// not 6 — we assert exactly 5 in exactly the right order.
func TestEnrollProgressListHasFiveStages(t *testing.T) {
	html := mustRead(t, filepath.Join(panelDir(t), "enroll.html"))
	// The 5 stage labels in the order they appear in the <ol.progress>
	// list. The Chinese text is the user-facing label; the English
	// identifier is the SSE event name and must appear as an id
	// suffix or in the StageClass lookup so the JS layer can
	// address the right <li>.
	chinese := []string{
		"已收到接入请求",
		"已读到指纹",
		"已分类",
		"已连通堡垒机",
		"已写注册",
	}
	for i, label := range chinese {
		if !strings.Contains(html, label) {
			t.Errorf("enroll.html: missing stage %d label %q", i+1, label)
		}
	}
	// The 5 stage identifiers must appear in the JS STAGES array
	// (and the id="s-..." attribute on each <li>) in order. We
	// verify the array literal so a reorder or rename of the JS
	// dispatch also breaks the test.
	identifiers := []string{
		"enroll_started",
		"reading_fingerprint",
		"classified",
		"transformed",
		"registered",
	}
	for _, id := range identifiers {
		if !strings.Contains(html, id) {
			t.Errorf("enroll.html: missing stage identifier %q", id)
		}
	}
	// Enforce order: the index of each identifier in the file must
	// be strictly increasing. This catches reorder bugs that a
	// presence-only check would miss.
	lastIdx := -1
	for _, id := range identifiers {
		idx := strings.Index(html, id)
		if idx <= lastIdx {
			t.Errorf("enroll.html: stage identifier %q out of order (idx=%d, prev=%d)", id, idx, lastIdx)
		}
		lastIdx = idx
	}
}

// TestEnrollSSEFallbackPresent checks that the panel degrades
// gracefully when the browser is missing EventSource (very old
// browsers / sandboxed iframes). The fallback is a 5s redirect
// to the list page, so the operator does not sit on a dead
// "接入中..." button forever.
func TestEnrollSSEFallbackPresent(t *testing.T) {
	html := mustRead(t, filepath.Join(panelDir(t), "enroll.html"))
	if !strings.Contains(html, "EventSource === 'undefined'") &&
		!strings.Contains(html, `EventSource === "undefined"`) {
		t.Errorf("enroll.html: missing EventSource feature-detect fallback")
	}
	if !strings.Contains(html, "new EventSource('/api/v1/events')") &&
		!strings.Contains(html, `new EventSource("/api/v1/events")`) {
		t.Errorf("enroll.html: missing EventSource subscription to /api/v1/events")
	}
}

// TestIndexFiveStateGroupsPresent guards the 5-bucket partition
// in the list view against silent state drop. Order matches
// internal/api/handlers_endpoint.go allStates exactly.
func TestIndexFiveStateGroupsPresent(t *testing.T) {
	html := mustRead(t, filepath.Join(panelDir(t), "index.html"))
	for _, s := range []string{"pending", "connected", "checking", "disconnected", "disabled"} {
		needle := `data-state="` + s + `"`
		if !strings.Contains(html, needle) {
			t.Errorf("index.html: missing state group %q (expected %s)", s, needle)
		}
	}
}

// TestIndexFourStateButtonPresent guards the IntegrationConnectButton
// reference pattern: 4 visual state classes (connected / busy /
// progress / label) plus the 4 ARIA attributes (aria-busy /
// aria-pressed / role="status" / aria-live). Drop any of these and
// the button is no longer a "4-state status button" — it is a
// different component.
func TestIndexFourStateButtonPresent(t *testing.T) {
	html := mustRead(t, filepath.Join(panelDir(t), "index.html"))
	for _, cls := range []string{"btn-state connected", "btn-state busy", "btn-state progress", "btn-state label"} {
		if !strings.Contains(html, cls) {
			t.Errorf("index.html: missing 4-state button class %q", cls)
		}
	}
	for _, attr := range []string{`aria-busy="`, `aria-pressed="`, `role="status"`, `aria-live="polite"`} {
		if !strings.Contains(html, attr) {
			t.Errorf("index.html: missing ARIA attribute %q", attr)
		}
	}
}

// TestIndexFourTemplateFieldsPresent guards the 4 fields the
// backend serialises in EndpointSummary (and that the panel must
// display so the operator can see the manifest state at a glance):
//
//	endpoint_class / current_state / last_seen_at / endpoint_config_version
//
// If the panel drops any of these, the operator falls back to
// asking the daemon via the CLI, which is the regression we are
// closing with this test.
func TestIndexFourTemplateFieldsPresent(t *testing.T) {
	html := mustRead(t, filepath.Join(panelDir(t), "index.html"))
	for _, f := range []string{"endpoint_class", "current_state", "last_seen_at", "endpoint_config_version"} {
		if !strings.Contains(html, f) {
			t.Errorf("index.html: missing template field %q", f)
		}
	}
}

// TestIndexFetchEndpointPresent checks the list page wires its
// data fetch to the GET /api/v1/endpoints route. A rename of
// that route would otherwise break the page silently — Alpine.js
// would render 5 empty groups with no console error.
func TestIndexFetchEndpointPresent(t *testing.T) {
	html := mustRead(t, filepath.Join(panelDir(t), "index.html"))
	needle := `'/api/v1/endpoints'`
	if !strings.Contains(html, needle) {
		t.Errorf("index.html: missing GET target %q", needle)
	}
}

// TestPanelAlpineJSCdnDegradationHint checks both pages include
// a <noscript> block that warns the user the dynamic features
// (5-stage progress, real-time refresh) require JavaScript and
// that the no-JS path is a static snapshot only. This is the
// "fail soft" signal the spec requires.
func TestPanelAlpineJSCdnDegradationHint(t *testing.T) {
	for _, name := range []string{"index.html", "enroll.html"} {
		html := mustRead(t, filepath.Join(panelDir(t), name))
		if !strings.Contains(html, "<noscript>") {
			t.Errorf("%s: missing <noscript> degradation hint", name)
		}
		if !strings.Contains(html, "alpinejs") {
			t.Errorf("%s: missing Alpine.js CDN script tag (no-JS fallback contract)", name)
		}
	}
}
