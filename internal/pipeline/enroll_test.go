package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

const sampleInventoryJSON = `{
  "devices": [
    {
      "serial_no": "SN-SAMPLE-01",
      "asset_no": "ZC-SAMPLE-01",
      "os": "SAMPLE-Linux-6.1",
      "cpu": "SAMPLE-ARM64-8core",
      "peripherals": ["scanner:SAMPLE-barcode-2d", "card-reader:SAMPLE-IC-1", "printer:SAMPLE-thermal-80mm"]
    },
    {
      "serial_no": "SN-SAMPLE-04",
      "asset_no": "ZC-SAMPLE-04",
      "os": "SAMPLE-Embedded-9",
      "cpu": "SAMPLE-RISCV-1core",
      "peripherals": []
    }
  ]
}`

func newTestStore(t *testing.T) *storage.Store {
	t.Helper()
	t.Setenv("DB_PATH", filepath.Join(t.TempDir(), "endpoint-registry.db"))
	s, err := storage.NewStore(context.Background())
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// useTestInventory points the default SampleInventory at a temp file so the
// tests never depend on the working directory, and so a test that wants a
// missing device simply asks for a serial number the file does not carry.
func useTestInventory(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "inventory.json")
	if err := os.WriteFile(p, []byte(sampleInventoryJSON), 0o600); err != nil {
		t.Fatalf("write inventory: %v", err)
	}
	t.Setenv(InventoryEnvVar, p)
	return p
}

func validRequest() EnrollRequest {
	return EnrollRequest{
		SerialNo:       "SN-SAMPLE-01",
		AssetNo:        "ZC-SAMPLE-01",
		BastionAccount: "ops-sample",
		EndpointClass:  "self_service",
	}
}

func TestEnrollWritesRegistryRowAndFirstConfigEvent(t *testing.T) {
	useTestInventory(t)
	store := newTestStore(t)
	ctx := context.Background()

	res, err := Enroll(ctx, validRequest(), EnrollOptions{}, store)
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}

	if len(res.EndpointID) != 64 {
		t.Errorf("endpoint_id = %q, want 64 hex chars", res.EndpointID)
	}
	if res.ConfigVersion != InitialConfigVersion {
		t.Errorf("endpoint_config_version = %d, want %d", res.ConfigVersion, InitialConfigVersion)
	}
	if res.State != InitialState {
		t.Errorf("state = %q, want %q", res.State, InitialState)
	}

	n, err := store.RegistryCount(ctx)
	if err != nil {
		t.Fatalf("RegistryCount: %v", err)
	}
	if n != 1 {
		t.Fatalf("endpoint_registry rows = %d, want 1", n)
	}

	events, err := store.ListConfigEventsDESC(ctx, res.EndpointID, 10)
	if err != nil {
		t.Fatalf("ListConfigEventsDESC: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("config events = %d, want 1", len(events))
	}
	ev := events[0]
	if ev.PrevYAML != "" {
		t.Errorf("prev_yaml = %q, want empty (SQL NULL = 初始 manifest)", ev.PrevYAML)
	}
	if ev.StateAfter != InitialState {
		t.Errorf("state_after = %q, want %q", ev.StateAfter, InitialState)
	}
	if ev.Operator != InitialOperator {
		t.Errorf("operator = %q, want %q", ev.Operator, InitialOperator)
	}
	if ev.RequiresV != DefaultRequiresV {
		t.Errorf("requires_v = %q, want %q", ev.RequiresV, DefaultRequiresV)
	}
	// Stages 2–4 all ran for real in task 4, so the stored manifest claims a
	// complete pipeline and carries the classifier's verdict and the adapter's
	// output — with no deferred_stages key at all.
	for _, want := range []string{
		`"stages_complete":true`,
		`"endpoint_class":"self_service"`,
		`"classified_class":"self_service"`,
		`"adapt_strategy":"bastion"`,
		`"adapt_target":"bastion://profile/self_service"`,
		`"os":"SAMPLE-Linux-6.1"`,
	} {
		if !strings.Contains(ev.NextYAML, want) {
			t.Errorf("manifest_json missing %s\ngot: %s", want, ev.NextYAML)
		}
	}
	if strings.Contains(ev.NextYAML, `"deferred_stages"`) {
		t.Errorf("manifest_json carries deferred_stages even though no stage was deferred:\n%s", ev.NextYAML)
	}
}

// A second enrollment of the same terminal must bump the version and append a
// chained event — never create a second registry row.
func TestEnrollReenrollAppendsChainedConfigEvent(t *testing.T) {
	useTestInventory(t)
	store := newTestStore(t)
	ctx := context.Background()

	first, err := Enroll(ctx, validRequest(), EnrollOptions{}, store)
	if err != nil {
		t.Fatalf("first Enroll: %v", err)
	}
	second, err := Enroll(ctx, validRequest(), EnrollOptions{}, store)
	if err != nil {
		t.Fatalf("second Enroll: %v", err)
	}

	if second.EndpointID != first.EndpointID {
		t.Fatalf("endpoint_id changed on re-enroll: %s -> %s", first.EndpointID, second.EndpointID)
	}
	if second.ConfigVersion != first.ConfigVersion+1 {
		t.Errorf("endpoint_config_version = %d, want %d", second.ConfigVersion, first.ConfigVersion+1)
	}
	if n, _ := store.RegistryCount(ctx); n != 1 {
		t.Errorf("endpoint_registry rows = %d, want 1 (enrollment must be idempotent)", n)
	}

	events, err := store.ListConfigEventsDESC(ctx, first.EndpointID, 10)
	if err != nil {
		t.Fatalf("ListConfigEventsDESC: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("config events = %d, want 2", len(events))
	}
	newest := events[0]
	if newest.PrevYAML != events[1].NextYAML {
		t.Errorf("chain broken: newest prev_yaml != previous next_yaml")
	}
	if newest.PrevYAML == "" {
		t.Error("re-enrollment wrote prev_yaml = NULL; the first event is the only NULL")
	}
}

func TestEnrollRejectsBadInputWithoutWriting(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*EnrollRequest)
		wantSub string
	}{
		{"missing serial", func(r *EnrollRequest) { r.SerialNo = "  " }, "serial_no is required"},
		{"missing asset", func(r *EnrollRequest) { r.AssetNo = "" }, "asset_no is required"},
		{"missing bastion account", func(r *EnrollRequest) { r.BastionAccount = "" }, "bastion_account is required"},
		{"unknown class", func(r *EnrollRequest) { r.EndpointClass = "ward_pc" }, "unknown endpoint_class"},
		{"bad requires_v", func(r *EnrollRequest) { r.RequiresV = "1.0" }, "3-component"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			useTestInventory(t)
			store := newTestStore(t)
			req := validRequest()
			tc.mutate(&req)

			_, err := Enroll(context.Background(), req, EnrollOptions{}, store)
			if err == nil {
				t.Fatal("Enroll accepted bad input")
			}
			if !errors.Is(err, ErrEnrollmentInput) {
				t.Errorf("error = %v, want ErrEnrollmentInput", err)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error = %v, want it to mention %q", err, tc.wantSub)
			}
			if n, _ := store.RegistryCount(context.Background()); n != 0 {
				t.Errorf("endpoint_registry rows = %d, want 0 (rejected input must not write)", n)
			}
		})
	}
}

// Stages 2–4 are real as of task 4: nothing is deferred, the manifest claims
// stages_complete, and it carries real classifier + adapter output rather than a
// placeholder. The peripheral set on SN-SAMPLE-01 is printer + card-reader +
// scanner, which scores self_service 4 / print 3 / checkup 1.
func TestEnrollRunsStagesTwoToFourWithoutDeferring(t *testing.T) {
	useTestInventory(t)
	store := newTestStore(t)

	res, err := Enroll(context.Background(), validRequest(), EnrollOptions{}, store)
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}
	if len(res.DeferredStages) != 0 {
		t.Fatalf("DeferredStages = %v, want empty — all five stages are implemented", res.DeferredStages)
	}
	if res.Manifest["stages_complete"] != true {
		t.Errorf("manifest stages_complete = %v, want true", res.Manifest["stages_complete"])
	}
	if _, present := res.Manifest["deferred_stages"]; present {
		t.Errorf("manifest carries deferred_stages even though none was deferred")
	}
	// The operator's declared class survives verbatim on the registry column,
	// and the hardware-derived verdict lands beside it.
	if res.Manifest["endpoint_class"] != "self_service" {
		t.Errorf("manifest endpoint_class = %v, want the operator's --class to survive", res.Manifest["endpoint_class"])
	}
	if res.Manifest["classified_class"] != ClassSelfService {
		t.Errorf("manifest classified_class = %v, want %v", res.Manifest["classified_class"], ClassSelfService)
	}
	if res.Manifest["adapt_strategy"] != StrategyBastion {
		t.Errorf("manifest adapt_strategy = %v, want %v", res.Manifest["adapt_strategy"], StrategyBastion)
	}
	if res.Manifest["classify_confidence"] != 57 {
		t.Errorf("manifest classify_confidence = %v, want 57 (4/(4+3) of the evidence)", res.Manifest["classify_confidence"])
	}
	// No conflict is flagged here because the declared and derived classes agree.
	if _, present := res.Manifest["class_conflict"]; present {
		t.Errorf("manifest flags class_conflict even though declared == classified")
	}
	// Stage 4 really ran: the policy stanza is present, the camera is off, and
	// the allowlist carries the three registered peripherals.
	policy, err := RequirePolicyFromDoc(res.Manifest)
	if err != nil {
		t.Fatalf("RequirePolicyFromDoc: %v", err)
	}
	if policy["camera_enabled"] != false {
		t.Errorf("policy.camera_enabled = %v, want false (院规：摄像头一律关闭)", policy["camera_enabled"])
	}
	allowlist, ok := ManifestFieldStrings(policy, "peripheral_allowlist")
	if !ok || len(allowlist) != 3 {
		t.Errorf("policy.peripheral_allowlist = %v, want 3 entries", policy["peripheral_allowlist"])
	}
	if digest, _ := policy["policy_digest"].(string); digest == "" {
		t.Error("policy_digest is empty; stage 4 did not run")
	}
}

// Every stage reports on entry and on exit — 10 callbacks in a fixed order —
// because the panel's SSE stream has to show movement through a stage that can
// take seconds.
func TestEnrollReportsEntryAndExitOfEveryStage(t *testing.T) {
	useTestInventory(t)
	store := newTestStore(t)

	type call struct {
		step  string
		ok    bool
		entry bool
	}
	var calls []call
	_, err := Enroll(context.Background(), validRequest(), EnrollOptions{
		StatusFn: func(step string, ok bool, detail string) error {
			calls = append(calls, call{step: step, ok: ok, entry: detail == stageEnterDetail})
			return nil
		},
	}, store)
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}

	want := []call{
		{StatusReadingFingerprint, true, true},
		{StatusReadingFingerprint, true, false},
		{StatusManifestInferred, true, true},
		{StatusManifestInferred, true, false},
		{StatusClassified, true, true},
		{StatusClassified, true, false},
		{StatusTransformed, true, true},
		{StatusTransformed, true, false},
		{StatusRegistered, true, true},
		{StatusRegistered, true, false},
	}
	if len(calls) != len(want) {
		t.Fatalf("got %d status callbacks, want %d: %+v", len(calls), len(want), calls)
	}
	for i := range want {
		if calls[i] != want[i] {
			t.Errorf("callback %d = %+v, want %+v", i, calls[i], want[i])
		}
	}
}

// Each stage's exit callback has to carry what that stage concluded. Stage 1 and
// stage 5 both do (the peripherals it read, the endpoint id it wrote); stages 2–4
// used to report a bare "ok", which left them the only three lines in the
// transcript an operator could not read a result back from. The panel renders
// these details verbatim, so the wording is part of what the ward sees.
func TestEnrollReportsWhatEveryStageConcluded(t *testing.T) {
	useTestInventory(t)
	store := newTestStore(t)

	exits := map[string]string{}
	_, err := Enroll(context.Background(), validRequest(), EnrollOptions{
		StatusFn: func(step string, ok bool, detail string) error {
			if ok && detail != stageEnterDetail {
				exits[step] = detail
			}
			return nil
		},
	}, store)
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}

	for _, want := range []struct{ step, contains string }{
		{StatusReadingFingerprint, "外设="},
		{StatusManifestInferred, "requires_v="},
		{StatusClassified, "endpoint_class="},
		{StatusClassified, "置信度="},
		{StatusTransformed, "adapt_target="},
		{StatusRegistered, "endpoint_id="},
	} {
		got := exits[want.step]
		if !strings.Contains(got, want.contains) {
			t.Errorf("stage %s exit detail = %q, want it to contain %q", want.step, got, want.contains)
		}
	}
	for step, got := range exits {
		if got == "ok" {
			t.Errorf("stage %s still reports a bare %q instead of its conclusion", step, got)
		}
	}
}

// An error from StatusFn means the operator's connection is gone. It must abort
// before anything is written rather than register a terminal nobody is watching.
func TestEnrollStatusCallbackErrorAbortsBeforeWriting(t *testing.T) {
	useTestInventory(t)
	store := newTestStore(t)

	boom := errors.New("SSE connection closed")
	_, err := Enroll(context.Background(), validRequest(), EnrollOptions{
		StatusFn: func(step string, ok bool, detail string) error {
			if step == StatusRegistered {
				return boom
			}
			return nil
		},
	}, store)
	if !errors.Is(err, boom) {
		t.Fatalf("error = %v, want the callback error to abort the enrollment", err)
	}
	if n, _ := store.RegistryCount(context.Background()); n != 0 {
		t.Errorf("endpoint_registry rows = %d, want 0 (aborted before stage 5)", n)
	}
}

// The ErrStageNotImplemented sentinel is no longer what stages 2–4 return — they
// run for real and fail with a coded error instead — but Enroll's deferStage
// branch still matches on it, so the sentinel's contract is still worth pinning:
// a StageError must carry its stage number and must satisfy errors.Is against
// the sentinel, or the deferral path would silently start aborting enrollments.
func TestStageNotImplementedSentinelCarriesStageNumber(t *testing.T) {
	for _, name := range []string{"reading_fingerprint", "manifest_inferred", "classified", "transformed", "registered"} {
		err := stageNotImplemented(StageNumberTransform, name)
		if !errors.Is(err, ErrStageNotImplemented) {
			t.Fatalf("stageNotImplemented(%q) does not match ErrStageNotImplemented", name)
		}
		var se StageError
		if !errors.As(err, &se) {
			t.Fatalf("stageNotImplemented(%q) is not a StageError", name)
		}
		if se.Stage != StageNumberTransform {
			t.Errorf("StageError.Stage = %d, want %d", se.Stage, StageNumberTransform)
		}
		want := "stage 4 (" + name + ") not implemented yet"
		if err.Error() != "pipeline: "+want {
			t.Errorf("Error() = %q, want %q", err.Error(), "pipeline: "+want)
		}
	}
}

// The mirror image of the sentinel test: stages 2–4 are implemented, so a bad
// manifest must abort with a real coded error, never with ErrStageNotImplemented
// (which would silently downgrade a genuine failure into a deferral).
func TestImplementedStagesDoNotReportTheDeferralSentinel(t *testing.T) {
	ctx := context.Background()

	// stage 2 with a manifest missing every required field
	if _, err := InferEndpointManifest(ctx, map[string]any{}, "1.0.0"); err == nil {
		t.Fatal("stage 2 accepted an empty manifest")
	} else if errors.Is(err, ErrStageNotImplemented) {
		t.Errorf("stage 2 returned the deferral sentinel: %v", err)
	} else if got := ManifestErrorCode(err); got != ErrCodeSchemaValidation {
		t.Errorf("stage 2 error code = %q, want %q", got, ErrCodeSchemaValidation)
	}

	// stage 3 with peripherals of the wrong type
	bad := &EndpointManifest{Fields: map[string]any{"peripherals": "not-an-array"}}
	if _, err := Classify(bad); err == nil {
		t.Fatal("stage 3 accepted peripherals of the wrong type")
	} else if errors.Is(err, ErrStageNotImplemented) {
		t.Errorf("stage 3 returned the deferral sentinel: %v", err)
	} else if got := ManifestErrorCode(err); got != ErrCodeClassifyInput {
		t.Errorf("stage 3 error code = %q, want %q", got, ErrCodeClassifyInput)
	}

	// stage 4 with a nil manifest
	if _, err := NewEndpointTransform(nil, nil); err == nil {
		t.Fatal("stage 4 accepted a nil manifest")
	} else if errors.Is(err, ErrStageNotImplemented) {
		t.Errorf("stage 4 returned the deferral sentinel: %v", err)
	}
}

func TestReadInventoryReadsSampleFile(t *testing.T) {
	useTestInventory(t)
	fp, err := ReadInventory(context.Background(), "SN-SAMPLE-01", "ZC-SAMPLE-01", nil)
	if err != nil {
		t.Fatalf("ReadInventory: %v", err)
	}
	if fp.OS != "SAMPLE-Linux-6.1" || fp.CPU != "SAMPLE-ARM64-8core" {
		t.Errorf("os/cpu = %q/%q", fp.OS, fp.CPU)
	}
	if len(fp.Peripherals) != 3 {
		t.Fatalf("peripherals = %v, want 3", fp.Peripherals)
	}
	// Sorted, so the manifest_json derived from two reads of the same terminal is
	// byte-identical and the re-enroll diff stays meaningful.
	if fp.Peripherals[0] != "card-reader:SAMPLE-IC-1" {
		t.Errorf("peripherals not sorted: %v", fp.Peripherals)
	}
	if fp.CollectedAt.IsZero() {
		t.Error("CollectedAt not filled in")
	}

	// A custom reader is honoured over the file.
	custom, err := ReadInventory(context.Background(), "ANY", "ANY", staticInventory{
		inventoryKey("ANY", "ANY"): {OS: "SAMPLE-Os", CPU: "SAMPLE-Cpu"},
	})
	if err != nil {
		t.Fatalf("ReadInventory with custom reader: %v", err)
	}
	if custom.OS != "SAMPLE-Os" {
		t.Errorf("custom reader ignored: %+v", custom)
	}
}

func TestReadInventoryMissingDevice(t *testing.T) {
	useTestInventory(t)
	_, err := ReadInventory(context.Background(), "SN-NOT-IN-SAMPLE", "ZC-NOT-IN-SAMPLE", nil)
	if !errors.Is(err, ErrInventoryDeviceNotFound) {
		t.Fatalf("error = %v, want ErrInventoryDeviceNotFound", err)
	}
	if !strings.Contains(err.Error(), "SN-NOT-IN-SAMPLE") {
		t.Errorf("error = %q, want it to name the serial number the operator typed", err)
	}

	// A serial number alone is not enough — the pair must match.
	if _, err := ReadInventory(context.Background(), "SN-SAMPLE-01", "ZC-WRONG", nil); !errors.Is(err, ErrInventoryDeviceNotFound) {
		t.Errorf("mismatched asset_no: error = %v, want ErrInventoryDeviceNotFound", err)
	}
}

func TestReadInventoryRejectsIncompleteRecord(t *testing.T) {
	p := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(p, []byte(`{"devices":[{"serial_no":"S","asset_no":"Z","os":"","cpu":"c"}]}`), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := ReadInventory(context.Background(), "S", "Z", NewSampleInventory(p)); !errors.Is(err, ErrInventoryUnreadable) {
		t.Errorf("error = %v, want ErrInventoryUnreadable for a record missing os", err)
	}
}

func TestEndpointIdIsDerivedAndDelimited(t *testing.T) {
	a := EndpointIdFromFingerprint("SN-A", "ZC-B", "ops-x")
	if len(a) != 64 {
		t.Fatalf("endpoint_id = %q, want 64 hex chars", a)
	}
	if a != EndpointIdFromFingerprint("SN-A", "ZC-B", "ops-x") {
		t.Error("endpoint_id is not stable across calls")
	}
	// Without NUL separators ("SN-AZC-B" vs "SN-A"+"ZC-B") the pairs below would
	// collide; hospital serial and asset numbers are both typed by hand, so this
	// is a realistic operator error rather than a theoretical one.
	if EndpointIdFromFingerprint("SN-AZC", "B", "ops-x") == a {
		t.Error("endpoint_id collision across shifted serial/asset boundaries")
	}
	// The bastion account is part of the identity: same terminal, different ops
	// account, different endpoint.
	if EndpointIdFromFingerprint("SN-A", "ZC-B", "ops-y") == a {
		t.Error("endpoint_id must depend on bastion_account")
	}
}

func TestResolveRequiresVPriority(t *testing.T) {
	if v, err := ResolveRequiresV("", ""); err != nil || v != DefaultRequiresV {
		t.Errorf("ResolveRequiresV(\"\", \"\") = %q, %v; want %q", v, err, DefaultRequiresV)
	}
	if v, err := ResolveRequiresV("", "2.0.0"); err != nil || v != "2.0.0" {
		t.Errorf("option fallback failed: %q, %v", v, err)
	}
	if v, err := ResolveRequiresV("1.4.0", "2.0.0"); err != nil || v != "1.4.0" {
		t.Errorf("request must win over option: %q, %v", v, err)
	}
	if _, err := ResolveRequiresV("1.0.0-rc1", ""); err == nil {
		t.Error("prerelease suffix accepted; it would be stored unvalidated in config_schema_version")
	}
}
