package pipeline

import (
	"errors"
	"strings"
	"testing"
)

// Stage 3's test groups, one function per rule the classifier is built on:
//
//	1. 四类分类命中 — self_service / checkup / print / iot, each with its strategy
//	2. 未知外设    — unknown categories go to manual review, never to self_service
//	3. 证据冲突    — a tie is a conflict, not a coin flip
//	4. 缺/坏字段   — absent peripherals classify; wrong-typed ones are an error
//	5. 确定性      — the same terminal classifies the same way every run
//
// The load-bearing assertion in this file is the negative one: an unrecognised
// or contradictory terminal must never land on self_service, because that is the
// most permissive policy in the table and guessing *towards* it is the wrong
// direction to guess in.

// manifestWith builds a manifest whose peripherals are exactly the given
// entries, going through ManifestFieldStrings' shape rather than around it.
func manifestWith(peripherals ...string) *EndpointManifest {
	return &EndpointManifest{
		Fields: map[string]any{"peripherals": peripherals},
	}
}

func classify(t *testing.T, peripherals ...string) *Classification {
	t.Helper()
	c, err := Classify(manifestWith(peripherals...))
	if err != nil {
		t.Fatalf("Classify(%v): %v", peripherals, err)
	}
	return c
}

// --- group 1: 四类分类命中 --------------------------------------------------

func TestClassifyHitsEachOfTheFourValidClasses(t *testing.T) {
	cases := []struct {
		name           string
		peripherals    []string
		wantClass      string
		wantStrategy   string
		wantConfidence int
		wantLabel      string
	}{
		{
			// A kiosk: scan, read the card, touch a screen. self_service takes 2+2+1+2
			// = 7; the scanner's single checkup point is the only competing evidence,
			// so confidence is 87 rather than 100 — decisive, but not unanimous.
			name:           "self_service",
			peripherals:    []string{"scanner:SAMPLE-barcode-2d", "card-reader:SAMPLE-IC-1", "display:SAMPLE-15in", "touchscreen:SAMPLE-t5"},
			wantClass:      ClassSelfService,
			wantStrategy:   StrategyBastion,
			wantConfidence: 87,
			wantLabel:      "自助服务终端",
		},
		{
			// A checkup console carries capture hardware worth 5 each; those
			// outvote the scanner's single checkup point outright.
			name:           "checkup",
			peripherals:    []string{"otoscope:SAMPLE-o3", "spirometer:SAMPLE-sp-1"},
			wantClass:      ClassCheckup,
			wantStrategy:   StrategyBastion,
			wantConfidence: 100,
			wantLabel:      "查体报告终端",
		},
		{
			// A bare thermal printer: one printer, nothing else.
			name:           "print",
			peripherals:    []string{"printer:SAMPLE-thermal-80mm"},
			wantClass:      ClassPrint,
			wantStrategy:   StrategyDirect,
			wantConfidence: 100,
			wantLabel:      "打印终端",
		},
		{
			// A ward gateway: relays and a gateway box, nothing a person touches.
			name:           "iot",
			peripherals:    []string{"gateway:SAMPLE-gw-4g", "relay:SAMPLE-r-16"},
			wantClass:      ClassIoT,
			wantStrategy:   StrategyMDM,
			wantConfidence: 100,
			wantLabel:      "物联网终端",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := classify(t, tc.peripherals...)
			if c.EndpointClass != tc.wantClass {
				t.Errorf("EndpointClass = %q, want %q", c.EndpointClass, tc.wantClass)
			}
			if c.Strategy != tc.wantStrategy {
				t.Errorf("Strategy = %q, want %q", c.Strategy, tc.wantStrategy)
			}
			if c.Confidence != tc.wantConfidence {
				t.Errorf("Confidence = %d, want %d", c.Confidence, tc.wantConfidence)
			}
			if !strings.Contains(c.Reason, tc.wantLabel) {
				t.Errorf("Reason = %q, want it to name the class in Chinese as %q", c.Reason, tc.wantLabel)
			}
			if c.EndpointClass == ClassUnknown {
				t.Error("a terminal with decisive evidence must not fall through to manual review")
			}
		})
	}
}

// Confidence is the top class's share of all evidence, and it is what the panel
// shows next to the reason. A kiosk whose only ambiguous peripheral is a scanner
// (self_service 2 / checkup 1) reads as 75, not 100 — that gap is the signal
// for an operator to walk over and look at the machine.
func TestClassifyConfidenceIsTheTopClassShareOfAllEvidence(t *testing.T) {
	c := classify(t, "scanner:SAMPLE-barcode-2d", "display:SAMPLE-15in")
	if c.EndpointClass != ClassSelfService {
		t.Fatalf("EndpointClass = %q, want %q", c.EndpointClass, ClassSelfService)
	}
	// scanner: self_service 2 + checkup 1; display: self_service 1 ⇒ 3 vs 1.
	if c.Confidence != 75 {
		t.Errorf("Confidence = %d, want 75", c.Confidence)
	}
	if c.Strategy != StrategyBastion {
		t.Errorf("Strategy = %q, want %q", c.Strategy, StrategyBastion)
	}
	if !strings.Contains(c.Reason, "置信度 75%") {
		t.Errorf("Reason = %q, want it to carry the confidence", c.Reason)
	}
}

// --- group 2: 未知外设 ------------------------------------------------------

// The rule that most needs a test, because the failure mode is silent: a model
// this build has never seen used to fall through to self_service, which is the
// most permissive policy in the table.
func TestClassifyUnknownPeripheralsGoToManualReview(t *testing.T) {
	for _, entry := range []string{
		"telepresence:SAMPLE-room-1",
		"quantum-scale:SAMPLE-q-1",
		"something-new:SAMPLE-x",
	} {
		t.Run(entry, func(t *testing.T) {
			c := classify(t, entry)
			if c.EndpointClass != ClassUnknown {
				t.Fatalf("EndpointClass = %q, want %q — an unrecognised peripheral must not be guessed onto a class", c.EndpointClass, ClassUnknown)
			}
			if c.Strategy != StrategyManualReview {
				t.Errorf("Strategy = %q, want %q", c.Strategy, StrategyManualReview)
			}
			if c.Confidence != 0 {
				t.Errorf("Confidence = %d, want 0 for a terminal with no usable evidence", c.Confidence)
			}
			if !strings.Contains(c.Reason, "转人工确认") {
				t.Errorf("Reason = %q, want it to say the terminal goes to a person", c.Reason)
			}
			if !strings.Contains(c.Reason, "telepresence") && !strings.Contains(c.Reason, "quantum-scale") &&
				!strings.Contains(c.Reason, "something-new") {
				t.Errorf("Reason = %q, want it to name the unrecognised category", c.Reason)
			}
		})
	}
}

// An unknown category alongside a decisive one is not fatal: the known
// peripheral decides the class, and the unknown one is recorded as ignored so
// the operator knows the evidence was not complete.
func TestClassifyMixedKnownAndUnknownPeripherals(t *testing.T) {
	c := classify(t, "printer:SAMPLE-thermal-80mm", "telepresence:SAMPLE-room-1")
	if c.EndpointClass != ClassPrint {
		t.Fatalf("EndpointClass = %q, want %q", c.EndpointClass, ClassPrint)
	}
	if c.Strategy != StrategyDirect {
		t.Errorf("Strategy = %q, want %q", c.Strategy, StrategyDirect)
	}
	if !strings.Contains(c.Reason, "telepresence") {
		t.Errorf("Reason = %q, want the ignored category named", c.Reason)
	}
	if !strings.Contains(c.Reason, "已忽略") {
		t.Errorf("Reason = %q, want it to say the unknown category was ignored rather than counted", c.Reason)
	}
}

// A camera carries no class evidence — its presence never decides what the
// terminal is — but it does carry policy meaning, and stage 4 has to see it in
// the reason so an operator can tell a terminal with nothing else attached from
// one with an unrecognised device.
func TestClassifyCameraAloneIsUnknownButKeepsTheCameraNote(t *testing.T) {
	c := classify(t, "camera:SAMPLE-usb-720p")
	if c.EndpointClass != ClassUnknown {
		t.Fatalf("EndpointClass = %q, want %q", c.EndpointClass, ClassUnknown)
	}
	if c.Strategy != StrategyManualReview {
		t.Errorf("Strategy = %q, want %q", c.Strategy, StrategyManualReview)
	}
	if !strings.Contains(c.Reason, "摄像头") {
		t.Errorf("Reason = %q, want the camera's policy note carried into it", c.Reason)
	}
}

// A camera next to decisive kiosk hardware must not dilute the class — camera is
// policy-only, so it casts no vote either way.
func TestClassifyCameraDoesNotShiftTheClass(t *testing.T) {
	withCam := classify(t, "card-reader:SAMPLE-IC-1", "touchscreen:SAMPLE-t5", "camera:SAMPLE-usb-720p")
	withoutCam := classify(t, "card-reader:SAMPLE-IC-1", "touchscreen:SAMPLE-t5")
	if withCam.EndpointClass != ClassSelfService {
		t.Fatalf("EndpointClass = %q, want %q", withCam.EndpointClass, ClassSelfService)
	}
	if withCam.Confidence != withoutCam.Confidence {
		t.Errorf("Confidence with camera = %d, without = %d; camera is policy-only and must not change the evidence",
			withCam.Confidence, withoutCam.Confidence)
	}
	if withCam.Strategy != withoutCam.Strategy {
		t.Errorf("Strategy with camera = %q, without = %q", withCam.Strategy, withoutCam.Strategy)
	}
}

// --- group 3: 证据冲突 ------------------------------------------------------

// printer:3 (print) against card-dispenser:3 (self_service). Either could be
// right and they carry different policy fragments, so the tie is reported as a
// conflict rather than resolved by map order.
func TestClassifyTiedEvidenceIsAConflict(t *testing.T) {
	c := classify(t, "printer:SAMPLE-thermal-80mm", "card-dispenser:SAMPLE-cd-1")
	if c.EndpointClass != ClassUnknown {
		t.Fatalf("EndpointClass = %q, want %q on a tie", c.EndpointClass, ClassUnknown)
	}
	if c.Strategy != StrategyManualReview {
		t.Errorf("Strategy = %q, want %q", c.Strategy, StrategyManualReview)
	}
	if c.Confidence != 0 {
		t.Errorf("Confidence = %d, want 0 on a tie", c.Confidence)
	}
	if !strings.Contains(c.Reason, "分类证据冲突") {
		t.Errorf("Reason = %q, want it to name the conflict", c.Reason)
	}
	if !strings.Contains(c.Reason, ClassPrint) || !strings.Contains(c.Reason, ClassSelfService) {
		t.Errorf("Reason = %q, want both tied classes named so the ward knows what to look at", c.Reason)
	}
}

// --- group 4: 缺字段 / 类型不符 ---------------------------------------------

// A bare terminal with no peripherals is a real state, not a defect: it must
// classify as unknown and let the enrollment complete.
func TestClassifyAbsentPeripheralsIsUnknownNotAnError(t *testing.T) {
	for name, fields := range map[string]map[string]any{
		"key absent":   {"os": "SAMPLE-Linux-6.1"},
		"value nil":    {"peripherals": nil},
		"empty list":   {"peripherals": []string{}},
		"empty object": {},
	} {
		t.Run(name, func(t *testing.T) {
			c, err := Classify(&EndpointManifest{Fields: fields})
			if err != nil {
				t.Fatalf("Classify: %v — an absent peripherals key is a real state, not an error", err)
			}
			if c.EndpointClass != ClassUnknown {
				t.Errorf("EndpointClass = %q, want %q", c.EndpointClass, ClassUnknown)
			}
			if c.Strategy != StrategyManualReview {
				t.Errorf("Strategy = %q, want %q", c.Strategy, StrategyManualReview)
			}
		})
	}
}

// The regression this file exists for: ManifestFieldStrings reports an absent
// key and a wrong-typed value with the same `false`, so reading presence
// through it alone made `"not-an-array"` indistinguishable from "no
// peripherals" — a malformed manifest quietly classified as unknown with no
// error for the operator to act on.
func TestClassifyRejectsWrongTypedPeripherals(t *testing.T) {
	for _, bad := range []any{"not-an-array", 7, map[string]any{"scanner": "x"}, []any{7}} {
		c, err := Classify(&EndpointManifest{Fields: map[string]any{"peripherals": bad}})
		if err == nil {
			t.Fatalf("Classify(peripherals=%v) returned class %q with no error; a manifest that cannot be read must be reported",
				bad, c.EndpointClass)
		}
		if got := ManifestErrorCode(err); got != ErrCodeClassifyInput {
			t.Errorf("peripherals=%v error code = %q, want %q", bad, got, ErrCodeClassifyInput)
		}
		var me *ManifestError
		if !errors.As(err, &me) || me.Pointer != "/peripherals" {
			t.Errorf("peripherals=%v: want pointer /peripherals, got %+v", bad, err)
		}
	}
}

func TestClassifyRejectsNilManifest(t *testing.T) {
	c, err := Classify(nil)
	if c != nil {
		t.Errorf("Classification = %+v, want nil alongside the error", c)
	}
	if got := ManifestErrorCode(err); got != ErrCodeClassifyInput {
		t.Errorf("error code = %q, want %q", got, ErrCodeClassifyInput)
	}
}

// --- group 5: 确定性 --------------------------------------------------------

// scores is a Go map and Go randomises map iteration, so without an explicit
// tie-break the same terminal would classify differently between runs. The
// loop is the regression test; a single call would pass by luck.
func TestClassifyIsDeterministicAcrossRuns(t *testing.T) {
	peripherals := []string{
		"scanner:SAMPLE-barcode-2d",
		"display:SAMPLE-15in",
		"printer:SAMPLE-thermal-80mm",
		"gateway:SAMPLE-gw-4g",
		"telepresence:SAMPLE-room-1",
	}
	first := classify(t, peripherals...)
	for i := 0; i < 50; i++ {
		got := classify(t, peripherals...)
		if got.EndpointClass != first.EndpointClass || got.Confidence != first.Confidence ||
			got.Strategy != first.Strategy || got.Reason != first.Reason {
			t.Fatalf("run %d differs from run 0:\n run 0: %+v\n run %d: %+v", i, first, i, got)
		}
	}
}

// Order of the peripherals list must not change the verdict — the manifest
// records what was attached, not the order inventory happened to report it in.
func TestClassifyIgnoresPeripheralOrder(t *testing.T) {
	a := classify(t, "printer:SAMPLE-thermal-80mm", "card-reader:SAMPLE-IC-1", "display:SAMPLE-15in")
	b := classify(t, "display:SAMPLE-15in", "printer:SAMPLE-thermal-80mm", "card-reader:SAMPLE-IC-1")
	if a.EndpointClass != b.EndpointClass || a.Confidence != b.Confidence || a.Strategy != b.Strategy {
		t.Errorf("classification depends on peripherals order:\n a: %+v\n b: %+v", a, b)
	}
}

// ClassifyPeripherals is the exported door onto the rule engine (the panel's
// "改判" action and the later rule-table task use it). It must agree with
// Classify on the same evidence, or the panel's re-classification would produce
// a different answer than the enrollment did.
func TestClassifyPeripheralsAgreesWithClassify(t *testing.T) {
	peripherals := []string{"otoscope:SAMPLE-o3", "scanner:SAMPLE-barcode-2d", "camera:SAMPLE-usb-720p"}
	viaManifest := classify(t, peripherals...)
	viaEngine := ClassifyPeripherals(peripherals)
	if viaEngine.EndpointClass != viaManifest.EndpointClass ||
		viaEngine.Confidence != viaManifest.Confidence ||
		viaEngine.Strategy != viaManifest.Strategy {
		t.Errorf("ClassifyPeripherals and Classify disagree:\n manifest: %+v\n engine:    %+v", viaManifest, viaEngine)
	}
}

// strategyForClass is the single place the class→strategy mapping is written.
// Pin it here so adding a class without a strategy fails as a test, not as a
// terminal silently adapting through the wrong target system.
func TestStrategyForClassCoversEveryClass(t *testing.T) {
	want := map[string]string{
		ClassSelfService: StrategyBastion,
		ClassCheckup:     StrategyBastion,
		ClassPrint:       StrategyDirect,
		ClassIoT:         StrategyMDM,
		ClassUnknown:     StrategyManualReview,
	}
	for class, wantStrategy := range want {
		if got := strategyForClass(class); got != wantStrategy {
			t.Errorf("strategyForClass(%q) = %q, want %q", class, got, wantStrategy)
		}
	}
}
