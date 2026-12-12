package pipeline

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
)

// Fixtures shared by the stage-4 tests. The peripheral sets are the same ones
// TestClassifyHitsEachOfTheFourValidClasses uses, so a failure here and a
// failure there cannot both be explained by a mis-chosen fixture.
var (
	selfServicePeripherals = []string{
		"scanner:SAMPLE-barcode-2d", "card-reader:SAMPLE-IC-1",
		"display:SAMPLE-15in", "touchscreen:SAMPLE-t5",
	}
	checkupPeripherals = []string{"otoscope:SAMPLE-o3", "spirometer:SAMPLE-sp-1"}
	printPeripherals   = []string{"printer:SAMPLE-thermal-80mm"}
	iotPeripherals     = []string{"gateway:SAMPLE-gw-4g", "relay:SAMPLE-r-16"}
)

// manifestFrom builds an EndpointManifest from an explicit field map, for the
// cases where stage 4 reads more than the peripherals list.
func manifestFrom(fields map[string]any) *EndpointManifest {
	return &EndpointManifest{Fields: fields, RequiresV: DefaultRequiresV}
}

// adaptFor is the common path: peripherals in, adapted document out.
func adaptFor(t *testing.T, manifest *EndpointManifest, class *Classification) map[string]any {
	t.Helper()
	tr, err := NewEndpointTransform(manifest, class)
	if err != nil {
		t.Fatalf("NewEndpointTransform: %v", err)
	}
	doc, err := tr.Apply(context.Background(), map[string]any{"origin": "test"})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	return doc
}

// adaptErr runs the full two-step construction for the cases where the failure
// is expected. The policy stanza is built inside Apply rather than in the
// constructor, so a bad allowlist or CIDR surfaces here and not one line earlier —
// calling the constructor alone would report a clean transform for a manifest
// stage 4 cannot actually render.
func adaptErr(t *testing.T, manifest *EndpointManifest, class *Classification) error {
	t.Helper()
	tr, err := NewEndpointTransform(manifest, class)
	if err != nil {
		return err
	}
	_, err = tr.Apply(context.Background(), map[string]any{"origin": "test"})
	return err
}

// TestNewEndpointTransformRoutesEachClassToItsTarget pins the four-way
// class→strategy→target routing. It is the table that decides where a terminal's
// configuration actually goes, so each row asserts all three hops rather than
// just the strategy name.
func TestNewEndpointTransformRoutesEachClassToItsTarget(t *testing.T) {
	cases := []struct {
		peripherals []string
		wantClass   string
		wantStrat   string
		wantTarget  string
	}{
		{selfServicePeripherals, ClassSelfService, StrategyBastion, "bastion://profile/self_service"},
		{checkupPeripherals, ClassCheckup, StrategyBastion, "bastion://profile/checkup"},
		{printPeripherals, ClassPrint, StrategyDirect, "direct://config/print"},
		{iotPeripherals, ClassIoT, StrategyMDM, "mdm://device-group/iot"},
	}
	for _, tc := range cases {
		t.Run(tc.wantClass, func(t *testing.T) {
			cls := classify(t, tc.peripherals...)
			if cls.EndpointClass != tc.wantClass {
				t.Fatalf("fixture classifies as %s, want %s", cls.EndpointClass, tc.wantClass)
			}
			tr, err := NewEndpointTransform(manifestWith(tc.peripherals...), cls)
			if err != nil {
				t.Fatalf("NewEndpointTransform: %v", err)
			}
			if got := tr.Name(); got != tc.wantStrat {
				t.Errorf("Name() = %q, want %q", got, tc.wantStrat)
			}
			target := tr.Target()
			if target != tc.wantTarget {
				t.Errorf("Target() = %q, want %q", target, tc.wantTarget)
			}

			doc := adaptFor(t, manifestWith(tc.peripherals...), cls)
			if got := doc["adapt_strategy"]; got != tc.wantStrat {
				t.Errorf("doc adapt_strategy = %v, want %q", got, tc.wantStrat)
			}
			if got := doc["adapt_target"]; got != tc.wantTarget {
				t.Errorf("doc adapt_target = %v, want %q", got, tc.wantTarget)
			}
			if _, err := RequirePolicyFromDoc(doc); err != nil {
				t.Errorf("classified terminal carries no policy stanza: %v", err)
			}
		})
	}
}

// TestNewEndpointTransformRoutesUnknownToTheClassificationQueue covers the one
// class that is deliberately outside the registry's CHECK set. It must reach the
// human queue and must NOT come back holding a whitelist nobody reviewed.
func TestNewEndpointTransformRoutesUnknownToTheClassificationQueue(t *testing.T) {
	// A category absent from peripheralRules casts no vote at all, so a terminal
	// carrying only one of them has zero evidence.
	peripherals := []string{"hologram-projector:SAMPLE-hp-1"}
	cls := classify(t, peripherals...)
	if cls.EndpointClass != ClassUnknown {
		t.Fatalf("fixture classified as %s, want %s", cls.EndpointClass, ClassUnknown)
	}

	tr, err := NewEndpointTransform(manifestWith(peripherals...), cls)
	if err != nil {
		t.Fatalf("NewEndpointTransform must not error on ClassUnknown: %v", err)
	}
	if got := tr.Name(); got != StrategyManualReview {
		t.Errorf("Name() = %q, want %q", got, StrategyManualReview)
	}
	if got := tr.Target(); got != "manual://queue/endpoint-classification" {
		t.Errorf("Target() = %q, want the classification queue", got)
	}

	doc := adaptFor(t, manifestWith(peripherals...), cls)
	if doc["manual_review_required"] != true {
		t.Errorf("manual_review_required = %v, want true", doc["manual_review_required"])
	}
	if note, _ := doc["adapt_note"].(string); note == "" {
		t.Error("adapt_note is empty; the queue operator is told nothing about why this row is sitting here")
	}
	if _, present := doc["policy"]; present {
		t.Error("manual-review document carries a policy stanza; an unreviewed device must not look vetted")
	}
	if _, err := RequirePolicyFromDoc(doc); !errors.Is(err, ErrNoPolicyFragment) {
		t.Errorf("RequirePolicyFromDoc err = %v, want ErrNoPolicyFragment", err)
	}
}

// TestNewEndpointTransformRejectsUnusableInput covers the three ways stage 4 can
// be handed something it must not adapt, plus the empty-strategy fallback. Each
// error carries a code and, where a field is at fault, a JSON Pointer — the
// operator fixes a manifest by field path, not by reading the message twice.
func TestNewEndpointTransformRejectsUnusableInput(t *testing.T) {
	t.Run("nil manifest", func(t *testing.T) {
		_, err := NewEndpointTransform(nil, &Classification{EndpointClass: ClassPrint})
		if got := manifestErr(t, err).Code; got != ErrCodeTransformInput {
			t.Errorf("code = %q, want %q", got, ErrCodeTransformInput)
		}
	})
	t.Run("nil classification", func(t *testing.T) {
		_, err := NewEndpointTransform(manifestWith(printPeripherals...), nil)
		if got := manifestErr(t, err).Code; got != ErrCodeTransformInput {
			t.Errorf("code = %q, want %q", got, ErrCodeTransformInput)
		}
	})
	t.Run("class outside the registry set", func(t *testing.T) {
		_, err := NewEndpointTransform(manifestWith(printPeripherals...), &Classification{
			EndpointClass: "radiology", // plausible, but not in ValidEndpointClasses
			Strategy:      StrategyDirect,
		})
		me := manifestErr(t, err)
		if me.Code != ErrCodeTransformClassless {
			t.Errorf("code = %q, want %q", me.Code, ErrCodeTransformClassless)
		}
		if me.Pointer != "/endpoint_class" {
			t.Errorf("pointer = %q, want /endpoint_class", me.Pointer)
		}
	})
	t.Run("strategy not in the target table", func(t *testing.T) {
		_, err := NewEndpointTransform(manifestWith(printPeripherals...), &Classification{
			EndpointClass: ClassPrint,
			Strategy:      "telepathy",
		})
		me := manifestErr(t, err)
		if me.Code != ErrCodeTransformClassless {
			t.Errorf("code = %q, want %q", me.Code, ErrCodeTransformClassless)
		}
		if me.Pointer != "/adapt_strategy" {
			t.Errorf("pointer = %q, want /adapt_strategy", me.Pointer)
		}
	})
	t.Run("cancelled context aborts before any write", func(t *testing.T) {
		tr, err := NewEndpointTransform(manifestWith(printPeripherals...), classify(t, printPeripherals...))
		if err != nil {
			t.Fatalf("NewEndpointTransform: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := tr.Apply(ctx, map[string]any{}); !errors.Is(err, context.Canceled) {
			t.Errorf("Apply on a cancelled context returned %v, want context.Canceled", err)
		}
	})
	t.Run("empty strategy falls back to the class table", func(t *testing.T) {
		tr, err := NewEndpointTransform(manifestWith(printPeripherals...), &Classification{
			EndpointClass: ClassPrint,
			// Strategy left empty — stage 3 always sets it, but a caller that
			// built the classification by hand may not have.
		})
		if err != nil {
			t.Fatalf("NewEndpointTransform: %v", err)
		}
		if got := tr.Name(); got != StrategyDirect {
			t.Errorf("Name() = %q, want %q derived from the class", got, StrategyDirect)
		}
	})
}

// TestTransformStampsTheThreePolicyFragments pins the payload every classified
// terminal carries downstream: 摄像头开关 / 外设白名单 / 外发 IP 白名单, plus the
// digest the panel uses to diff two registry rows.
func TestTransformStampsTheThreePolicyFragments(t *testing.T) {
	doc := adaptFor(t, manifestWith(selfServicePeripherals...), classify(t, selfServicePeripherals...))
	policy, err := RequirePolicyFromDoc(doc)
	if err != nil {
		t.Fatalf("RequirePolicyFromDoc: %v", err)
	}

	if policy["camera_enabled"] != false {
		t.Errorf("camera_enabled = %v, want false for every class (院规)", policy["camera_enabled"])
	}
	if doc["manual_review_required"] != false {
		t.Errorf("manual_review_required = %v, want false on a classified terminal", doc["manual_review_required"])
	}

	gotAllowlist, ok := ManifestFieldStrings(policy, "peripheral_allowlist")
	if !ok {
		t.Fatalf("policy has no readable peripheral_allowlist: %#v", policy["peripheral_allowlist"])
	}
	// The allowlist defaults to the registered peripherals, sorted, so two runs
	// over the same terminal produce byte-identical manifest_json.
	wantAllowlist := append([]string(nil), selfServicePeripherals...)
	sort.Strings(wantAllowlist)
	if !reflect.DeepEqual(gotAllowlist, wantAllowlist) {
		t.Errorf("peripheral_allowlist = %v, want %v", gotAllowlist, wantAllowlist)
	}

	gotEgress, ok := ManifestFieldStrings(policy, "egress_ip_allowlist")
	if !ok {
		t.Fatalf("policy has no readable egress_ip_allowlist")
	}
	if !reflect.DeepEqual(gotEgress, DefaultEgressIPAllowlist) {
		t.Errorf("egress_ip_allowlist = %v, want the private-only default %v", gotEgress, DefaultEgressIPAllowlist)
	}

	digest, _ := policy["policy_digest"].(string)
	if len(digest) != 16 {
		t.Fatalf("policy_digest = %q, want a 16-hex-char content hash", digest)
	}
	if want := PolicyDigest(policy); digest != want {
		t.Errorf("policy_digest %q disagrees with PolicyDigest(policy) %q", digest, want)
	}
}

// TestCheckupTerminalsCarryTheExportStanza checks the one class-specific field
// stage 4 adds: 查体终端不上传可识别患者信息 travels with the configuration
// instead of living only in a document somebody has to remember to open.
func TestCheckupTerminalsCarryTheExportStanza(t *testing.T) {
	doc := adaptFor(t, manifestWith(checkupPeripherals...), classify(t, checkupPeripherals...))
	stanza, ok := doc["checkup_export_stanza"].(map[string]any)
	if !ok {
		t.Fatalf("checkup document has no checkup_export_stanza: %#v", doc["checkup_export_stanza"])
	}
	if stanza["patient_identifiable_export"] != false || stanza["local_face_image_storage"] != false {
		t.Errorf("export stanza = %#v, want both flags false", stanza)
	}
	if note, _ := stanza["note"].(string); note == "" {
		t.Error("export stanza has no operator-facing note")
	}

	// The stanza is checkup-only: a print terminal has no patient surface, and
	// stamping the claim there would assert something nobody asked for.
	selfDoc := adaptFor(t, manifestWith(selfServicePeripherals...), classify(t, selfServicePeripherals...))
	if _, present := selfDoc["checkup_export_stanza"]; present {
		t.Error("self_service document carries a checkup export stanza")
	}
}

// TestTransformForcesTheCameraOff is the 院规 rule, and the one that has to hold
// even when the manifest argues otherwise. Three ways a camera reaches stage 4
// are covered: present as a peripheral, switched on as camera_enabled, and
// smuggled into an explicit allowlist.
func TestTransformForcesTheCameraOff(t *testing.T) {
	t.Run("camera peripheral is stripped from the allowlist", func(t *testing.T) {
		peripherals := []string{"touchscreen:SAMPLE-t5", "camera:SAMPLE-face-1", "scanner:SAMPLE-barcode-2d"}
		doc := adaptFor(t, manifestWith(peripherals...), classify(t, peripherals...))
		policy, err := RequirePolicyFromDoc(doc)
		if err != nil {
			t.Fatalf("RequirePolicyFromDoc: %v", err)
		}
		if policy["camera_enabled"] != false {
			t.Errorf("camera_enabled = %v, want false", policy["camera_enabled"])
		}
		allowlist, _ := ManifestFieldStrings(policy, "peripheral_allowlist")
		for _, p := range allowlist {
			if categoryOf(p) == CameraCategory {
				t.Errorf("camera %q survived into the peripheral allowlist %v", p, allowlist)
			}
		}
		if note, _ := policy["camera_note"].(string); note == "" {
			t.Error("camera_note is missing; the operator is not told why the camera was dropped")
		}
	})

	t.Run("camera_enabled true in the manifest is overridden", func(t *testing.T) {
		manifest := manifestFrom(map[string]any{
			"peripherals":    []string{"scanner:SAMPLE-barcode-2d"},
			"camera_enabled": true,
		})
		doc := adaptFor(t, manifest, classify(t, "scanner:SAMPLE-barcode-2d"))
		policy, err := RequirePolicyFromDoc(doc)
		if err != nil {
			t.Fatalf("RequirePolicyFromDoc: %v", err)
		}
		if policy["camera_enabled"] != false {
			t.Errorf("camera_enabled = %v, want the manifest's true overridden to false", policy["camera_enabled"])
		}
		if note, _ := policy["camera_note"].(string); note == "" {
			t.Error("overriding camera_enabled left no camera_note behind")
		}
	})

	t.Run("camera in an explicit allowlist is an error, not a silent strip", func(t *testing.T) {
		manifest := manifestFrom(map[string]any{
			"peripherals":          []string{"scanner:SAMPLE-barcode-2d"},
			"peripheral_allowlist": []string{"scanner:SAMPLE-barcode-2d", "camera:SAMPLE-face-1"},
		})
		err := adaptErr(t, manifest, classify(t, "scanner:SAMPLE-barcode-2d"))
		if err == nil {
			t.Fatal("an allowlist naming a camera was accepted")
		}
		me := manifestErr(t, err)
		if me.Code != ErrCodeTransformInput {
			t.Errorf("code = %q, want %q", me.Code, ErrCodeTransformInput)
		}
		if me.Pointer != "/peripheral_allowlist" {
			t.Errorf("pointer = %q, want /peripheral_allowlist", me.Pointer)
		}
	})
}

// TestTransformValidatesEveryEgressCIDR covers the 外发 IP 白名单. A malformed
// segment is rejected rather than dropped: an operator who typed one must not
// discover weeks later that it silently never applied.
func TestTransformValidatesEveryEgressCIDR(t *testing.T) {
	t.Run("malformed CIDR is rejected at its field path", func(t *testing.T) {
		manifest := manifestFrom(map[string]any{
			"peripherals":         []string{"scanner:SAMPLE-barcode-2d"},
			"egress_ip_allowlist": []string{"10.0.0.0/8", "10.20.0.0/33"},
		})
		err := adaptErr(t, manifest, classify(t, "scanner:SAMPLE-barcode-2d"))
		if err == nil {
			t.Fatal("a /33 segment was accepted")
		}
		me := manifestErr(t, err)
		if me.Code != ErrCodeTransformEgress {
			t.Errorf("code = %q, want %q", me.Code, ErrCodeTransformEgress)
		}
		if me.Pointer != "/egress_ip_allowlist" {
			t.Errorf("pointer = %q, want /egress_ip_allowlist", me.Pointer)
		}
	})
	t.Run("a bare host address is not a segment", func(t *testing.T) {
		manifest := manifestFrom(map[string]any{
			"peripherals":         []string{"scanner:SAMPLE-barcode-2d"},
			"egress_ip_allowlist": []string{"10.20.0.7"},
		})
		if err := adaptErr(t, manifest, classify(t, "scanner:SAMPLE-barcode-2d")); err == nil {
			t.Error("a host address without a prefix length was accepted as a segment")
		}
	})
	t.Run("declared segments are accepted and sorted", func(t *testing.T) {
		manifest := manifestFrom(map[string]any{
			"peripherals":         []string{"scanner:SAMPLE-barcode-2d"},
			"egress_ip_allowlist": []string{"10.20.30.0/24", "10.10.0.0/16"},
		})
		doc := adaptFor(t, manifest, classify(t, "scanner:SAMPLE-barcode-2d"))
		policy, err := RequirePolicyFromDoc(doc)
		if err != nil {
			t.Fatalf("RequirePolicyFromDoc: %v", err)
		}
		egress, _ := ManifestFieldStrings(policy, "egress_ip_allowlist")
		want := []string{"10.10.0.0/16", "10.20.30.0/24"}
		if !reflect.DeepEqual(egress, want) {
			t.Errorf("egress_ip_allowlist = %v, want %v", egress, want)
		}
	})
}

// TestTransformApplyDoesNotMutateTheCallersDocument guards the invariant Enroll
// depends on: stage 2 validated that map and res.Manifest is written from it, so
// an in-place sort of a nested slice would put a different manifest in the
// registry than the one that passed validation.
func TestTransformApplyDoesNotMutateTheCallersDocument(t *testing.T) {
	doc := map[string]any{
		"origin":         "enroll-pipeline",
		"endpoint_class": ClassPrint,
		"peripherals":    []any{"printer:SAMPLE-thermal-80mm", "receipt:SAMPLE-r-1"},
		"nested":         map[string]any{"keep": []any{"a", "b"}},
	}
	tr, err := NewEndpointTransform(manifestWith(printPeripherals...), classify(t, printPeripherals...))
	if err != nil {
		t.Fatalf("NewEndpointTransform: %v", err)
	}
	out, err := tr.Apply(context.Background(), doc)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if _, present := doc["policy"]; present {
		t.Error("Apply wrote its policy stanza into the caller's document")
	}
	if _, present := doc["adapt_strategy"]; present {
		t.Error("Apply wrote adapt_strategy into the caller's document")
	}
	if got := doc["peripherals"].([]any); !reflect.DeepEqual(got, []any{"printer:SAMPLE-thermal-80mm", "receipt:SAMPLE-r-1"}) {
		t.Errorf("caller's peripherals were reordered: %v", got)
	}
	if _, present := out["policy"]; !present {
		t.Error("the returned document has no policy stanza")
	}
}
