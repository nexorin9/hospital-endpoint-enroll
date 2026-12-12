// Stage 3 of the 5-stage endpoint enrollment pipeline.
//
// Classify reconciles the manifest's declared endpoint_class with the
// peripheral-derived class and selects the adaptation strategy the
// downstream stages (transform, write, gateway) will follow. The
// peripheral-derived class is the source of truth: a self_service
// kiosk exposing face_camera hardware is a misconfigured manifest, not
// a self-service device, and we refuse to advance it rather than let
// the pipeline silently follow the declared class.
package pipeline

import (
	"errors"
	"fmt"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/manifest"
)

// ErrUnrecognizedManifest is returned by Classify when the manifest
// cannot be reconciled with the hardware peripherals it claims to
// expose. The wrapped message always carries both sides of the
// disagreement (declared class, peripheral-derived class, peripheral
// list) so the operator can route the ticket to either the bastion
// host author or the device prep team without re-running the daemon.
var ErrUnrecognizedManifest = errors.New("pipeline: unrecognized manifest")

// AdaptStrategy is the downstream adaptation path a classified
// endpoint will follow. The set is closed for the current pipeline:
//
//   - AdaptBamboo: bastion host direct path (self_service and IoT).
//   - AdaptMDM:    MDM-mediated path with stricter device policy
//     (checkup and print).
//   - AdaptDirectSSH: reserved for the future operator-driven direct
//     SSH troubleshooting path. Classify does not assign it today; it
//     is exposed as a constant so the type is closed and so operator
//     dashboards can render the value if an upstream tool ever
//     surfaces it.
type AdaptStrategy string

const (
	// AdaptBamboo is the bastion host direct path.
	AdaptBamboo AdaptStrategy = "bamboo"
	// AdaptMDM is the MDM-mediated path with stricter device policy.
	AdaptMDM AdaptStrategy = "mdm"
	// AdaptDirectSSH is reserved for future operator-driven direct SSH.
	AdaptDirectSSH AdaptStrategy = "direct_ssh"
)

// Classify reconciles manifest.EndpointClass with the
// peripheral-derived class and returns the (endpoint_class,
// adaptation strategy) pair that the downstream stages consume.
//
// Returns ErrUnrecognizedManifest (errors.Is testable) when:
//   - manifest.EndpointClass is empty
//   - the peripherals do not let any of the 4 classes be inferred
//     (current rule set is exhaustive, so this is reserved as a
//     safety net for future peripheral types)
//   - manifest.EndpointClass disagrees with the peripheral inference
//
// Strategy mapping (closed set):
//
//	self_service → bamboo  (堡垒机直连)
//	checkup      → mdm     (策略收紧：人脸识别 / 指纹设备走 MDM)
//	print        → mdm     (策略收紧：纯打印设备走 MDM)
//	iot          → bamboo  (默认堡垒机)
func Classify(m manifest.Manifest) (string, AdaptStrategy, error) {
	if m.EndpointClass == "" {
		return "", "", fmt.Errorf(
			"%w: manifest endpoint_class is empty",
			ErrUnrecognizedManifest,
		)
	}

	inferred, ok := inferClassFromPeripherals(m.Peripherals)
	if !ok {
		return "", "", fmt.Errorf(
			"%w: cannot infer class from peripherals=%v",
			ErrUnrecognizedManifest, m.Peripherals,
		)
	}
	if inferred != m.EndpointClass {
		return "", "", fmt.Errorf(
			"%w: manifest=%s peripherals-imply=%s (peripherals=%v)",
			ErrUnrecognizedManifest,
			m.EndpointClass, inferred, m.Peripherals,
		)
	}
	return inferred, strategyForClass(inferred), nil
}

// inferClassFromPeripherals derives the expected endpoint_class from
// the peripheral list. The rule order matters: face_camera wins over
// card_reader+screen, which wins over printer-only. A self_service
// kiosk exposing face_camera hardware is a misconfigured manifest,
// not a self-service device, and the priority order ensures the
// stricter class is reported first.
//
// Returns ok=false when no rule matches. With the current rule set
// the fallback ("else → iot") always matches, so ok=false is reserved
// as a safety net for future peripheral types that fall outside the
// 4-class taxonomy.
func inferClassFromPeripherals(peripherals []string) (string, bool) {
	hasFace := hasAny(peripherals, "face_camera")
	hasCard := hasAny(peripherals, "card_reader")
	hasUserScreen := hasAny(peripherals, "screen", "wide_screen", "touch_screen")
	hasPrinter := hasAny(peripherals, "thermal_printer", "label_printer")

	switch {
	case hasFace:
		// 人脸识别外设 → checkup. Always wins; a self_service kiosk
		// with face_camera hardware is a checkup device whose manifest
		// declared the wrong class, not a self-service device.
		return "checkup", true
	case hasCard && hasUserScreen:
		// card_reader + 用户可见屏幕 → 自助机 (典型：挂号 / 自助缴费)。
		// wide_screen / touch_screen / screen 都算「用户可见屏幕」;
		// lcd_small 这种状态屏不算。
		return "self_service", true
	case hasPrinter && !hasUserScreen:
		// 仅有打印机（含 thermal_printer / label_printer）且无用户屏
		// → print。print 设备没有交互面，策略需要更紧。
		return "print", true
	default:
		// 其余（含 ble_bridge、barcode_reader 这类无屏幕外设）→ iot。
		// 这一档也吸收"有 card_reader 但无屏幕"和"有 printer 但有
		// 屏幕"等组合，避免流程静默走默认路径。
		return "iot", true
	}
}

// strategyForClass returns the adaptation strategy for a class. The
// strategy is closed for the current pipeline: self_service and iot
// use bamboo, checkup and print use mdm. AdaptDirectSSH is reserved
// for future operator-driven direct SSH and is never returned here.
func strategyForClass(class string) AdaptStrategy {
	switch class {
	case "self_service":
		return AdaptBamboo
	case "checkup":
		return AdaptMDM
	case "print":
		return AdaptMDM
	case "iot":
		return AdaptBamboo
	default:
		// Defensive: Classify validates the class via inferClass
		// before reaching here, so this branch is unreachable in
		// normal flow. Returning bamboo keeps the system safe by
		// default if a future change ever bypasses the reconciliation.
		return AdaptBamboo
	}
}

// hasAny reports whether peripherals contains any of the wanted
// peripheral names. The wanted list is short (≤3 entries) so a linear
// scan is faster and clearer than building a set.
func hasAny(peripherals []string, want ...string) bool {
	for _, p := range peripherals {
		for _, w := range want {
			if p == w {
				return true
			}
		}
	}
	return false
}
