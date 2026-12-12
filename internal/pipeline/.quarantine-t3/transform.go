// Stage 4 of the 5-stage endpoint enrollment pipeline.
//
// NewEndpointTransform takes the validated manifest plus the (class,
// strategy) pair returned by stage 3 (Classify) and produces a typed
// TransformPlan describing the exact external system call the gateway
// layer (stage 5) will issue. The plan is data, not behaviour: stage 5
// marshals it, ships it to the right client (Bamboo / MDM / direct SSH),
// and records the outcome. Keeping the plan in a structured type lets the
// SSE handler preview it for the operator and lets unit tests pin the
// contract without touching any external system.
//
// The three strategies are closed for the current pipeline:
//
//	bamboo    → TargetSystem=bamboo  Action=create_account
//	mdm       → TargetSystem=mdm     Action=patch_policy
//	direct_ssh→ TargetSystem=sshd    Action=add_sshkey
//
// Each plan's Payload carries a stable set of typed fields (string,
// bool, []string) so the JSON contract the SSE handler and the gateway
// clients see is the same contract the unit tests pin.
package pipeline

import (
	"errors"
	"fmt"
	"strings"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/manifest"
)

// ErrUnsupportedStrategy is returned by NewEndpointTransform when the
// strategy isn't one of the three closed-set values (bamboo / mdm /
// direct_ssh). The wrapped message names the offending strategy so the
// operator can route the ticket back to whoever wired it.
var ErrUnsupportedStrategy = errors.New("pipeline: unsupported strategy")

// ErrTransformInconsistentClass is returned when the (class, strategy)
// pair the caller passes does not match the closed mapping the daemon
// enforces. Example: a self_service manifest arriving with the mdm
// strategy. The daemon refuses rather than silently re-classifying
// because doing so would let a misrouted ticket fall through to the
// wrong external system.
var ErrTransformInconsistentClass = errors.New("pipeline: class/strategy inconsistent")

// TransformPlan is the data envelope the gateway layer (stage 5)
// consumes. TargetSystem names the upstream system the gateway must
// talk to; Action names the verb; Payload is a free-form map of typed
// fields the gateway marshals into the upstream protocol. The struct's
// JSON tags match what the SSE handler and the gateway clients see on
// the wire, so the contract here is also the contract at the network
// boundary.
type TransformPlan struct {
	TargetSystem string         `json:"target_system"`
	Action       string         `json:"action"`
	Payload      map[string]any `json:"payload"`
}

// NewEndpointTransform turns the (manifest, class, strategy) triple from
// the upstream stages into a typed TransformPlan.
//
// Sentinel errors:
//   - ErrUnsupportedStrategy: strategy is not in the closed set
//   - ErrTransformInconsistentClass: (class, strategy) does not match the
//     mapping Classify enforces
//   - manifest.ErrManifestMissingField: a required manifest field for
//     the chosen strategy is empty (e.g. ip_whitelist for mdm, or
//     bastion_account for bamboo)
//
// Any other error propagates as-is so the caller (CLI / SSE handler)
// can decide whether to retry.
func NewEndpointTransform(m manifest.Manifest, class string, strategy AdaptStrategy) (TransformPlan, error) {
	// Closed-set strategy gate. We don't paper over an unknown strategy
	// with a default because the wrong plan would silently route to the
	// wrong external system.
	switch strategy {
	case AdaptBamboo, AdaptMDM, AdaptDirectSSH:
	default:
		return TransformPlan{}, fmt.Errorf(
			"%w: %q (closed set: bamboo, mdm, direct_ssh)",
			ErrUnsupportedStrategy, strategy,
		)
	}

	// Closed-set class / strategy mapping. Mirrors the mapping Classify
	// enforces (see strategyForClass in classify.go). We re-check it
	// here because the function is callable independently of Classify
	// and we want the same refusal in both paths.
	expected := strategyForClass(class)
	if expected != strategy {
		return TransformPlan{}, fmt.Errorf(
			"%w: class=%s strategy=%s (class strategyForClass=%s)",
			ErrTransformInconsistentClass,
			class, strategy, expected,
		)
	}

	switch strategy {
	case AdaptMDM:
		return buildMDMPlan(m, class)
	case AdaptBamboo:
		return buildBambooPlan(m, class)
	case AdaptDirectSSH:
		return buildDirectSSHPlan(m, class)
	}
	// Unreachable thanks to the closed-set gate above; kept so the
	// compiler doesn't complain about the missing return.
	return TransformPlan{}, fmt.Errorf("%w: %q", ErrUnsupportedStrategy, strategy)
}

// buildMDMPlan assembles the patch_policy payload for the MDM-mediated
// path. Required manifest fields: ip_whitelist (must be non-empty),
// mdm_ref (policy_id), and a derivable device_id (bastion_ref, or
// asset_no extracted from the OS field). The peripherals list is
// consulted for "camera_disabled"; we surface the absence in the
// payload rather than refusing the call so the operator can decide
// whether to ship a non-compliant device.
func buildMDMPlan(m manifest.Manifest, class string) (TransformPlan, error) {
	if len(m.IPWhitelist) == 0 {
		return TransformPlan{}, fmt.Errorf(
			"%w: ip_whitelist (required for mdm patch_policy)",
			manifest.ErrManifestMissingField,
		)
	}
	if m.MDMRef == "" {
		return TransformPlan{}, fmt.Errorf(
			"%w: mdm_ref (required for mdm patch_policy)",
			manifest.ErrManifestMissingField,
		)
	}
	deviceID := deviceIDFromManifest(m)
	if deviceID == "" {
		return TransformPlan{}, fmt.Errorf(
			"%w: device_id (derived from bastion_ref or os)",
			manifest.ErrManifestMissingField,
		)
	}

	// Copy the whitelist so a later caller mutating m.IPWhitelist
	// cannot corrupt the plan's contract.
	wlCopy := make([]string, len(m.IPWhitelist))
	copy(wlCopy, m.IPWhitelist)

	return TransformPlan{
		TargetSystem: "mdm",
		Action:       "patch_policy",
		Payload: map[string]any{
			"policy_id":       m.MDMRef,
			"device_id":       deviceID,
			"camera_disabled": hasAny(m.Peripherals, "camera_disabled"),
			"ip_whitelist":    wlCopy,
		},
	}, nil
}

// buildBambooPlan assembles the create_account payload for the bastion
// host path. Required manifest field: bastion_account (account_name).
// access_window and audit_to_syslog are class-aware defaults so the
// operator only has to override them in a small number of edge cases
// (e.g. an off-hours department with shifted office hours).
func buildBambooPlan(m manifest.Manifest, class string) (TransformPlan, error) {
	if m.BastionAccount == "" {
		return TransformPlan{}, fmt.Errorf(
			"%w: bastion_account (required for bamboo create_account)",
			manifest.ErrManifestMissingField,
		)
	}

	return TransformPlan{
		TargetSystem: "bamboo",
		Action:       "create_account",
		Payload: map[string]any{
			"account_name":    m.BastionAccount,
			"access_window":   accessWindowForClass(class),
			"audit_to_syslog": auditToSyslogForClass(class),
		},
	}, nil
}

// buildDirectSSHPlan assembles the add_sshkey payload for the direct
// SSH path. Required manifest field: bastion_ref (used to derive the
// public key in development; production would carry an explicit
// public_key field). The class-aware forced_command keeps the SSH
// key from running arbitrary things on the device; combined with the
// bastion's audit_to_syslog, this gives the operator a one-shot
// recovery path that leaves a trace and never opens an interactive
// shell.
func buildDirectSSHPlan(m manifest.Manifest, class string) (TransformPlan, error) {
	publicKey := publicKeyFromManifest(m)
	if publicKey == "" {
		return TransformPlan{}, fmt.Errorf(
			"%w: public_key (derived from bastion_ref)",
			manifest.ErrManifestMissingField,
		)
	}

	return TransformPlan{
		TargetSystem: "sshd",
		Action:       "add_sshkey",
		Payload: map[string]any{
			"public_key":     publicKey,
			"forced_command": forcedCommandForClass(class),
		},
	}, nil
}

// accessWindowForClass returns the canonical operating window for the
// bastion account. Print and checkup devices are reachable 24×7 because
// printers and exam-station backends run during off-hours; the operator
// can override via manifest if a department's hours are non-standard.
// The string format is "HH:MM-HH:MM" to match what the Bamboo HTTP
// gateway client expects.
func accessWindowForClass(class string) string {
	switch class {
	case "print", "checkup":
		return "00:00-24:00"
	default:
		// self_service and iot default to office hours. 医院核心业务
		// 在 8–18 点；下班后通过 MDM 收紧 + 直接 SSH 排障，避免被
		// 自助机被无关人员交互。
		return "08:00-18:00"
	}
}

// auditToSyslogForClass returns true when the daemon should pipe the
// bastion session logs into the hospital's central syslog. The default
// is true: hospital-grade audit policy expects every interactive
// bastion session to be logged centrally. A future "no_audit" class
// (kiosk demo mode) would return false; today the closed set is 4
// classes, all of which require audit.
func auditToSyslogForClass(class string) bool {
	_ = class
	return true
}

// forcedCommandForClass returns the bounded command the SSH key is
// allowed to run. We deliberately don't allow an interactive shell:
// direct_ssh is reserved for one-shot recovery (read-only diagnosis,
// journal dump, config reload), never an interactive session. The
// forced_command is class-aware so the operator's diagnosis bundle
// matches the device's peripheral set.
func forcedCommandForClass(class string) string {
	switch class {
	case "self_service":
		return "/usr/local/bin/svc-diag --class=self_service --read-only"
	case "checkup":
		return "/usr/local/bin/svc-diag --class=checkup --read-only"
	case "print":
		return "/usr/local/bin/svc-diag --class=print --read-only"
	case "iot":
		return "/usr/local/bin/svc-diag --class=iot --read-only"
	default:
		return "/usr/local/bin/svc-diag --read-only"
	}
}

// deviceIDFromManifest picks the most stable identifier we can derive
// from the manifest. BastionRef is preferred because it is the
// identifier the bastion host uses; falling back to the OS field keeps
// development seed scripts (which often leave BastionRef empty) usable.
func deviceIDFromManifest(m manifest.Manifest) string {
	if m.BastionRef != "" {
		return m.BastionRef
	}
	if m.OS == "" {
		return ""
	}
	parts := strings.SplitN(m.OS, ":", 3)
	if len(parts) < 2 {
		return ""
	}
	// parts[0]=serial, parts[1]=asset, parts[2]=label. We use the
	// asset_no as the device_id because that is what the MDM gateway
	// client expects.
	return parts[1]
}

// publicKeyFromManifest reuses bastion_ref as the SSH public key source
// in development. In production the bastion host would send an explicit
// public_key field; for now, the (bastion_ref → key) mapping keeps the
// pipeline deterministic and testable. The returned string is a
// placeholder ed25519-format key, not a real cryptographic key — the
// gateway client is responsible for substituting the real key before
// shipping the add_sshkey request.
func publicKeyFromManifest(m manifest.Manifest) string {
	if m.BastionRef == "" {
		return ""
	}
	account := m.BastionAccount
	if account == "" {
		account = "enroll"
	}
	return "ssh-ed25519 " + m.BastionRef + " " + account + "@hospital-endpoint-enroll"
}
