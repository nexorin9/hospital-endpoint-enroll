package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"strings"
)

// Stage 4 — 适配策略选择与策略片段生成.
//
// Stage 3 answered "what kind of terminal is this". Stage 4 answers "which
// system takes its configuration, and what does that system have to be told".
//
// The three targets, and why each one is what it is:
//
//   - 堡垒机 (bastion): 自助服务终端与查体报告终端。Both sit in a ward where an
//     information-tech administrator can reach them, both need an audited way to
//     push a configuration change, and 查体终端 additionally must not be able to
//     export anything identifying a patient — that is a 接入守则 line, so it is
//     stamped into the policy fragment here rather than left to a document.
//   - 直连 (direct): 打印终端。A print terminal's whole configuration surface is
//     the spool profile and the paper width; it has no interactive session for a
//     bastion to manage. Configuration goes direct.
//   - 终端管理平台 (mdm): 物联网终端。A door-contact sensor or a two-channel relay
//     has no shell and no operator. Its configuration is device-side and
//     constrained, which is what the MDM device group is for.
//
// A terminal classified unknown gets no target at all. It is routed to a
// classification queue with manual_review_required set, and no policy fragment is
// stamped — an unreviewed device carrying a whitelist that looks vetted is worse
// than one carrying nothing.

// Transform error codes.
const (
	ErrCodeTransformInput     = "E_TRANSFORM_INPUT"
	ErrCodeTransformEgress    = "E_EGRESS_ALLOWLIST_INVALID"
	ErrCodeTransformClassless = "E_TRANSFORM_NO_CLASS"
)

// strategyTargets maps an adaptation strategy to the symbolic reference written
// into adapt_target. They are deliberately symbolic URI schemes, not
// vendor hostnames: the gateway task resolves them against the configured
// bastion / MDM base URLs, so a manifest row stays readable and no real address
// is baked into the registry.
var strategyTargets = map[string]string{
	StrategyBastion:      "bastion://profile/",
	StrategyMDM:          "mdm://device-group/",
	StrategyDirect:       "direct://config/",
	StrategyManualReview: "manual://queue/endpoint-classification",
}

// DefaultEgressIPAllowlist is what stage 4 stamps when the manifest carries no
// egress list of its own: the private ranges only.
//
// A hospital terminal has no reason to reach the public internet. Anything
// outside RFC1918 has to be justified by putting the specific CIDR in the
// manifest — the 医保前置机段 and the LIS 段 are the two that normally appear.
// defaulting the other way (allow nothing) would mean every enrollment without a
// configured segment silently loses access to the HIS it needs, which is a
// failure the ward notices within a minute; defaulting to private-only keeps
// enrollment working and still blocks the case that matters.
var DefaultEgressIPAllowlist = []string{
	"10.0.0.0/8",
	"172.16.0.0/12",
	"192.168.0.0/16",
}

// CameraCategory is the peripheral category that trips the camera policy. A
// terminal carrying one is classified on its other peripherals and then has the
// camera forced off.
const CameraCategory = "camera"

// endpointTransform is the concrete Transform for every class. It is one struct
// rather than four because the per-class differences are three short strings and
// one extra stanza; four near-identical types would be four places for the
// camera rule to be forgotten.
type endpointTransform struct {
	strategy string
	class    string
	// manifest carries the parsed fields so Apply can read policy fragments the
	// operator pre-populated rather than re-deriving them.
	manifest *EndpointManifest
}

// Name identifies the strategy in the status stream and the registry.
func (t *endpointTransform) Name() string { return t.strategy }

// Target is the symbolic destination this transform writes to.
func (t *endpointTransform) Target() string {
	base, ok := strategyTargets[t.strategy]
	if !ok {
		return ""
	}
	if t.strategy == StrategyManualReview {
		return base
	}
	return base + t.class
}

// NewEndpointTransform is stage 4 (spec §3.4: NewEndpointTransform(manifest, class)).
//
// It returns an error for a manifest or classification the caller should never
// have produced — nil, or a class outside ValidEndpointClasses. It does *not*
// return an error for ClassUnknown: an unclassifiable terminal is a real hospital
// state, and routing it to the manual queue is the correct handling, not a
// failure.
func NewEndpointTransform(manifest *EndpointManifest, class *Classification) (Transform, error) {
	if manifest == nil {
		return nil, &ManifestError{
			Code:   ErrCodeTransformInput,
			Detail: "manifest is nil; stage 2 produced nothing to adapt",
		}
	}
	if class == nil {
		return nil, &ManifestError{
			Code:   ErrCodeTransformInput,
			Detail: "classification is nil; stage 3 produced nothing to adapt",
		}
	}
	if class.EndpointClass == ClassUnknown {
		return &endpointTransform{strategy: StrategyManualReview, class: ClassUnknown, manifest: manifest}, nil
	}
	if err := ValidateEndpointClass(class.EndpointClass); err != nil {
		return nil, &ManifestError{
			Code:    ErrCodeTransformClassless,
			Pointer: "/endpoint_class",
			Detail:  "classification carries a class outside the registry's allowed set",
			Err:     err,
		}
	}
	strategy := class.Strategy
	if strategy == "" {
		strategy = strategyForClass(class.EndpointClass)
	}
	if _, ok := strategyTargets[strategy]; !ok {
		return nil, &ManifestError{
			Code:    ErrCodeTransformClassless,
			Pointer: "/adapt_strategy",
			Detail:  fmt.Sprintf("unknown adaptation strategy %q", strategy),
		}
	}
	return &endpointTransform{strategy: strategy, class: class.EndpointClass, manifest: manifest}, nil
}

// Apply rewrites fields into the adapted document.
//
// It returns a new document and never mutates the argument: Enroll passes the
// same map that stage 2 validated and stage 3 read, and a mutation here would
// make res.Manifest differ from what was validated without anything recording it.
func (t *endpointTransform) Apply(ctx context.Context, fields map[string]any) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	doc := deepCopyDoc(fields)
	if doc == nil {
		return nil, &ManifestError{
			Code:   ErrCodeTransformInput,
			Detail: "document is nil; nothing to adapt",
		}
	}

	doc["adapt_strategy"] = t.strategy
	doc["adapt_target"] = t.Target()

	if t.strategy == StrategyManualReview {
		// Deliberately no policy fragment. The classification queue needs to see
		// what the hardware actually is, not a whitelist somebody generated from
		// a guess.
		doc["manual_review_required"] = true
		doc["adapt_note"] = "分类证据不足，未生成策略片段；请在分类队列中人工确认 endpoint_class 后重新接入"
		return doc, nil
	}

	policy, err := t.buildPolicy()
	if err != nil {
		return nil, err
	}
	doc["policy"] = policy
	doc["manual_review_required"] = false

	if t.class == ClassCheckup {
		// spec §4 接入守则: 查体终端不上传可识别患者信息。Stamped into the
		// document so it travels with the configuration to the bastion instead of
		// living only in a PDF somebody has to remember to read.
		doc["checkup_export_stanza"] = map[string]any{
			"patient_identifiable_export": false,
			"local_face_image_storage":    false,
			"note":                        "查体报告终端：人脸数据未脱敏不上传、查体终端不外发可识别患者信息",
		}
	}
	return doc, nil
}

// buildPolicy produces the three-fragment policy stanza every classified terminal
// carries: 摄像头开关 / 外设白名单 / 外发 IP 白名单.
func (t *endpointTransform) buildPolicy() (map[string]any, error) {
	peripherals, _ := ManifestFieldStrings(t.manifest.Fields, "peripherals")

	// 摄像头开关 — 院规: 全部四类终端一律关闭, 人脸图像不得留存。
	cameraEnabled := false
	cameraForcedOff := false
	if v, ok := ManifestFieldBool(t.manifest.Fields, "camera_enabled"); ok && v {
		cameraForcedOff = true
	}
	hasCamera := false
	for _, p := range peripherals {
		if categoryOf(p) == CameraCategory {
			hasCamera = true
			break
		}
	}

	// 外设白名单 — 缺省为已登记外设，摄像头条目一律剔除。
	allowlist, ok := ManifestFieldStrings(t.manifest.Fields, "peripheral_allowlist")
	if !ok || len(allowlist) == 0 {
		allowlist = make([]string, 0, len(peripherals))
		for _, p := range peripherals {
			if categoryOf(p) == CameraCategory {
				continue
			}
			allowlist = append(allowlist, p)
		}
	} else {
		for _, p := range allowlist {
			if categoryOf(p) == CameraCategory {
				return nil, &ManifestError{
					Code:    ErrCodeTransformInput,
					Pointer: "/peripheral_allowlist",
					Detail:  fmt.Sprintf("外设白名单包含摄像头条目 %q，院规要求摄像头关闭且不得进入白名单", p),
				}
			}
		}
	}
	sort.Strings(allowlist)

	// 外发 IP 白名单 — 缺省私网段；manifest 自带时逐条校验 CIDR。
	egress, ok := ManifestFieldStrings(t.manifest.Fields, "egress_ip_allowlist")
	if !ok || len(egress) == 0 {
		egress = append([]string(nil), DefaultEgressIPAllowlist...)
	} else {
		for _, c := range egress {
			if _, err := netip.ParsePrefix(strings.TrimSpace(c)); err != nil {
				// A malformed CIDR is rejected rather than dropped: an operator who
				// typed a segment must not discover weeks later that it silently
				// never applied.
				return nil, &ManifestError{
					Code:    ErrCodeTransformEgress,
					Pointer: "/egress_ip_allowlist",
					Detail:  fmt.Sprintf("%q 不是合法的 CIDR 网段", c),
					Err:     err,
				}
			}
		}
		sort.Strings(egress)
	}

	policy := map[string]any{
		"camera_enabled":       cameraEnabled,
		"peripheral_allowlist": toAnySlice(allowlist),
		"egress_ip_allowlist":  toAnySlice(egress),
	}
	if cameraForcedOff || hasCamera {
		policy["camera_note"] = "院规：摄像头关闭、人脸图像不在终端侧留存或外发"
	}
	policy["policy_digest"] = policyDigest(policy)
	return policy, nil
}

// policyDigest is a short content hash of the policy stanza. The panel shows it
// so two registry rows can be compared at a glance, and the bastion delivery
// path uses it to tell "configuration unchanged" from "configuration changed but
// the version still moved" without diffing the whole manifest.
func policyDigest(policy map[string]any) string {
	// Digest the policy without the digest itself.
	clone := make(map[string]any, len(policy))
	for k, v := range policy {
		if k == "policy_digest" {
			continue
		}
		clone[k] = v
	}
	s, err := marshalCanonical(clone)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:16]
}

// PolicyDigest exposes the digest of a produced policy stanza for tests and for
// the panel's configuration-diff view.
func PolicyDigest(policy map[string]any) string { return policyDigest(policy) }

func categoryOf(entry string) string {
	if idx := strings.IndexByte(entry, ':'); idx > 0 {
		return entry[:idx]
	}
	return entry
}

func toAnySlice(in []string) []any {
	out := make([]any, 0, len(in))
	for _, v := range in {
		out = append(out, v)
	}
	return out
}

// deepCopyDoc copies a JSON document so a caller can mutate the result freely.
// Shallow map copies are not enough: peripherals and the allowlists are nested
// slices, and a transform that sorted one of them in place would reorder the
// manifest stage 2 already validated — which would make manifest_json differ
// between two runs that did the same thing.
func deepCopyDoc(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = deepCopyValue(v)
	}
	return out
}

func deepCopyValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		return deepCopyDoc(t)
	case []any:
		out := make([]any, len(t))
		for i, e := range t {
			out[i] = deepCopyValue(e)
		}
		return out
	case []string:
		out := make([]string, len(t))
		copy(out, t)
		return out
	default:
		return v
	}
}

// PolicyFromDoc extracts the policy stanza from an adapted document. It exists
// so the panel, the CLI and the tests read the same three keys instead of each
// re-deriving them from a raw map.
func PolicyFromDoc(doc map[string]any) (map[string]any, bool) {
	raw, ok := doc["policy"]
	if !ok {
		return nil, false
	}
	policy, ok := raw.(map[string]any)
	return policy, ok
}

// ErrNoPolicyFragment is returned by callers that require an adapted document
// and received a manual-review one.
var ErrNoPolicyFragment = errors.New("pipeline: document has no policy fragment (manual review required)")

// RequirePolicyFromDoc returns the policy stanza or ErrNoPolicyFragment.
func RequirePolicyFromDoc(doc map[string]any) (map[string]any, error) {
	policy, ok := PolicyFromDoc(doc)
	if !ok {
		return nil, ErrNoPolicyFragment
	}
	return policy, nil
}
