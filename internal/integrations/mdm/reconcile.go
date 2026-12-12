package mdm

import (
	"context"
	"sort"
	"strconv"
	"strings"
)

// Difference kinds produced by Reconcile.
const (
	DiffPlatformExtra = "platform_extra" // platform has an endpoint local does not know
	DiffLocalMissing  = "local_missing"  // local expects an endpoint the platform lacks
	DiffRefDrift      = "ref_drift"      // platform status disagrees with local expectation
	DiffPolicyBehind  = "policy_behind"  // platform policy version lags the target
)

// TargetPolicyVersion is the policy version every device should be on. It is
// a var (not const) so a deployment or a test can change the baseline without
// recompiling the reconciler.
var TargetPolicyVersion = "2.1.0"

// Difference is one reconciler finding. Detail is operator-facing text.
type Difference struct {
	EndpointID string
	Kind       string
	Detail     string
}

// Reconcile compares the platform device list against a local expectation
// map. Each local value is "this endpoint is expected to be active/enabled".
// The returned slice is sorted by (Kind, EndpointID) for deterministic output.
func Reconcile(_ context.Context, devices []Device, local map[string]bool) ([]Difference, error) {
	targetParts := parseVersion(TargetPolicyVersion)
	diffs := make([]Difference, 0)
	platform := make(map[string]Device, len(devices))

	for _, device := range devices {
		id := strings.TrimSpace(device.EndpointID)
		if id == "" {
			continue
		}
		platform[id] = device
		expectedActive, known := local[id]
		if !known {
			diffs = append(diffs, Difference{
				EndpointID: id,
				Kind:       DiffPlatformExtra,
				Detail:     "platform has endpoint not present in local registry",
			})
			continue
		}
		// A device counts as active unless the platform explicitly marks it
		// disabled or unknown.
		platformActive := device.MDMStatus != "disabled" && device.MDMStatus != "unknown"
		if platformActive != expectedActive {
			diffs = append(diffs, Difference{
				EndpointID: id,
				Kind:       DiffRefDrift,
				Detail:     "platform status=" + device.MDMStatus + " expected_active=" + strconv.FormatBool(expectedActive),
			})
		}
		if parts := parseVersion(device.PolicyVersion); parts != [3]int{} && compareVersion(parts, targetParts) < 0 {
			diffs = append(diffs, Difference{
				EndpointID: id,
				Kind:       DiffPolicyBehind,
				Detail:     "policy_version=" + device.PolicyVersion + " target=" + TargetPolicyVersion,
			})
		}
	}

	for id := range local {
		if _, present := platform[strings.TrimSpace(id)]; !present {
			diffs = append(diffs, Difference{
				EndpointID: id,
				Kind:       DiffLocalMissing,
				Detail:     "local expects endpoint but platform does not list it",
			})
		}
	}

	sort.Slice(diffs, func(i, j int) bool {
		if diffs[i].Kind != diffs[j].Kind {
			return diffs[i].Kind < diffs[j].Kind
		}
		return diffs[i].EndpointID < diffs[j].EndpointID
	})
	return diffs, nil
}

// parseVersion parses a numeric "major.minor.patch" prefix. An unparseable
// version yields the zero value, which callers treat as "unknown, skip".
func parseVersion(v string) [3]int {
	var out [3]int
	v = strings.TrimSpace(v)
	if i := strings.IndexAny(v, "-+"); i >= 0 {
		v = v[:i]
	}
	parts := strings.Split(v, ".")
	if len(parts) != 3 {
		return out
	}
	for i := 0; i < 3; i++ {
		n, err := strconv.Atoi(parts[i])
		if err != nil || n < 0 {
			return [3]int{}
		}
		out[i] = n
	}
	return out
}

func compareVersion(a, b [3]int) int {
	for i := 0; i < 3; i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}
