package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// Stage labels streamed to the panel's SSE consumer (spec §4 触发 A). These are
// the machine-facing identifiers and they line up 1:1 with spec §3.4's stage
// table; the operator-facing copy the panel renders is:
//
//	reading_fingerprint  → 已读到指纹
//	manifest_inferred    → 已解析 manifest
//	classified           → 已分类
//	transformed          → 已连通堡垒机
//	registered           → 已写注册
//
// Stage 4's copy is 已连通堡垒机 rather than a literal "已适配": by the time the
// adapter strategy has been chosen the operator has already been told the
// terminal is reachable through the bastion, and the two together are what spec
// §4's 接入守则 dialog is gated on. The machine label stays `transformed`
// because the stage itself is NewEndpointTransform.
const (
	StatusReadingFingerprint = "reading_fingerprint"
	StatusManifestInferred   = "manifest_inferred"
	StatusClassified         = "classified"
	StatusTransformed        = "transformed"
	StatusRegistered         = "registered"
)

// StatusLabels maps each stage label to the copy spec §4 shows on screen.
var StatusLabels = map[string]string{
	StatusReadingFingerprint: "已读到指纹",
	StatusManifestInferred:   "已解析 manifest",
	StatusClassified:         "已分类",
	StatusTransformed:        "已连通堡垒机",
	StatusRegistered:         "已写注册",
}

// EnrollRequest is the operator's input for panel 触发 A: the four values the
// panel form collects, plus an optional explicit requires_v.
type EnrollRequest struct {
	SerialNo       string // 序列号, from the terminal label
	AssetNo        string // 资产编号, from the hospital asset ledger
	BastionAccount string // 堡垒机账号, the ops account this endpoint is onboarded under
	EndpointClass  string // self_service / checkup / print / iot
	RequiresV      string // optional; empty ⇒ opts.Requires ⇒ DefaultRequiresV
}

// EnrollOptions carries process-wide settings for one enrollment.
type EnrollOptions struct {
	// Requires is the fallback config schema version when EnrollRequest leaves
	// RequiresV empty. Empty means DefaultRequiresV.
	Requires string
	// StatusFn is called twice per stage — once on entry and once on exit — so
	// the panel's SSE stream shows movement through a stage that takes seconds
	// rather than appearing to hang. ok=true means the stage completed; ok=false
	// means it failed or was deferred, and detail says which.
	//
	// Returning an error from StatusFn aborts the enrollment. That is the
	// intended use: an operator closing the browser tab should not leave a
	// half-registered endpoint behind.
	StatusFn func(step string, ok bool, detail string) error
}

// EnrollResult is what landed. It is returned even on the deferred-stage path,
// so the CLI can report which parts of the pipeline did not run.
type EnrollResult struct {
	EndpointID     string
	ConfigVersion  int
	State          string
	EndpointClass  string
	RequiresV      string
	Fingerprint    *Fingerprint
	Manifest       map[string]any
	DeferredStages []string
}

// ErrEnrollmentInput is the base for the pre-flight validation failures — bad or
// missing operator input. It is returned before any database work, so a
// mistyped serial number cannot leave a partial registration behind.
var ErrEnrollmentInput = errors.New("pipeline: invalid enrollment input")

// ErrInventoryStage is returned when stage 1 cannot resolve the terminal. It
// wraps the InventoryReader's own error (ErrInventoryDeviceNotFound or
// ErrInventoryUnreadable) so callers can still branch with errors.Is.
var ErrInventoryStage = errors.New("pipeline: stage 1 (fingerprint) failed")

// Enroll drives the 5 段接入流水线 of spec §3.4 for one terminal.
//
// Call contract:
//   - Nothing is written until stage 1 has resolved a fingerprint. A terminal
//     that is not in the inventory never reaches the registry.
//   - Stages 2–4 are real. A failure in any of them — a schema violation, a
//     peripherals field of the wrong type, a class outside the registry's set,
//     a malformed egress CIDR — aborts before stage 5, because every one of them
//     means the manifest that would be written would say something false.
//     The ErrStageNotImplemented branch in deferStage remains for a stage that
//     a later task adds but cannot yet reach a target for (the bastion write):
//     that sentinel means "this part did not run", which is recorded in
//     DeferredStages and carried on from, as opposed to "this part ran and
//     failed".
//   - The manifest written by stage 5 carries stages_complete=false while any
//     stage is deferred, so a row in the registry never implies a parse or an
//     adaptation that did not happen.
//
// Who decides endpoint_class: stage 3 reads the hardware, the operator declares
// what they think they are plugging in, and the two are recorded side by side.
// The registry column keeps the operator's declared value — it is the only one
// the CHECK constraint accepts, and ClassUnknown is deliberately outside that
// set. The classifier's verdict lands in classified_class, and when the two
// disagree the document is flagged class_conflict so the ward resolves it
// against the physical terminal instead of the enrolment silently picking a
// winner. Stage 4 adapts on the hardware evidence either way, because the
// peripherals are what the adapter has to work with.
//
// The zero EnrollResult is returned on every error path.
func Enroll(ctx context.Context, req EnrollRequest, opts EnrollOptions, store *storage.Store) (EnrollResult, error) {
	var res EnrollResult

	if store == nil {
		return res, errors.New("pipeline: Enroll: store is nil")
	}
	req.SerialNo = strings.TrimSpace(req.SerialNo)
	req.AssetNo = strings.TrimSpace(req.AssetNo)
	req.BastionAccount = strings.TrimSpace(req.BastionAccount)
	req.EndpointClass = strings.TrimSpace(req.EndpointClass)

	// Pre-flight: everything that can be checked without touching the database
	// is checked here, so a malformed request never half-writes.
	for _, f := range []struct{ name, val string }{
		{"serial_no", req.SerialNo},
		{"asset_no", req.AssetNo},
		{"bastion_account", req.BastionAccount},
	} {
		if f.val == "" {
			return res, fmt.Errorf("%w: %s is required", ErrEnrollmentInput, f.name)
		}
	}
	if err := ValidateEndpointClass(req.EndpointClass); err != nil {
		return res, fmt.Errorf("%w: %v", ErrEnrollmentInput, err)
	}
	requiresV, err := ResolveRequiresV(req.RequiresV, opts.Requires)
	if err != nil {
		return res, fmt.Errorf("%w: %v", ErrEnrollmentInput, err)
	}

	// --- stage 1: 读终端指纹 -------------------------------------------
	if err := report(opts, StatusReadingFingerprint, true, stageEnterDetail); err != nil {
		return res, err
	}
	fp, err := ReadInventory(ctx, req.SerialNo, req.AssetNo, nil)
	if err != nil {
		_ = report(opts, StatusReadingFingerprint, false, err.Error())
		return res, fmt.Errorf("%w: %w", ErrInventoryStage, err)
	}
	if err := report(opts, StatusReadingFingerprint, true,
		fmt.Sprintf("已读到指纹 os=%s cpu=%s 外设=%d 件", fp.OS, fp.CPU, len(fp.Peripherals))); err != nil {
		return res, err
	}
	res.Fingerprint = fp

	endpointID := EndpointIdFromFingerprint(req.SerialNo, req.AssetNo, req.BastionAccount)

	// Stages 2–4 share one shape: run the stage, and if the only thing that came
	// back is ErrStageNotImplemented, record it and carry on. Any other error
	// aborts — see the call contract above.
	//
	// conclude is evaluated after run() succeeds so it can quote what the stage
	// actually decided (requires_v, endpoint_class, adapt_target) rather than a
	// fixed "ok". Stage 1 and stage 5 both report their outcome this way; a
	// transcript reading "[2/5] 已解析 manifest ok" while stage 1 shows the actual
	// peripherals would make stages 2–4 the only ones an operator cannot read back.
	deferStage := func(step string, conclude func() string, run func() error) error {
		if err := report(opts, step, true, stageEnterDetail); err != nil {
			return err
		}
		runErr := run()
		if runErr == nil {
			return report(opts, step, true, conclude())
		}
		if !errors.Is(runErr, ErrStageNotImplemented) {
			_ = report(opts, step, false, runErr.Error())
			return runErr
		}
		res.DeferredStages = append(res.DeferredStages, step)
		return report(opts, step, false, runErr.Error())
	}

	// --- stage 2: 解析 manifest ------------------------------------------
	var inferred *EndpointManifest
	if err := deferStage(StatusManifestInferred, func() string {
		if inferred == nil {
			return "ok"
		}
		return fmt.Sprintf("已解析 manifest requires_v=%s 字段 %d 项", inferred.RequiresV, len(inferred.Fields))
	}, func() error {
		m, err := InferEndpointManifest(ctx, FingerprintDoc(fp), requiresV)
		inferred = m
		return err
	}); err != nil {
		return res, err
	}

	// --- stage 3: 分类 ----------------------------------------------------
	var classified *Classification
	if err := deferStage(StatusClassified, func() string {
		if classified == nil {
			return "ok"
		}
		return fmt.Sprintf("已分类 endpoint_class=%s 适配策略=%s 置信度=%d%%",
			classified.EndpointClass, classified.Strategy, classified.Confidence)
	}, func() error {
		c, err := Classify(inferred)
		classified = c
		return err
	}); err != nil {
		return res, err
	}

	// --- stage 4: 适配策略 ------------------------------------------------
	var transform Transform
	if err := deferStage(StatusTransformed, func() string {
		if transform == nil {
			return "ok"
		}
		return fmt.Sprintf("已选定适配策略 %s adapt_target=%s", transform.Name(), transform.Target())
	}, func() error {
		t, err := NewEndpointTransform(inferred, classified)
		transform = t
		return err
	}); err != nil {
		return res, err
	}

	// The manifest document handed to stage 5. endpoint_class is the operator's
	// declared value — the only one the registry's CHECK constraint accepts —
	// and stage 3's hardware-derived verdict is recorded next to it rather than
	// overwriting it.
	doc := map[string]any{
		"origin":          "enroll-pipeline",
		"endpoint_class":  req.EndpointClass,
		"requires_v":      requiresV,
		"stages_complete": len(res.DeferredStages) == 0,
		"generated_at":    fp.CollectedAt.UTC().Format(time.RFC3339),
	}
	if len(res.DeferredStages) > 0 {
		doc["deferred_stages"] = res.DeferredStages
	}
	if inferred != nil {
		for k, v := range inferred.Fields {
			doc[k] = v
		}
		doc["requires_v"] = inferred.RequiresV
	}
	if classified != nil {
		// classified_class, never endpoint_class: ClassUnknown is outside
		// ValidEndpointClasses by design, and writing it into the document would
		// propagate a value the registry rejects and the schema never declared.
		doc["classified_class"] = classified.EndpointClass
		doc["classify_reason"] = classified.Reason
		doc["classify_confidence"] = classified.Confidence
		doc["adapt_strategy"] = classified.Strategy
		if classified.EndpointClass != req.EndpointClass {
			// Both values are legitimate answers to different questions — what the
			// operator is plugging in, and what the machine actually is. The ward
			// resolves it; the enrolment does not guess.
			doc["class_conflict"] = true
			doc["class_conflict_note"] = fmt.Sprintf(
				"运维填报 %s、外设证据判定 %s，按外设证据适配，待科室人工核对实物",
				classLabelZh(req.EndpointClass), classLabelZh(classified.EndpointClass))
			doc["manual_review_required"] = true
		}
	}
	if transform != nil {
		adapted, err := transform.Apply(ctx, doc)
		if err != nil {
			_ = report(opts, StatusTransformed, false, err.Error())
			return res, fmt.Errorf("pipeline: Enroll: stage 4 apply: %w", err)
		}
		if adapted != nil {
			// Apply may set manual_review_required itself (unknown class). Preserve
			// a conflict flag raised above rather than letting a successful adapt
			// clear it.
			_, conflicted := doc["class_conflict"]
			doc = adapted
			if conflicted {
				doc["class_conflict"] = true
			}
			doc["stages_complete"] = len(res.DeferredStages) == 0
		}
	}
	res.Manifest = doc
	res.EndpointClass = req.EndpointClass
	res.RequiresV = requiresV

	// --- stage 5: 写注册 --------------------------------------------------
	if err := report(opts, StatusRegistered, true, stageEnterDetail); err != nil {
		return res, err
	}
	version, err := WriteEndpointManifest(ctx, store, endpointID, fp, doc, InitialConfigVersion, WriteOptions{
		SerialNo:       req.SerialNo,
		AssetNo:        req.AssetNo,
		EndpointClass:  req.EndpointClass,
		BastionAccount: req.BastionAccount,
		RequiresV:      requiresV,
		// BastionRef / MDMRef left empty ⇒ BastionRefPending / MDMRefPending.
		// CurrentState and Operator left empty ⇒ InitialState / InitialOperator.
	})
	if err != nil {
		_ = report(opts, StatusRegistered, false, err.Error())
		return res, err
	}

	res.EndpointID = endpointID
	res.ConfigVersion = version
	res.State = InitialState
	if err := report(opts, StatusRegistered, true,
		fmt.Sprintf("已写注册 endpoint_id=%s endpoint_config_version=%d", endpointID, version)); err != nil {
		return res, err
	}
	return res, nil
}

// stageEnterDetail is the detail passed on a stage's entry callback. It is
// deliberately identical for all five stages: the consumer already knows which
// stage from the step argument, and a stage-specific entry message would only
// create a second string to keep in sync with StatusLabels.
const stageEnterDetail = "开始"

// report forwards one status callback, wrapping a callback error so the caller
// can tell "the operator's connection died" from "the stage failed".
func report(opts EnrollOptions, step string, ok bool, detail string) error {
	if opts.StatusFn == nil {
		return nil
	}
	if err := opts.StatusFn(step, ok, detail); err != nil {
		return fmt.Errorf("pipeline: Enroll: status callback failed at %s: %w", step, err)
	}
	return nil
}
