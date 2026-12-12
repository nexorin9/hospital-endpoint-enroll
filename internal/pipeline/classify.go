package pipeline

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// Stage 3 — 终端分类.
//
// The classifier reads one thing: the peripherals list stage 1 collected. It does
// not look at the operator's --class, and it does not look at the machine's
// hostname. That restraint is deliberate — endpoint_class decides which
// adaptation strategy and which 接入守则 the terminal gets, so it must follow
// from what the hardware actually is, not from what somebody typed on the
// command line.
//
// Two outcomes are deliberately *not* "self_service":
//
//   - No recognised peripheral at all. The terminal may be a brand new model
//     whose peripherals this build has never seen. Guessing self_service would
//     put an unknown device on the bastion with the self-service policy — the
//     most permissive policy in the table — which is the wrong direction to
//     guess in.
//   - Two classes tied on evidence. Either classification could be right and
//     they imply different policy fragments, so the tie is a conflict, not a
//     coin flip.
//
// Both land on ClassUnknown, which stage 4 renders as a manual_review marker
// instead of an adaptation. The enrollment still completes — the operator gets a
// registry row with stages_complete and a "needs manual classification" flag,
// which is a state they can resolve, rather than a failed enroll they cannot.

// Endpoint class values. The four ValidEndpointClasses are the ones
// endpoint_registry's CHECK constraint accepts; ClassUnknown is deliberately
// outside that set and never reaches the registry column.
const (
	ClassSelfService = "self_service"
	ClassCheckup     = "checkup"
	ClassPrint       = "print"
	ClassIoT         = "iot"
	ClassUnknown     = "unknown"
)

// Adaptation strategies (spec §3.4 stage 4: 堡垒机 / 终端管理平台 / 直连).
const (
	StrategyBastion      = "bastion"       // 统一堡垒机：下发配置档、收指令、看审计
	StrategyMDM          = "mdm"           // 终端管理平台：设备侧受管配置
	StrategyDirect       = "direct"        // 直连 SSH/打印服务：配置片段直投
	StrategyManualReview = "manual_review" // 分类证据不足，转人工
)

// ErrCodeClassifyInput is the error code returned when stage 3 is handed a
// manifest it cannot read at all (nil, or peripherals of the wrong type). A
// manifest whose peripherals key is absent is *not* this error — it classifies
// as ClassUnknown, because "no peripherals recorded" is a real, common state
// (a bare terminal with no peripherals) and must not abort an enrollment.
const ErrCodeClassifyInput = "E_CLASSIFY_INPUT"

// peripheralRule maps a peripheral category — the part before ":" in a
// "<category>:<model>" entry — to the classes it is evidence for, and how
// strongly.
//
// Weights are not votes. A self-service kiosk with a receipt printer is still a
// self-service kiosk; a bare thermal printer is a print terminal. Both have
// exactly one printer. What separates them is what else is attached, so a
// printer carries strong-but-not-absolute evidence and the other peripherals
// accumulate against it.
//
// Categories absent from this table are not an error — they simply cast no
// vote, and a terminal whose peripherals are all absent from it classifies as
// ClassUnknown.
//
// The table is a named type rather than an anonymous struct literal so that
// ruleFor can hand a row back to callers without copying it, and so adding a
// column is a compile error at every consumer rather than a silent no-op.
type peripheralRule struct {
	// Category is the peripheral category — the part before ":" in a
	// "<category>:<model>" entry. It is matched exactly; no prefix or fuzzy
	// matching, because "card-reader" and "card-reader-2" being conflated is
	// the kind of near-miss that ends up as a wrong whitelist entry.
	Category string
	// Votes maps class → weight. A category may vote for more than one class
	// (a barcode scanner is mounted on both checkup consoles and self-service
	// kiosks).
	Votes map[string]int
	// PolicyOnly marks categories that carry no class evidence but do carry
	// policy meaning. Camera is one: its presence never decides the class, but
	// stage 4 must react to it (摄像头一律关闭, 人脸数据不上传).
	PolicyOnly bool
	// Note is the hospital-facing justification fragment shown in the panel.
	Note string
}

var peripheralRules = []peripheralRule{
	{Category: "printer", Votes: map[string]int{ClassPrint: 3}, Note: "具备打印机构"},
	{Category: "scanner", Votes: map[string]int{ClassSelfService: 2, ClassCheckup: 1}, Note: "具备条码/二维码扫描"},
	{Category: "card-reader", Votes: map[string]int{ClassSelfService: 2}, Note: "具备身份证/医保卡读卡器"},
	{Category: "display", Votes: map[string]int{ClassSelfService: 1}, Note: "具备人机交互屏"},
	{Category: "touchscreen", Votes: map[string]int{ClassSelfService: 2}, Note: "触屏自助界面"},
	{Category: "card-dispenser", Votes: map[string]int{ClassSelfService: 3}, Note: "具备发卡/出卡机构"},
	{Category: "cashbox", Votes: map[string]int{ClassSelfService: 3}, Note: "具备钱箱"},
	{Category: "receipt", Votes: map[string]int{ClassSelfService: 2}, Note: "具备凭条出口"},
	{Category: "otoscope", Votes: map[string]int{ClassCheckup: 5}, Note: "查体专用采集设备"},
	{Category: "spirometer", Votes: map[string]int{ClassCheckup: 5}, Note: "查体专用采集设备"},
	{Category: "ecg", Votes: map[string]int{ClassCheckup: 5}, Note: "查体专用采集设备"},
	{Category: "lancet", Votes: map[string]int{ClassCheckup: 3}, Note: "查体采血设备"},
	{Category: "sensor", Votes: map[string]int{ClassIoT: 3}, Note: "传感/采集终端"},
	{Category: "relay", Votes: map[string]int{ClassIoT: 3}, Note: "继电器控制终端"},
	{Category: "gateway", Votes: map[string]int{ClassIoT: 4}, Note: "物联网网关"},
	{Category: "camera", PolicyOnly: true, Note: "摄像头：院规要求关闭且不得留存人脸图像"},
}

// The scanner row above votes for two classes because a barcode scanner is
// genuinely ambiguous: a checkup console reads specimen barcodes with it, a
// self-service kiosk reads the patient's queue QR code. It leans self_service
// because a scan kiosk is the far more common of the two, while the checkup-only
// capture devices below outvote it outright — a checkup console carrying an
// otoscope scores 5 against the scanner's 1 and classifies correctly without any
// special-casing.

func ruleFor(category string) (peripheralRule, bool) {
	for _, r := range peripheralRules {
		if r.Category == category {
			return r, true
		}
	}
	return peripheralRule{}, false
}

// strategyForClass is the one place the class→strategy mapping is written.
func strategyForClass(class string) string {
	switch class {
	case ClassSelfService, ClassCheckup:
		return StrategyBastion
	case ClassPrint:
		return StrategyDirect
	case ClassIoT:
		return StrategyMDM
	default:
		return StrategyManualReview
	}
}

// Classify is stage 3 (spec §3.4: Classify(manifest) → endpoint_class + 适配策略).
//
// Confidence is 0–100 and is the top class's share of the total evidence:
//
//	confidence = 100 × top / (top + second)
//
// It reaches 100 only when exactly one class received any evidence. The panel
// renders it as a percentage next to the reason, so an operator can see at a
// glance how much of a guess the classification is — and a low-confidence row is
// the one they should re-check against the physical terminal.
func Classify(manifest *EndpointManifest) (*Classification, error) {
	if manifest == nil {
		return nil, &ManifestError{
			Code:   ErrCodeClassifyInput,
			Detail: "manifest is nil; stage 2 produced nothing to classify",
		}
	}
	// Presence and readability are two different questions, and ManifestFieldStrings
	// answers both with the same `false`. Reading them through it alone would make
	// a peripherals value of the wrong type indistinguishable from an absent one,
	// and both would fall through to "no evidence" — a malformed manifest quietly
	// classified as unknown, with no error for the operator to act on. So presence
	// is read off the map directly, and only then is the value handed to the
	// typed accessor.
	raw, present := manifest.Fields["peripherals"]
	if !present || raw == nil {
		// A terminal genuinely may have no peripherals recorded. That is a real
		// state, not a defect: classify as unknown and let stage 4 render the
		// manual-review marker.
		return classifyPeripherals(nil), nil
	}
	peripherals, readable := ManifestFieldStrings(manifest.Fields, "peripherals")
	if !readable {
		return nil, &ManifestError{
			Code:    ErrCodeClassifyInput,
			Pointer: "/peripherals",
			Detail:  "peripherals must be an array of \"<category>:<model>\" strings",
		}
	}
	return classifyPeripherals(peripherals), nil
}

// classifyPeripherals is the rule engine proper, split out so tests can drive it
// without constructing a whole manifest.
func classifyPeripherals(peripherals []string) *Classification {
	scores := map[string]int{}
	notes := map[string][]string{}
	unknownCats := []string{}

	for _, entry := range peripherals {
		category := entry
		if idx := strings.IndexByte(entry, ':'); idx > 0 {
			category = entry[:idx]
		}
		rule, known := ruleFor(category)
		if !known {
			if _, dup := containsString(unknownCats, category); !dup {
				unknownCats = append(unknownCats, category)
			}
			continue
		}
		if rule.PolicyOnly {
			notes["__policy__"] = append(notes["__policy__"], rule.Note)
			continue
		}
		for class, w := range rule.Votes {
			scores[class] += w
		}
		if rule.Note != "" {
			notes["__signals__"] = append(notes["__signals__"], category+"： "+rule.Note)
		}
	}

	if len(scores) == 0 {
		return unknownClassification(peripherals, unknownCats, notes)
	}

	// Rank deterministically: score descending, then class name ascending. Go map
	// iteration order is randomised, so an explicit tie-break is required or the
	// classification of the same terminal changes between runs.
	ranked := make([]string, 0, len(scores))
	for class := range scores {
		ranked = append(ranked, class)
	}
	sort.Slice(ranked, func(i, j int) bool {
		if scores[ranked[i]] != scores[ranked[j]] {
			return scores[ranked[i]] > scores[ranked[j]]
		}
		return ranked[i] < ranked[j]
	})

	top := ranked[0]
	second := 0
	if len(ranked) > 1 {
		second = scores[ranked[1]]
	}
	if scores[top] == second {
		// A genuine tie. Reporting either winner would be a coin flip, and the
		// two classes carry different policy fragments.
		c := unknownClassification(peripherals, unknownCats, notes)
		c.Reason = fmt.Sprintf("分类证据冲突：%s 得分相同（各 %d 分），转人工确认",
			strings.Join(ranked[:2], " / "), scores[top])
		return c
	}

	confidence := 100
	if total := scores[top] + second; total > 0 {
		confidence = int(float64(scores[top]) / float64(total) * 100)
	}
	strategy := strategyForClass(top)

	reason := fmt.Sprintf("外设证据 %s：%s → %s（置信度 %d%%）",
		strings.Join(signalCategories(peripherals), "、"),
		renderScores(scores, ranked), classLabelZh(top), confidence)
	if len(notes["__signals__"]) > 0 {
		reason += "；命中 " + strings.Join(notes["__signals__"], "、")
	}
	if len(notes["__policy__"]) > 0 {
		reason += "；" + strings.Join(notes["__policy__"], "、")
	}
	if len(unknownCats) > 0 {
		reason += "；未识别外设类别 " + strings.Join(unknownCats, "、") + "（已忽略，不计入证据）"
	}

	return &Classification{
		EndpointClass: top,
		Strategy:      strategy,
		Reason:        reason,
		Confidence:    confidence,
	}
}

func unknownClassification(peripherals []string, unknownCats []string, notes map[string][]string) *Classification {
	reason := "无可用分类证据，转人工确认"
	switch {
	case len(peripherals) == 0:
		reason = "manifest 未登记任何外设，无法判定终端类别，转人工确认"
	case len(unknownCats) == len(peripherals):
		reason = fmt.Sprintf("外设类别 %s 均不在本版分类规则表内，无法判定终端类别，转人工确认",
			strings.Join(unknownCats, "、"))
	case len(unknownCats) > 0:
		reason = fmt.Sprintf("已识别外设不足以判定终端类别，未识别类别 %s，转人工确认",
			strings.Join(unknownCats, "、"))
	}
	if len(notes["__policy__"]) > 0 {
		reason += "；" + strings.Join(notes["__policy__"], "、")
	}
	return &Classification{
		EndpointClass: ClassUnknown,
		Strategy:      StrategyManualReview,
		Reason:        reason,
		Confidence:    0,
	}
}

func renderScores(scores map[string]int, ranked []string) string {
	parts := make([]string, 0, len(ranked))
	for _, class := range ranked {
		parts = append(parts, fmt.Sprintf("%s %d 分", classLabelZh(class), scores[class]))
	}
	return strings.Join(parts, " / ")
}

// signalCategories lists the recognised categories present, in the peripherals'
// own order, for the reason string.
func signalCategories(peripherals []string) []string {
	var out []string
	for _, entry := range peripherals {
		category := entry
		if idx := strings.IndexByte(entry, ':'); idx > 0 {
			category = entry[:idx]
		}
		if _, known := ruleFor(category); known {
			out = append(out, category)
		}
	}
	return out
}

func containsString(list []string, want string) (int, bool) {
	for i, v := range list {
		if v == want {
			return i, true
		}
	}
	return 0, false
}

// classLabelZh is the department-facing name of a class, used in reason strings
// the panel renders. Keeping it next to the constants means a new class cannot
// be added without its Chinese label.
func classLabelZh(class string) string {
	switch class {
	case ClassSelfService:
		return "自助服务终端"
	case ClassCheckup:
		return "查体报告终端"
	case ClassPrint:
		return "打印终端"
	case ClassIoT:
		return "物联网终端"
	case ClassUnknown:
		return "未分类终端"
	default:
		return class
	}
}

// ClassLabelZh is the exported accessor used by the panel and the CLI.
func ClassLabelZh(class string) string { return classLabelZh(class) }

// ClassifyPeripherals exposes the rule engine for the rule-table task that will
// replace the hard-coded table above, and for tests.
func ClassifyPeripherals(peripherals []string) *Classification {
	return classifyPeripherals(peripherals)
}

// ClassificationFromContext is the ctx-aware wrapper stage 3 callers use when
// they want cancellation checked before the rule table runs. Classify has no ctx
// parameter in its signature because the rule engine is pure and cheap; this
// wrapper gives the caller the same cancellation guarantee the other stages
// have without changing that signature.
func ClassificationFromContext(ctx context.Context, manifest *EndpointManifest) (*Classification, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return Classify(manifest)
}
