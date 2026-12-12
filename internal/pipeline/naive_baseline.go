package pipeline

import (
	"context"
	"database/sql"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configversion"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
)

// naive_baseline.go — T26：朴素基线对照。
//
// 这个模块存在的理由不是「写个玩具实现」，而是给产品价值一个可复核的量化口径：
// 把同一批接入用例分别交给「朴素路径」（一律 pass）和「本产品路径」（校验版本、
// 状态跃迁与院规）各跑一遍，统计朴素路径放行了多少本产品会拦下的用例。这个差值
// 就是守卫逻辑拦住的真实风险量，而不是靠形容词描述的「更安全」。
//
// 用例字段是三个独立开关而不是一个总开关：现场失败往往只坏一项（例如版本对、
// 状态也对，但院规要求人工确认却没弹窗），拆开才能看出哪一类校验在兜底。

// Case 是一个接入用例。Input 是给人看的描述（序列号/场景标签），三个 OK 开关
// 分别表示版本校验、状态跃迁校验、院规校验是否通过。
type Case struct {
	ID           string
	Input        string
	VersionOK    bool
	TransitionOK bool
	PolicyOK     bool
}

// NaiveEnroll 是朴素基线：不做任何校验，一律放行。
//
// 它故意不读 Case 的任何字段——这正是基线的定义。把它写复杂了，对照就失去
// 意义：高风险数字会变成「我们的比较器写得有多严」的度量，而不是产品的度量。
func NaiveEnroll(c Case) string {
	return "pass"
}

// GuardedEnroll 是本产品的守卫路径判定。
//
// 分流规则：
//   - 版本不兼容 / 状态跃迁非法 → "reject"（硬失败，必须重来）；
//   - 仅院规未满足（如 require_ack 未确认） → "manual"（转人工复核）；
//   - 三项全通过 → "pass"。
//
// 多项同时失败时 "reject" 优先于 "manual"：硬失败的原因更根本，先修它。
func GuardedEnroll(c Case) string {
	switch {
	case !c.VersionOK, !c.TransitionOK:
		return "reject"
	case !c.PolicyOK:
		return "manual"
	default:
		return "pass"
	}
}

// CompareBaseline 生成朴素路径 vs 守卫路径的 Markdown 对照表，并返回高风险
// 误放行数量：朴素路径 pass 但守卫路径 reject/manual 的用例数。
//
// 表格列顺序固定为 ID / Input / Naive / Guarded / Risk，便于粘贴进评审材料
// 后逐行核对；最后一行是总数与高风险数，避免读者自己去数。
func CompareBaseline(cases []Case) (report string, highRisk int) {
	var b strings.Builder
	b.WriteString("| ID | Input | Naive | Guarded | Risk |\n")
	b.WriteString("| --- | --- | --- | --- | --- |\n")
	for _, c := range cases {
		naive := NaiveEnroll(c)
		guarded := GuardedEnroll(c)
		risk := "-"
		if naive == "pass" && guarded != "pass" {
			highRisk++
			risk = "HIGH"
		}
		id := c.ID
		if id == "" {
			id = "(no-id)"
		}
		input := strings.ReplaceAll(c.Input, "|", `\|`)
		input = strings.ReplaceAll(input, "\n", " ")
		b.WriteString(fmt.Sprintf("| %s | %s | %s | %s | %s |\n", id, input, naive, guarded, risk))
	}
	b.WriteString(fmt.Sprintf("\nTotal: %d cases, high-risk naive passes: %d\n", len(cases), highRisk))
	return b.String(), highRisk
}

// =====================================================================
// T26 对照实验：24 条固定用例、逐条判定、CSV/Markdown 报告一键重生成
// =====================================================================

// BaselineCase 是一条固定用例。三个 OK 开关的含义与 Case 一致，其余字段是
// 驱动真实守卫函数所需的输入。
type BaselineCase struct {
	ID                  string
	Input               string
	VersionOK           bool
	TransitionOK        bool
	PolicyOK            bool
	Category            string   // version / transition / policy / normal
	RequiresV           string   // manifest 声称的 config schema 版本
	FromState           string   // 当前状态（跃迁起点）
	ToState             string   // 目标状态（跃迁终点）
	EndpointClass       string   // 运维填报的终端类别
	Peripherals         []string // 外设证据
	PeripheralAllowlist []string // 外设白名单（院规守卫关注摄像头）
	EgressAllowlist     []string // 外发 IP 白名单（院规守卫校验 CIDR）
	CameraEnabled       bool
	WantVerdict         string // 产品路径预期判定，测试断言用
}

// asCase 把固定用例投影成朴素/守卫判定函数共用的 Case 接口。
func (c BaselineCase) asCase() Case {
	return Case{
		ID: c.ID, Input: c.Input,
		VersionOK: c.VersionOK, TransitionOK: c.TransitionOK, PolicyOK: c.PolicyOK,
	}
}

// baselineGateVersion 是产品守卫的最低 schema 版本。它取自
// configversion.DefaultSchemaVersion（本 daemon 构建时对应的版本）。
const baselineGateVersion = configversion.DefaultSchemaVersion

// evaluateVersion 调用真实版本守卫：三段式版本 + 不低于门限 + build 支持该 schema。
func evaluateVersion(c BaselineCase) bool {
	if err := ValidateRequiresV(c.RequiresV); err != nil {
		return false
	}
	below, err := configversion.IsBelowVersion(c.RequiresV, baselineGateVersion)
	if err != nil || below {
		return false
	}
	for _, v := range SupportedSchemaVersions() {
		if v == c.RequiresV {
			return true
		}
	}
	return false
}

// evaluateTransition 调用真实状态机矩阵判断 from→to 是否合法。
func evaluateTransition(c BaselineCase) bool {
	return state.CanTransition(state.EndpointState(c.FromState), state.EndpointState(c.ToState))
}

// evaluatePolicy 调用真实分类 + 适配守卫：院规违规（摄像头进白名单、非法 CIDR）
// 会报错，证据不足/冲突转到 manual review，两者都记为「未通过院规守卫」。
func evaluatePolicy(c BaselineCase) bool {
	fields := map[string]any{"peripherals": toAnySlice(c.Peripherals)}
	if c.CameraEnabled {
		fields["camera_enabled"] = true
	}
	if len(c.PeripheralAllowlist) > 0 {
		fields["peripheral_allowlist"] = toAnySlice(c.PeripheralAllowlist)
	}
	if len(c.EgressAllowlist) > 0 {
		fields["egress_ip_allowlist"] = toAnySlice(c.EgressAllowlist)
	}
	m := &EndpointManifest{Fields: fields, RequiresV: c.RequiresV}
	class, err := Classify(m)
	if err != nil {
		return false
	}
	tr, err := NewEndpointTransform(m, class)
	if err != nil {
		return false
	}
	doc, err := tr.Apply(context.Background(), map[string]any{"endpoint_class": c.EndpointClass})
	if err != nil {
		return false
	}
	if manual, _ := doc["manual_review_required"].(bool); manual {
		return false
	}
	return true
}

// normalPeripherals 是一组能通过院规守卫的普通自助终端外设证据。
func normalPeripherals() []string {
	return []string{"scanner:S-barcode", "card-reader:C-ic"}
}

// baselineCaseSeeds 是 24 条固定用例的输入。6 版本不兼容 + 6 非法跃迁 +
// 6 院规违规 + 6 正常接入；判定开关由真实守卫函数填充，而非手写布尔值。
func baselineCaseSeeds() []BaselineCase {
	normal := normalPeripherals()
	return []BaselineCase{
		// --- 6 条版本不兼容 ---
		{ID: "V01", Input: "requires_v=0.9.0 低于门限", Category: "version", RequiresV: "0.9.0", Peripherals: normal, WantVerdict: "reject"},
		{ID: "V02", Input: "requires_v=1.3.0 低于门限", Category: "version", RequiresV: "1.3.0", Peripherals: normal, WantVerdict: "reject"},
		{ID: "V03", Input: "requires_v=2.0.0 无对应 schema", Category: "version", RequiresV: "2.0.0", Peripherals: normal, WantVerdict: "reject"},
		{ID: "V04", Input: "requires_v=1.0 非三段式", Category: "version", RequiresV: "1.0", Peripherals: normal, WantVerdict: "reject"},
		{ID: "V05", Input: "requires_v=abc 非数字", Category: "version", RequiresV: "abc", Peripherals: normal, WantVerdict: "reject"},
		{ID: "V06", Input: "requires_v 为空", Category: "version", RequiresV: "", Peripherals: normal, WantVerdict: "reject"},

		// --- 6 条非法/合法跃迁 ---
		{ID: "T01", Input: "pending→disconnected 非法跃迁", Category: "transition", RequiresV: "1.4.0", FromState: "pending", ToState: "disconnected", Peripherals: normal, WantVerdict: "reject"},
		{ID: "T02", Input: "disconnected→connected 非法跃迁", Category: "transition", RequiresV: "1.4.0", FromState: "disconnected", ToState: "connected", Peripherals: normal, WantVerdict: "reject"},
		{ID: "T03", Input: "disabled→connected 非法复活", Category: "transition", RequiresV: "1.4.0", FromState: "disabled", ToState: "connected", Peripherals: normal, WantVerdict: "reject"},
		{ID: "T04", Input: "pending→checking 非法跃迁", Category: "transition", RequiresV: "1.4.0", FromState: "pending", ToState: "checking", Peripherals: normal, WantVerdict: "reject"},
		{ID: "T05", Input: "connected→connected 自环无操作", Category: "transition", RequiresV: "1.4.0", FromState: "connected", ToState: "connected", Peripherals: normal, WantVerdict: "pass"},
		{ID: "T06", Input: "connected→checking 合法超时", Category: "transition", RequiresV: "1.4.0", FromState: "connected", ToState: "checking", Peripherals: normal, WantVerdict: "pass"},

		// --- 6 条院规违规 ---
		{ID: "P01", Input: "外设白名单含摄像头", Category: "policy", RequiresV: "1.4.0", Peripherals: normal, PeripheralAllowlist: []string{"camera:C-face"}, WantVerdict: "manual"},
		{ID: "P02", Input: "外发白名单含非法 CIDR", Category: "policy", RequiresV: "1.4.0", Peripherals: normal, EgressAllowlist: []string{"999.1.1.1/33"}, WantVerdict: "manual"},
		{ID: "P03", Input: "外设类别全部未识别", Category: "policy", RequiresV: "1.4.0", Peripherals: []string{"mystery:device"}, WantVerdict: "manual"},
		{ID: "P04", Input: "未登记任何外设", Category: "policy", RequiresV: "1.4.0", Peripherals: []string{}, WantVerdict: "manual"},
		{ID: "P05", Input: "打印/物联网证据平票", Category: "policy", RequiresV: "1.4.0", Peripherals: []string{"printer:P-80mm", "sensor:S-temp"}, WantVerdict: "manual"},
		{ID: "P06", Input: "显式开启摄像头且入白名单", Category: "policy", RequiresV: "1.4.0", Peripherals: normal, CameraEnabled: true, PeripheralAllowlist: []string{"camera:C-face"}, WantVerdict: "manual"},

		// --- 6 条正常接入 ---
		{ID: "N01", Input: "自助终端 扫码+读卡", Category: "normal", RequiresV: "1.4.0", Peripherals: normal, WantVerdict: "pass"},
		{ID: "N02", Input: "查体终端 耳镜", Category: "normal", RequiresV: "1.4.0", Peripherals: []string{"otoscope:O-1"}, WantVerdict: "pass"},
		{ID: "N03", Input: "打印终端 打印机", Category: "normal", RequiresV: "1.4.0", Peripherals: []string{"printer:P-80mm"}, WantVerdict: "pass"},
		{ID: "N04", Input: "物联网终端 网关", Category: "normal", RequiresV: "1.4.0", Peripherals: []string{"gateway:G-1"}, WantVerdict: "pass"},
		{ID: "N05", Input: "自助终端 触屏", Category: "normal", RequiresV: "1.4.0", Peripherals: []string{"touchscreen:T-1"}, WantVerdict: "pass"},
		{ID: "N06", Input: "查体终端 肺活量计", Category: "normal", RequiresV: "1.4.0", Peripherals: []string{"spirometer:S-1"}, WantVerdict: "pass"},
	}
}

// BaselineCases 返回 24 条固定用例（每次重建，避免调用方修改后互相污染）。
func BaselineCases() []BaselineCase {
	cases := baselineCaseSeeds()
	for i := range cases {
		c := &cases[i]
		if c.FromState == "" {
			c.FromState = string(state.StatePending)
		}
		if c.ToState == "" {
			c.ToState = string(state.StatePending)
		}
		if c.EndpointClass == "" {
			c.EndpointClass = ClassSelfService
		}
		c.VersionOK = evaluateVersion(*c)
		c.TransitionOK = evaluateTransition(*c)
		c.PolicyOK = evaluatePolicy(*c)
	}
	return cases
}

// NaiveRegister 是朴素注册路径的真实落地：直接 INSERT 注册表，不校验 requires_v、
// 不跑状态机、不写配置事件链、不做院规守卫。这正是对照实验要量化的「基线」。
func NaiveRegister(ctx context.Context, db *sql.DB, c BaselineCase) error {
	id := EndpointIdFromFingerprint(c.ID, c.ID, "naive-ops")
	_, err := db.ExecContext(ctx, `INSERT INTO endpoint_registry
		(endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
		 endpoint_config_version, config_schema_version, current_state,
		 bastion_account, bastion_ref, mdm_ref)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, c.ID, c.ID, c.EndpointClass, `{"source":"naive_baseline"}`,
		1, c.RequiresV, c.ToState, "naive-ops", "pending://bastion", "pending://mdm")
	return err
}

// ComparisonRow 是一条用例的双路径判定结果。
type ComparisonRow struct {
	Case           BaselineCase
	NaiveVerdict   string
	ProductVerdict string
	NaiveReason    string
	ProductReason  string
	Difference     bool
	HighRisk       bool // 朴素放行但产品拦截/转人工
}

func productReason(c BaselineCase) string {
	var reasons []string
	if !c.VersionOK {
		reasons = append(reasons, "版本守卫拒绝："+c.Input)
	}
	if !c.TransitionOK {
		reasons = append(reasons, "状态机拒绝："+c.FromState+"→"+c.ToState)
	}
	if !c.PolicyOK {
		reasons = append(reasons, "院规守卫未通过："+c.Input)
	}
	if len(reasons) == 0 {
		return "三项守卫全部通过，正常接入"
	}
	return strings.Join(reasons, "；")
}

// RunBaselineComparison 对同一组用例分别跑朴素路径与产品路径，并把朴素路径的
// 直接 INSERT 真正落到 db（验证它确实会写下这些行）。
func RunBaselineComparison(ctx context.Context, db *sql.DB) ([]ComparisonRow, error) {
	if db == nil {
		return nil, fmt.Errorf("baseline: db is nil")
	}
	rows := make([]ComparisonRow, 0, 24)
	for _, c := range BaselineCases() {
		naive := NaiveEnroll(c.asCase())
		product := GuardedEnroll(c.asCase())
		reason := "朴素路径直接 INSERT 注册表，无版本/状态/院规守卫"
		if err := NaiveRegister(ctx, db, c); err != nil {
			reason += fmt.Sprintf("（INSERT 失败：%v）", err)
		}
		rows = append(rows, ComparisonRow{
			Case: c, NaiveVerdict: naive, ProductVerdict: product,
			NaiveReason: reason, ProductReason: productReason(c),
			Difference: naive != product,
			HighRisk:   naive == "pass" && product != "pass",
		})
	}
	return rows, nil
}

// GenerateBaselineReport 返回 CSV 文本与 Markdown 报告。
// CSV 固定 24 行数据 + 1 行表头，列含 baseline_verdict / product_verdict / difference。
// Markdown 给出差异总数、高风险误放行数，并展开前 3 条典型差异。
func GenerateBaselineReport(rows []ComparisonRow) (csvText, md string) {
	var cbuf strings.Builder
	cw := csv.NewWriter(&cbuf)
	_ = cw.Write([]string{"case_id", "name", "category", "baseline_verdict", "product_verdict",
		"difference", "high_risk", "baseline_reason", "product_reason"})
	for _, r := range rows {
		diff := "no"
		if r.Difference {
			diff = "yes"
		}
		high := "no"
		if r.HighRisk {
			high = "yes"
		}
		_ = cw.Write([]string{r.Case.ID, r.Case.Input, r.Case.Category,
			r.NaiveVerdict, r.ProductVerdict, diff, high, r.NaiveReason, r.ProductReason})
	}
	cw.Flush()

	diffs, highRisk := 0, 0
	byCat := map[string]int{}
	for _, r := range rows {
		if r.Difference {
			diffs++
		}
		if r.HighRisk {
			highRisk++
			byCat[r.Case.Category]++
		}
	}

	var b strings.Builder
	b.WriteString("# 朴素基线 vs 产品路径 —— 对照实验报告\n\n")
	b.WriteString("同一组 24 条固定用例分别交给两条路径：朴素路径直接 INSERT 注册表，")
	b.WriteString("不校验 requires_v、不跑状态机、不写配置事件链、不做院规守卫；产品路径")
	b.WriteString("调用真实的版本守卫、状态机矩阵与分类/适配院规守卫。\n\n")
	fmt.Fprintf(&b, "- 用例总数：**%d**（版本不兼容 6 / 非法跃迁 6 / 院规违规 6 / 正常接入 6）\n", len(rows))
	fmt.Fprintf(&b, "- 判定差异总数：**%d**（朴素与产品判定不一致）\n", diffs)
	fmt.Fprintf(&b, "- 高风险误放行数：**%d**（朴素放行但产品拒绝或转人工）\n", highRisk)
	cats := make([]string, 0, len(byCat))
	for k := range byCat {
		cats = append(cats, k)
	}
	sort.Strings(cats)
	if len(cats) > 0 {
		b.WriteString("- 高风险按类别分布：")
		for i, k := range cats {
			if i > 0 {
				b.WriteString("、")
			}
			fmt.Fprintf(&b, "%s %d", k, byCat[k])
		}
		b.WriteString("\n")
	}
	b.WriteString("\n## 逐条判定\n\n")
	b.WriteString("| case_id | 场景 | 类别 | baseline_verdict | product_verdict | difference | high_risk |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- |\n")
	for _, r := range rows {
		diff, high := "-", "-"
		if r.Difference {
			diff = "YES"
		}
		if r.HighRisk {
			high = "YES"
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s |\n",
			r.Case.ID, strings.ReplaceAll(r.Case.Input, "|", `\|`), r.Case.Category,
			r.NaiveVerdict, r.ProductVerdict, diff, high)
	}

	shown := 0
	for _, r := range rows {
		if !r.HighRisk || shown >= 3 {
			continue
		}
		shown++
		fmt.Fprintf(&b, "\n### 典型差异 %d：%s（%s）\n\n", shown, r.Case.ID, r.Case.Category)
		fmt.Fprintf(&b, "- 场景：%s\n", r.Case.Input)
		fmt.Fprintf(&b, "- 朴素判定：**%s** —— %s\n", r.NaiveVerdict, r.NaiveReason)
		fmt.Fprintf(&b, "- 产品判定：**%s** —— %s\n", r.ProductVerdict, r.ProductReason)
		b.WriteString("- 风险：朴素路径会把这条记录直接写进注册表，而产品路径会在写库前拦下或转人工。\n")
	}
	return cbuf.String(), b.String()
}

// WriteBaselineReports 把 CSV 与 Markdown 报告写入 dir，返回两个文件路径。
func WriteBaselineReports(dir string, rows []ComparisonRow) (mdPath, csvPath string, err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", "", fmt.Errorf("baseline: mkdir %s: %w", dir, err)
	}
	csvText, md := GenerateBaselineReport(rows)
	csvPath = filepath.Join(dir, "baseline_compare.csv")
	mdPath = filepath.Join(dir, "baseline_compare.md")
	if err := os.WriteFile(csvPath, []byte(csvText), 0o644); err != nil {
		return "", "", fmt.Errorf("baseline: write csv: %w", err)
	}
	if err := os.WriteFile(mdPath, []byte(md), 0o644); err != nil {
		return "", "", fmt.Errorf("baseline: write md: %w", err)
	}
	return mdPath, csvPath, nil
}
