// Package policy 实现院规守卫规则 DSL (T24)。
//
// 院规不是硬编码 if，而是 rules/hospital_policy.yaml 中的规则：每条由
// 「触发条件（字段路径 + 操作符 + 值）+ 动作（allow/deny/require_ack）+ 院内可读理由」
// 组成。Guard 在接入第 4 段与配置提交前统一裁决：
//
//   - deny        直接拒绝，理由为院内可读文案（不是错误码堆栈）
//   - require_ack 放行但强制人工确认，主 agent 写 manual_review 并阻断自动生效
//   - allow       放行
//
// 多条规则同时命中时按严重度取最高：deny > require_ack > allow；同级别按文件
// 顺序取第一条。规则文件版本 policy_version 随 config_event 落盘，加载旧版文件
// 即可回滚（ParsePolicy / LoadPolicy）。
//
// 规则文件以 JSON 语法（YAML 1.2 合法子集）书写并保留 .yaml 扩展名：本构建离线，
// go.sum 里 gopkg.in/yaml.v3 只有 go.mod 哈希、模块缓存无该包，无法引入；加载器
// 剥离 '#' 整行注释后走 encoding/json，零外部依赖。
package policy

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

// 动作与优先级。
const (
	ActionAllow      = "allow"
	ActionDeny       = "deny"
	ActionRequireAck = "require_ack"
)

// 裁决原因码（与 pipeline 的 ReasonCode* 分属不同包，互不冲突）。
const (
	PolicyCodeDefault = "POLICY_DEFAULT"
	PolicyCodeMatched = "POLICY_RULE"
)

// PolicyCondition 是单条条件：对字段取值为 field，按 op 与 value 比较。
type PolicyCondition struct {
	Field string `json:"field"`
	Op    string `json:"op"`
	Value any    `json:"value"`
}

// PolicyRule 是一条院规。When 中条件全部满足才算命中。
type PolicyRule struct {
	ID          string            `json:"id"`
	Category    string            `json:"category"`
	Description string            `json:"description"`
	When        []PolicyCondition `json:"when"`
	Action      string            `json:"action"`
	Reason      string            `json:"reason"`
}

// PolicyDocument 是完整院规文件。
type PolicyDocument struct {
	PolicyVersion  string      `json:"policy_version"`
	DefaultAction  string      `json:"default_action"`
	DefaultReason  string      `json:"default_reason"`
	HospitalCIDRs  []string    `json:"hospital_cidrs"`
	MedicareCIDRs  []string    `json:"medicare_cidrs"`
	Rules          []PolicyRule `json:"rules"`
}

// PolicyDecision 是 Guard 的裁决结果。Reason 始终是可直接展示给科室的中文文案。
type PolicyDecision struct {
	Action         string   `json:"action"`          // allow / deny / require_ack
	Reason         string   `json:"reason"`          // 院内可读理由
	RuleID         string   `json:"rule_id"`         // 命中规则 id；兜底时为空
	Code           string   `json:"code"`            // POLICY_RULE / POLICY_DEFAULT
	PolicyVersion  string   `json:"policy_version"`  // 规则文件版本，随 config_event 落盘
	MatchedRuleIDs []string `json:"matched_rule_ids"` // 全部命中规则，便于审计
}

// ---------------------------------------------------------------------------
// 加载
// ---------------------------------------------------------------------------

func stripYAMLComments(data []byte) []byte {
	lines := strings.Split(string(data), "\n")
	out := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		out = append(out, line)
	}
	return []byte(strings.Join(out, "\n"))
}

// ParsePolicy 从字节解析规则文件，供版本回滚/测试直接切换版本使用。
func ParsePolicy(raw []byte) (*PolicyDocument, error) {
	var d PolicyDocument
	if err := json.Unmarshal(stripYAMLComments(raw), &d); err != nil {
		return nil, fmt.Errorf("policy: parse rules: %w", err)
	}
	if err := d.validate(); err != nil {
		return nil, fmt.Errorf("policy: invalid rules: %w", err)
	}
	return &d, nil
}

// LoadPolicy 从 path 加载规则文件。
func LoadPolicy(path string) (*PolicyDocument, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("policy: read rules %s: %w", path, err)
	}
	return ParsePolicy(raw)
}

func (d *PolicyDocument) validate() error {
	if strings.TrimSpace(d.PolicyVersion) == "" {
		return fmt.Errorf("policy_version is empty")
	}
	if len(d.Rules) == 0 {
		return fmt.Errorf("rules is empty")
	}
	validAction := map[string]bool{ActionAllow: true, ActionDeny: true, ActionRequireAck: true}
	if d.DefaultAction != "" && !validAction[d.DefaultAction] {
		return fmt.Errorf("invalid default_action %q", d.DefaultAction)
	}
	seen := map[string]bool{}
	for _, r := range d.Rules {
		if r.ID == "" {
			return fmt.Errorf("rule has empty id")
		}
		if seen[r.ID] {
			return fmt.Errorf("duplicate rule id %q", r.ID)
		}
		seen[r.ID] = true
		if !validAction[r.Action] {
			return fmt.Errorf("rule %s has invalid action %q", r.ID, r.Action)
		}
		for _, c := range r.When {
			if c.Field == "" || c.Op == "" {
				return fmt.Errorf("rule %s has malformed condition", r.ID)
			}
		}
	}
	return nil
}

// ResolvePolicyPath 按多种工作目录约定定位规则文件；HOSPITAL_RULES_DIR 优先。
func ResolvePolicyPath(name string) string {
	var candidates []string
	if dir := os.Getenv("HOSPITAL_RULES_DIR"); dir != "" {
		candidates = append(candidates, filepath.Join(dir, name))
	}
	candidates = append(candidates,
		filepath.Join("rules", name),
		filepath.Join("..", "rules", name),
		filepath.Join("..", "..", "rules", name),
	)
	for _, c := range candidates {
		if st, err := os.Stat(c); err == nil && !st.IsDir() {
			return c
		}
	}
	return candidates[0]
}

var defaultPolicy struct {
	once sync.Once
	doc  *PolicyDocument
}

// DefaultPolicy 加载默认规则文件；缺失时退回内置兜底规则，保证 Guard 永不 panic。
func DefaultPolicy() *PolicyDocument {
	defaultPolicy.once.Do(func() {
		if d, err := LoadPolicy(ResolvePolicyPath("hospital_policy.yaml")); err == nil {
			defaultPolicy.doc = d
			return
		}
		d, err := ParsePolicy([]byte(embeddedPolicy))
		if err != nil {
			d = &PolicyDocument{PolicyVersion: "embedded-0", DefaultAction: ActionAllow}
		}
		defaultPolicy.doc = d
	})
	return defaultPolicy.doc
}

// ---------------------------------------------------------------------------
// Guard
// ---------------------------------------------------------------------------

// Guard 用默认规则集裁决。fields 是 (manifest ∪ config ∪ 环境字段) 的合并视图，
// 字段路径支持点号嵌套，如 department.camera_approved、config.camera_enabled。
func Guard(fields map[string]any) *PolicyDecision {
	return DefaultPolicy().Guard(fields)
}

// GuardWithPolicy 用指定规则集裁决，便于灰度对照与版本回滚。
func GuardWithPolicy(d *PolicyDocument, fields map[string]any) *PolicyDecision {
	return d.Guard(fields)
}

// PolicyVersion 返回当前规则文件版本，供 config_event 落盘与面板展示。
func PolicyVersion() string { return DefaultPolicy().Version() }

// Version 是 PolicyVersion 字段的访问器（不能与字段同名）。
func (d *PolicyDocument) Version() string { return d.PolicyVersion }

// Guard 执行规则匹配与动作裁决。
func (d *PolicyDocument) Guard(fields map[string]any) *PolicyDecision {
	decision := &PolicyDecision{
		PolicyVersion:  d.Version(),
		Code:           PolicyCodeDefault,
		MatchedRuleIDs: []string{},
	}

	bestIdx := -1
	bestPriority := 0
	for i, r := range d.Rules {
		if !matchAll(r.When, fields) {
			continue
		}
		decision.MatchedRuleIDs = append(decision.MatchedRuleIDs, r.ID)
		p := actionPriority(r.Action)
		if p > bestPriority {
			bestPriority = p
			bestIdx = i
		}
	}

	if bestIdx >= 0 {
		rule := d.Rules[bestIdx]
		decision.Action = rule.Action
		decision.RuleID = rule.ID
		decision.Code = PolicyCodeMatched
		decision.Reason = d.renderReason(rule, fields)
		return decision
	}

	decision.Action = d.DefaultAction
	if decision.Action == "" {
		decision.Action = ActionAllow
	}
	decision.Reason = d.renderDefaultReason(fields)
	return decision
}

func actionPriority(action string) int {
	switch action {
	case ActionDeny:
		return 3
	case ActionRequireAck:
		return 2
	case ActionAllow:
		return 1
	}
	return 0
}

func matchAll(conditions []PolicyCondition, fields map[string]any) bool {
	for _, c := range conditions {
		ok := matchOne(c, fields)
		if !ok {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// 字段取值
// ---------------------------------------------------------------------------

// lookupField 先查平铺键（含点号的完整路径），再逐段钻取嵌套 map。
func lookupField(fields map[string]any, path string) (any, bool) {
	if fields == nil || path == "" {
		return nil, false
	}
	if v, ok := fields[path]; ok {
		return v, v != nil
	}
	parts := strings.Split(path, ".")
	var cur any = fields
	for _, p := range parts {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		v, ok := m[p]
		if !ok {
			return nil, false
		}
		cur = v
	}
	return cur, cur != nil
}

// ---------------------------------------------------------------------------
// 操作符
// ---------------------------------------------------------------------------

func matchOne(c PolicyCondition, fields map[string]any) bool {
	v, present := lookupField(fields, c.Field)

	// 字段缺失约定：
	//   exists        → 仅存在且非 nil 为真
	//   not_exists    → 缺失或 nil 为真
	//   neq / not_in  → 缺失视为"不等于期望值"，为真（保守，避免漏拦）
	//   其余操作符    → 缺失为假（条件不命中，交给兜底动作）
	switch strings.ToLower(c.Op) {
	case "exists":
		return present
	case "not_exists":
		return !present
	case "neq":
		if !present {
			return true
		}
		return !equalValues(v, c.Value)
	case "not_in":
		if !present {
			return true
		}
		return !inSlice(v, c.Value)
	}
	if !present {
		return false
	}

	switch strings.ToLower(c.Op) {
	case "eq":
		return equalValues(v, c.Value)
	case "in":
		return inSlice(v, c.Value)
	case "contains":
		return containsValue(v, c.Value)
	case "not_contains":
		return !containsValue(v, c.Value)
	case "gt", "gte", "lt", "lte":
		a, okA := toFloat(v)
		b, okB := toFloat(c.Value)
		if !okA || !okB {
			return false
		}
		switch strings.ToLower(c.Op) {
		case "gt":
			return a > b
		case "gte":
			return a >= b
		case "lt":
			return a < b
		default:
			return a <= b
		}
	case "matches_cidr":
		ip, ok := toStringSlice(v)
		if !ok || len(ip) == 0 {
			return false
		}
		cidrs, ok := toStringSlice(c.Value)
		if !ok {
			return false
		}
		return ipCoveredByAny(ip[0], cidrs)
	case "any_not_in_cidrs":
		ips, ok := toStringSlice(v)
		if !ok {
			return false
		}
		cidrs, ok := toStringSlice(c.Value)
		if !ok {
			return false
		}
		for _, ip := range ips {
			if !ipCoveredByAny(ip, cidrs) {
				return true
			}
		}
		return false
	case "all_in_cidrs":
		ips, ok := toStringSlice(v)
		if !ok || len(ips) == 0 {
			return false
		}
		cidrs, ok := toStringSlice(c.Value)
		if !ok {
			return false
		}
		for _, ip := range ips {
			if !ipCoveredByAny(ip, cidrs) {
				return false
			}
		}
		return true
	}
	return false
}

func equalValues(a, b any) bool {
	if fmt.Sprint(a) == fmt.Sprint(b) {
		return true
	}
	fa, oka := toFloat(a)
	fb, okb := toFloat(b)
	return oka && okb && fa == fb
}

func toFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case float64:
		return t, true
	case float32:
		return float64(t), true
	case int:
		return float64(t), true
	case int64:
		return float64(t), true
	case json.Number:
		f, err := t.Float64()
		return f, err == nil
	case bool:
		if t {
			return 1, true
		}
		return 0, true
	case string:
		var f float64
		_, err := fmt.Sscanf(t, "%f", &f)
		return f, err == nil
	}
	return 0, false
}

func inSlice(v, list any) bool {
	items, ok := toStringSliceAny(list)
	if !ok {
		return false
	}
	for _, item := range items {
		if equalValues(v, item) {
			return true
		}
	}
	return false
}

func containsValue(container, value any) bool {
	if s, ok := container.(string); ok {
		return strings.Contains(s, fmt.Sprint(value))
	}
	items, ok := toStringSliceAny(container)
	if !ok {
		return false
	}
	for _, item := range items {
		if equalValues(item, value) {
			return true
		}
		// 外设列表形如 "printer:PRN-1"，按子串再匹配一次，便于用 "printer" 命中。
		if s, ok := item.(string); ok {
			if v, ok := value.(string); ok && strings.Contains(s, v) {
				return true
			}
		}
	}
	return false
}

func toStringSlice(v any) ([]string, bool) {
	switch t := v.(type) {
	case string:
		return []string{t}, true
	case []string:
		return t, true
	case []any:
		out := make([]string, 0, len(t))
		for _, e := range t {
			s, ok := e.(string)
			if !ok {
				return nil, false
			}
			out = append(out, s)
		}
		return out, true
	}
	return nil, false
}

func toStringSliceAny(v any) ([]any, bool) {
	switch t := v.(type) {
	case []any:
		return t, true
	case []string:
		out := make([]any, 0, len(t))
		for _, e := range t {
			out = append(out, e)
		}
		return out, true
	default:
		return []any{t}, true
	}
}

func ipCoveredByAny(ipStr string, cidrs []string) bool {
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return false
	}
	for _, c := range cidrs {
		_, network, err := net.ParseCIDR(c)
		if err != nil {
			continue
		}
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// 理由渲染
// ---------------------------------------------------------------------------

var placeholderRE = regexp.MustCompile(`\{([^{}]+)\}`)

func (d *PolicyDocument) renderReason(rule PolicyRule, fields map[string]any) string {
	s := rule.Reason
	if s == "" {
		s = rule.Description
	}
	return d.render(s, rule.ID, fields)
}

func (d *PolicyDocument) renderDefaultReason(fields map[string]any) string {
	s := d.DefaultReason
	if s == "" {
		s = "未命中任何院规禁止项，按默认策略放行"
	}
	return d.render(s, "", fields)
}

func (d *PolicyDocument) render(s, ruleID string, fields map[string]any) string {
	s = strings.ReplaceAll(s, "{rule_id}", ruleID)
	s = strings.ReplaceAll(s, "{policy_version}", d.Version())
	return placeholderRE.ReplaceAllStringFunc(s, func(m string) string {
		name := strings.TrimSuffix(strings.TrimPrefix(m, "{"), "}")
		v, ok := lookupField(fields, name)
		if !ok {
			return "（未提供）"
		}
		return fmt.Sprint(v)
	})
}

// ---------------------------------------------------------------------------
// 内置兜底规则（覆盖三类必写场景）
// ---------------------------------------------------------------------------

const embeddedPolicy = `
{
  "policy_version":"2.1.0","default_action":"allow",
  "default_reason":"未命中任何院规禁止项，按默认策略放行",
  "rules":[
    {"id":"P01","category":"camera","description":"科室不同意开摄像头则 deny","when":[{"field":"department.camera_approved","op":"eq","value":false},{"field":"config.camera_enabled","op":"eq","value":true}],"action":"deny","reason":"科室 {department.name} 未同意开启摄像头，该科室终端一律禁止开启摄像头（院规 {rule_id}）。"},
    {"id":"P04","category":"medicare_prepos","description":"非医保前置机禁止填写医保读卡器地址","when":[{"field":"terminal_role","op":"neq","value":"medicare_prepos"},{"field":"config.medicare_reader_addr","op":"exists"}],"action":"deny","reason":"非医保前置机终端禁止填写医保读卡器地址（院规 {rule_id}）。"},
    {"id":"P05","category":"medicare_prepos","description":"医保前置机填写读卡器地址需确认","when":[{"field":"terminal_role","op":"eq","value":"medicare_prepos"},{"field":"config.medicare_reader_addr","op":"exists"}],"action":"require_ack","reason":"医保前置机填写医保读卡器地址需二次确认（院规 {rule_id}）。"},
    {"id":"P07","category":"egress_whitelist","description":"外发只允许院内白名单网段","when":[{"field":"config.egress_allowlist","op":"any_not_in_cidrs","value":["10.0.0.0/8","172.16.0.0/12","192.168.0.0/16","127.0.0.0/8"]}],"action":"deny","reason":"外发访问地址超出院内白名单网段，禁止提交（院规 {rule_id}）。"}
  ]
}
`
