package pipeline

// 终端分类规则表 (T18) — 把 classify.go 的硬编码启发式升级为可配置规则表。
//
// 规则从 rules/endpoint_classify.yaml 加载。该文件用 JSON 语法书写（JSON 是
// YAML 1.2 的合法子集），因此扩展名保留 .yaml、可被 YAML 工具读取，同时本构建
// 不需要任何第三方 YAML 依赖：go.sum 里 gopkg.in/yaml.v3 只有 go.mod 哈希，
// 模块缓存中并无该包，离线无法引入。加载器先剥离整行 '#' 注释再走 encoding/json。
//
// 本文件只新增类型与函数，不改动 classify.go / stages.go 的任何既有定义：
//   - ClassifyFeatureRule      : 单条特征规则
//   - ClassifyRuleTable        : 规则表 + 版本 + 阈值 + 灰度比例 + 互斥对
//   - RuleClassification       : 在 Classification 之上补充裁决信息
//   - LoadClassifyRuleTable    : 显式路径加载
//   - DefaultClassifyRuleTable : 约定路径加载（带内置兜底）
//   - (*ClassifyRuleTable).Classify : 规则引擎
//   - (*ClassifyRuleTable).InGray  / .GrayBucket : 稳定灰度分流
//   - ClassifyWithRules        : 使用默认规则表的便捷入口
//
// 被拒绝的结果不进流水线后续段：Decision="rejected"、ReasonCode 非零、
// ManualReview=true、EndpointClass=ClassUnknown、Strategy=StrategyManualReview。
// 主 agent 负责把 ManualReview/ReasonCode 落到 manual_review 表并暴露面板。

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// 分类裁决原因码。稳定字符串，供面板/审计按码分支，不解析中文文案。
const (
	ReasonCodeOK            = ""                       // 接受
	ReasonCodeNoEvidence    = "E_CLASS_NO_EVIDENCE"    // 无任何可用特征证据
	ReasonCodeLowConfidence = "E_CLASS_LOW_CONFIDENCE" // 置信度低于阈值
	ReasonCodeClassConflict = "E_CLASS_CONFLICT"       // 互斥类别同时命中
	ReasonCodeBadInput      = "E_CLASS_BAD_INPUT"      // manifest 不可读
)

// 裁决动作。
const (
	DecisionAccepted = "accepted"
	DecisionRejected = "rejected"
)

// ClassifyFeatureRule 是一条特征→类别的映射规则。
type ClassifyFeatureRule struct {
	ID            string   `json:"id"`
	Feature       string   `json:"feature"`
	Aliases       []string `json:"aliases"`
	EndpointClass string   `json:"endpoint_class"`
	Strategy      string   `json:"strategy"`
	Confidence    float64  `json:"confidence"`
	Note          string   `json:"note"`
	PolicyOnly    bool     `json:"policy_only"`
}

// ClassifyRuleTable 是完整规则表。
type ClassifyRuleTable struct {
	RuleVersion    string                `json:"rule_version"`
	MinConfidence  float64               `json:"min_confidence"`
	GrayRatio      float64               `json:"gray_ratio"`
	Rules          []ClassifyFeatureRule `json:"rules"`
	ExclusivePairs [][]string            `json:"exclusive_pairs"`

	byToken map[string]ClassifyFeatureRule // 规范化特征/别名 → 规则
	byID    map[string]bool
}

// RuleClassification 在既有 Classification 之上补充裁决字段。
// 嵌入 Classification 是为了让 stage 3 的下游调用方无需改动即可读取
// EndpointClass / Strategy / Reason / Confidence。
type RuleClassification struct {
	Classification
	Decision        string   `json:"decision"`         // accepted / rejected
	ReasonCode      string   `json:"reason_code"`      // 见 ReasonCode*
	RuleVersion     string   `json:"rule_version"`     // 命中规则表版本，随 config_event 落盘
	ManualReview    bool     `json:"manual_review"`    // 被拒绝时需人工分类
	Confidence01    float64  `json:"confidence_01"`    // 0-1 精确置信度
	MatchedFeatures []string `json:"matched_features"` // 命中的特征 id / 名称
	InGray          bool     `json:"in_gray"`          // 该 endpoint 是否落入灰度新规则
	GrayBucket      float64  `json:"gray_bucket"`      // 稳定分桶值 0-1
}

// ToClassification 返回嵌入的基类结果，方便直接交给只认识 Classification 的调用方。
func (r *RuleClassification) ToClassification() Classification { return r.Classification }

// ---------------------------------------------------------------------------
// 加载
// ---------------------------------------------------------------------------

// stripYAMLComments 删除以 '#' 开头的整行（允许前导空白），使 JSON 文件可以带注释头。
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

// LoadClassifyRuleTable 从 path 加载并校验规则表。
func LoadClassifyRuleTable(path string) (*ClassifyRuleTable, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("pipeline: read classify rules %s: %w", path, err)
	}
	var t ClassifyRuleTable
	if err := json.Unmarshal(stripYAMLComments(raw), &t); err != nil {
		return nil, fmt.Errorf("pipeline: parse classify rules %s: %w", path, err)
	}
	if err := t.validate(); err != nil {
		return nil, fmt.Errorf("pipeline: invalid classify rules %s: %w", path, err)
	}
	t.buildIndex()
	return &t, nil
}

func (t *ClassifyRuleTable) validate() error {
	if strings.TrimSpace(t.RuleVersion) == "" {
		return fmt.Errorf("rule_version is empty")
	}
	if len(t.Rules) == 0 {
		return fmt.Errorf("rules table is empty")
	}
	if t.MinConfidence < 0 || t.MinConfidence > 1 {
		return fmt.Errorf("min_confidence %v out of [0,1]", t.MinConfidence)
	}
	if t.GrayRatio < 0 || t.GrayRatio > 1 {
		return fmt.Errorf("gray_ratio %v out of [0,1]", t.GrayRatio)
	}
	seenID := map[string]bool{}
	for _, r := range t.Rules {
		if r.ID == "" {
			return fmt.Errorf("rule has empty id")
		}
		if seenID[r.ID] {
			return fmt.Errorf("duplicate rule id %q", r.ID)
		}
		seenID[r.ID] = true
		if r.Feature == "" {
			return fmt.Errorf("rule %s has empty feature", r.ID)
		}
		if !r.PolicyOnly {
			if !validEndpointClass(r.EndpointClass) {
				return fmt.Errorf("rule %s has invalid endpoint_class %q", r.ID, r.EndpointClass)
			}
			if r.Confidence < 0 || r.Confidence > 1 {
				return fmt.Errorf("rule %s confidence %v out of [0,1]", r.ID, r.Confidence)
			}
		}
	}
	return nil
}

func validEndpointClass(c string) bool {
	for _, v := range ValidEndpointClasses {
		if c == v {
			return true
		}
	}
	return false
}

// buildIndex 规范化特征名与别名，便于 O(1) 匹配。
func (t *ClassifyRuleTable) buildIndex() {
	t.byToken = make(map[string]ClassifyFeatureRule, len(t.Rules)*3)
	t.byID = make(map[string]bool, len(t.Rules))
	for _, r := range t.Rules {
		t.byID[r.ID] = true
		for _, tok := range append([]string{r.Feature}, r.Aliases...) {
			key := normalizeFeature(tok)
			if key == "" {
				continue
			}
			if _, exists := t.byToken[key]; !exists {
				t.byToken[key] = r
			}
		}
	}
}

func normalizeFeature(s string) string {
	s = strings.TrimSpace(strings.ToLower(s))
	replacer := strings.NewReplacer("-", "_", " ", "_", "：", ":")
	s = replacer.Replace(s)
	return s
}

// ---------------------------------------------------------------------------
// 默认规则表（约定路径 + 内置兜底）
// ---------------------------------------------------------------------------

var defaultClassifyTable struct {
	once  sync.Once
	table *ClassifyRuleTable
}

// ResolveRulesPath 按多种工作目录约定定位规则文件；HOSPITAL_RULES_DIR 环境变量优先。
func ResolveRulesPath(name string) string {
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

// DefaultClassifyRuleTable 加载规则文件；文件缺失或损坏时退回内置表，保证
// 规则引擎在任何 CWD 下都可用。内置表与 rules/endpoint_classify.yaml 等价。
func DefaultClassifyRuleTable() *ClassifyRuleTable {
	defaultClassifyTable.once.Do(func() {
		if t, err := LoadClassifyRuleTable(ResolveRulesPath("endpoint_classify.yaml")); err == nil {
			defaultClassifyTable.table = t
			return
		}
		t, err := parseClassifyRuleJSON(embeddedClassifyRules)
		if err != nil {
			// 内置表随代码发布，解析失败属于构建缺陷；保留一个最小可用表避免 panic。
			t = &ClassifyRuleTable{RuleVersion: "embedded-0", MinConfidence: 0.6, GrayRatio: 1}
		}
		t.buildIndex()
		defaultClassifyTable.table = t
	})
	return defaultClassifyTable.table
}

func parseClassifyRuleJSON(raw string) (*ClassifyRuleTable, error) {
	var t ClassifyRuleTable
	if err := json.Unmarshal(stripYAMLComments([]byte(raw)), &t); err != nil {
		return nil, err
	}
	if err := t.validate(); err != nil {
		return nil, err
	}
	return &t, nil
}

// ---------------------------------------------------------------------------
// 灰度分流
// ---------------------------------------------------------------------------

// GrayBucket 按 endpoint_id 计算稳定分桶值（0-1）。SHA-256 取前 8 字节模 10000，
// 同一个 endpoint_id 在任何进程/运行中都得到相同结果。
func (t *ClassifyRuleTable) GrayBucket(endpointID string) float64 {
	sum := sha256.Sum256([]byte(endpointID))
	var h uint64
	for i := 0; i < 8; i++ {
		h = h<<8 | uint64(sum[i])
	}
	return float64(h%10000) / 10000.0
}

// InGray 判断 endpoint_id 是否落入灰度新规则。ratio<=0 无人落入，>=1 全部落入。
func (t *ClassifyRuleTable) InGray(endpointID string) bool {
	if t.GrayRatio <= 0 {
		return false
	}
	if t.GrayRatio >= 1 {
		return true
	}
	return t.GrayBucket(endpointID) < t.GrayRatio
}

// Version 返回规则表版本，供 panel 展示与 config_event 落盘使用。
// （不能命名为 RuleVersion —— 结构体已有同名字段。）
func (t *ClassifyRuleTable) Version() string { return t.RuleVersion }

// ---------------------------------------------------------------------------
// 规则引擎
// ---------------------------------------------------------------------------

// Classify 按规则表裁决一份 manifest。
func (t *ClassifyRuleTable) Classify(endpointID string, m *EndpointManifest) *RuleClassification {
	bucket := t.GrayBucket(endpointID)
	inGray := t.InGray(endpointID)
	rc := &RuleClassification{
		RuleVersion: t.Version(),
		InGray:      inGray,
		GrayBucket:  bucket,
		Decision:    DecisionAccepted,
	}
	classifyWith := func(code string, class, strategy, reason string, conf float64) *RuleClassification {
		rc.ReasonCode = code
		rc.Confidence01 = conf
		rc.Classification = Classification{
			EndpointClass: class,
			Strategy:      strategy,
			Reason:        reason,
			Confidence:    int(math.Round(conf * 100)),
		}
		if code != ReasonCodeOK {
			rc.Decision = DecisionRejected
			rc.ManualReview = true
		}
		return rc
	}

	if m == nil {
		return classifyWith(ReasonCodeBadInput, ClassUnknown, StrategyManualReview,
			"manifest 为空，无法按规则表分类，转人工确认", 0)
	}

	peripherals, readable := ManifestFieldStrings(m.Fields, "peripherals")
	if !readable {
		return classifyWith(ReasonCodeBadInput, ClassUnknown, StrategyManualReview,
			"manifest.peripherals 不是字符串数组，无法按规则表分类，转人工确认", 0)
	}

	support := map[string]float64{}
	strongest := map[string]float64{}
	seen := map[string]bool{}
	var matched []string
	var policyNotes []string
	var unknown []string

	for _, entry := range peripherals {
		category := entry
		if i := strings.IndexByte(entry, ':'); i > 0 {
			category = entry[:i]
		}
		rule, ok := t.byToken[normalizeFeature(category)]
		if !ok {
			unknown = append(unknown, category)
			continue
		}
		if rule.PolicyOnly {
			if rule.Note != "" {
				policyNotes = append(policyNotes, rule.Note)
			}
			continue
		}
		if seen[rule.ID] {
			continue // 同一规则只计一次，避免重复特征虚增置信度
		}
		seen[rule.ID] = true
		support[rule.EndpointClass] += rule.Confidence
		if rule.Confidence > strongest[rule.EndpointClass] {
			strongest[rule.EndpointClass] = rule.Confidence
		}
		matched = append(matched, rule.ID+"("+rule.Feature+")")
	}
	rc.MatchedFeatures = matched

	if len(support) == 0 {
		return classifyWith(ReasonCodeNoEvidence, ClassUnknown, StrategyManualReview,
			"未命中任何分类特征，转人工确认", 0)
	}

	// 互斥检测：任一对互斥类别同时有证据即冲突，转人工，不做猜测。
	if pair, conflict := t.conflictingPair(support); conflict {
		reason := fmt.Sprintf("特征互斥冲突：%s 同时命中，按院规转人工分类，不进台账",
			strings.Join(pair, " / "))
		if len(policyNotes) > 0 {
			reason += "；" + strings.Join(policyNotes, "、")
		}
		return classifyWith(ReasonCodeClassConflict, ClassUnknown, StrategyManualReview, reason, 0)
	}

	ranked := rankClasses(support)
	top := ranked[0]
	total := 0.0
	for _, c := range ranked {
		total += support[c]
	}
	share := support[top] / total
	conf := math.Min(share, strongest[top]) // 同时受"占比"与"最强证据"约束

	reason := fmt.Sprintf("规则表 %s 命中特征 %s → %s（置信度 %.0f%%）",
		t.Version(), strings.Join(matched, "、"), classLabelZh(top), conf*100)
	if len(policyNotes) > 0 {
		reason += "；" + strings.Join(policyNotes, "、")
	}
	if len(unknown) > 0 {
		reason += "；未识别特征 " + strings.Join(unknown, "、") + "（已忽略）"
	}
	strategy := strategyForClass(top)
	if rule, ok := t.strategyOverride(top); ok && rule != "" {
		strategy = rule
	}

	if conf < t.MinConfidence {
		reason += fmt.Sprintf("；置信度 %.0f%% 低于阈值 %.0f%%，拒绝入台账并转人工分类",
			conf*100, t.MinConfidence*100)
		return classifyWith(ReasonCodeLowConfidence, ClassUnknown, StrategyManualReview, reason, conf)
	}

	res := classifyWith(ReasonCodeOK, top, strategy, reason, conf)
	res.MatchedFeatures = matched
	return res
}

func (t *ClassifyRuleTable) conflictingPair(support map[string]float64) ([]string, bool) {
	for _, pair := range t.ExclusivePairs {
		if len(pair) != 2 {
			continue
		}
		if support[pair[0]] > 0 && support[pair[1]] > 0 {
			return pair, true
		}
	}
	return nil, false
}

// strategyOverride 从规则表推断类别的适配策略（取该类别最高置信度规则的 strategy）。
func (t *ClassifyRuleTable) strategyOverride(class string) (string, bool) {
	best := ""
	var max float64
	for _, r := range t.Rules {
		if r.PolicyOnly || r.EndpointClass != class || r.Strategy == "" {
			continue
		}
		if r.Confidence > max {
			max, best = r.Confidence, r.Strategy
		}
	}
	return best, best != ""
}

func rankClasses(support map[string]float64) []string {
	ranked := make([]string, 0, len(support))
	for c := range support {
		ranked = append(ranked, c)
	}
	sort.Slice(ranked, func(i, j int) bool {
		if support[ranked[i]] != support[ranked[j]] {
			return support[ranked[i]] > support[ranked[j]]
		}
		return ranked[i] < ranked[j] // map 遍历随机，显式 tie-break
	})
	return ranked
}

// ---------------------------------------------------------------------------
// 便捷入口
// ---------------------------------------------------------------------------

// ClassifyWithRules 使用默认规则表裁决，带 context 取消检查由调用方外层保证。
func ClassifyWithRules(endpointID string, m *EndpointManifest) *RuleClassification {
	return DefaultClassifyRuleTable().Classify(endpointID, m)
}

// ClassifyWithRulesAndTable 使用指定规则表裁决，便于测试与灰度对照。
func ClassifyWithRulesAndTable(t *ClassifyRuleTable, endpointID string, m *EndpointManifest) *RuleClassification {
	return t.Classify(endpointID, m)
}

// ---------------------------------------------------------------------------
// 内置兜底规则表（与 rules/endpoint_classify.yaml 等价）
// ---------------------------------------------------------------------------

const embeddedClassifyRules = `
{
  "rule_version":"1.2.0","min_confidence":0.6,"gray_ratio":1.0,
  "exclusive_pairs":[["self_service","print"],["self_service","iot"],["checkup","iot"],["checkup","print"]],
  "rules":[
    {"id":"F01","feature":"self_payment","aliases":["self-payment","self_pay"],"endpoint_class":"self_service","strategy":"bastion","confidence":0.92},
    {"id":"F02","feature":"medicare_card_reader","aliases":["medicare-reader"],"endpoint_class":"self_service","strategy":"bastion","confidence":0.86},
    {"id":"F03","feature":"id_card_reader","aliases":["id-reader"],"endpoint_class":"self_service","strategy":"bastion","confidence":0.78},
    {"id":"F04","feature":"dual_screen","aliases":["dual-screen"],"endpoint_class":"self_service","strategy":"bastion","confidence":0.72},
    {"id":"F05","feature":"cashbox","endpoint_class":"self_service","strategy":"bastion","confidence":0.80},
    {"id":"F06","feature":"card_dispenser","endpoint_class":"self_service","strategy":"bastion","confidence":0.76},
    {"id":"F07","feature":"touchscreen","endpoint_class":"self_service","strategy":"bastion","confidence":0.68},
    {"id":"F08","feature":"generic_display","aliases":["display"],"endpoint_class":"self_service","strategy":"bastion","confidence":0.45},
    {"id":"F09","feature":"otoscope","endpoint_class":"checkup","strategy":"bastion","confidence":0.90},
    {"id":"F10","feature":"spirometer","endpoint_class":"checkup","strategy":"bastion","confidence":0.90},
    {"id":"F11","feature":"ecg","endpoint_class":"checkup","strategy":"bastion","confidence":0.86},
    {"id":"F12","feature":"lancet","endpoint_class":"checkup","strategy":"bastion","confidence":0.74},
    {"id":"F13","feature":"printer","endpoint_class":"print","strategy":"direct","confidence":0.82},
    {"id":"F14","feature":"label_printer","endpoint_class":"print","strategy":"direct","confidence":0.76},
    {"id":"F15","feature":"iot_probe","endpoint_class":"iot","strategy":"mdm","confidence":0.88},
    {"id":"F16","feature":"sensor","endpoint_class":"iot","strategy":"mdm","confidence":0.76},
    {"id":"F17","feature":"relay","endpoint_class":"iot","strategy":"mdm","confidence":0.70},
    {"id":"F18","feature":"gateway","endpoint_class":"iot","strategy":"mdm","confidence":0.90},
    {"id":"F19","feature":"camera","policy_only":true,"confidence":0,"note":"摄像头：院规要求关闭"}
  ]
}
`
