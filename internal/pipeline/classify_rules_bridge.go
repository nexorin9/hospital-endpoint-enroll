package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
)

// classify_rules_bridge.go — T18 的轻量规则表分类桥接层。
//
// 同包的 classify_rules.go 已经实现了一份 YAML 驱动的 ClassifyRuleTable
// （含灰度、版本、灰度分桶等生产特性）。本文件不替换它，而是补上团队接口里
// 约定的三样东西：可内嵌的 Rule/DefaultRules 规则表、按外设清单直接打分的
// 分类函数、以及把低置信度/类别冲突落进 manual_review 的 Review 入口。
// 为避免与已有的 ClassifyWithRules(endpointID, manifest) 重名，这里的内嵌表
// 入口叫 ClassifyWithRuleList。
//
// 两条路径返回的 reason_code 不同是正常的：YAML 表用 E_CLASS_*，桥接层用
// 团队接口约定的 low_confidence / class_conflict；调用方按自己的路径取用。

// Rule 是一条内嵌分类规则。Feature 匹配外设条目的类别（"<category>:<model>"
// 中冒号前的部分），也接受完整条目；匹配大小写不敏感。
type Rule struct {
	ID            string
	Feature       string
	EndpointClass string
	Strategy      string
	Confidence    float64 // 0..1
	Reason        string
}

// DefaultRules 是覆盖四类终端的最小内嵌规则表（≥12 条）。
// 摄像头是院规策略项，不投类别票，因此它的 EndpointClass 为空。
var DefaultRules = []Rule{
	{ID: "R-SS-01", Feature: "touchscreen", EndpointClass: ClassSelfService, Strategy: StrategyBastion, Confidence: 0.85, Reason: "触屏自助界面"},
	{ID: "R-SS-02", Feature: "card-reader", EndpointClass: ClassSelfService, Strategy: StrategyBastion, Confidence: 0.70, Reason: "身份证/医保卡读卡器"},
	{ID: "R-SS-03", Feature: "card-dispenser", EndpointClass: ClassSelfService, Strategy: StrategyBastion, Confidence: 0.90, Reason: "发卡/出卡机构"},
	{ID: "R-SS-04", Feature: "cashbox", EndpointClass: ClassSelfService, Strategy: StrategyBastion, Confidence: 0.90, Reason: "钱箱"},
	{ID: "R-SS-05", Feature: "receipt", EndpointClass: ClassSelfService, Strategy: StrategyBastion, Confidence: 0.60, Reason: "凭条出口"},
	{ID: "R-SS-06", Feature: "display", EndpointClass: ClassSelfService, Strategy: StrategyBastion, Confidence: 0.40, Reason: "人机交互屏"},
	{ID: "R-CK-01", Feature: "otoscope", EndpointClass: ClassCheckup, Strategy: StrategyBastion, Confidence: 0.95, Reason: "查体专用采集设备"},
	{ID: "R-CK-02", Feature: "spirometer", EndpointClass: ClassCheckup, Strategy: StrategyBastion, Confidence: 0.95, Reason: "肺功能采集设备"},
	{ID: "R-CK-03", Feature: "ecg", EndpointClass: ClassCheckup, Strategy: StrategyBastion, Confidence: 0.95, Reason: "心电采集设备"},
	{ID: "R-CK-04", Feature: "lancet", EndpointClass: ClassCheckup, Strategy: StrategyBastion, Confidence: 0.70, Reason: "查体采血设备"},
	{ID: "R-PR-01", Feature: "printer", EndpointClass: ClassPrint, Strategy: StrategyDirect, Confidence: 0.70, Reason: "打印机构"},
	{ID: "R-PR-02", Feature: "print-server", EndpointClass: ClassPrint, Strategy: StrategyDirect, Confidence: 0.85, Reason: "打印服务直连"},
	{ID: "R-IOT-01", Feature: "sensor", EndpointClass: ClassIoT, Strategy: StrategyMDM, Confidence: 0.80, Reason: "传感/采集终端"},
	{ID: "R-IOT-02", Feature: "relay", EndpointClass: ClassIoT, Strategy: StrategyMDM, Confidence: 0.80, Reason: "继电器控制终端"},
	{ID: "R-IOT-03", Feature: "gateway", EndpointClass: ClassIoT, Strategy: StrategyMDM, Confidence: 0.90, Reason: "物联网网关"},
	{ID: "R-COM-01", Feature: "scanner", EndpointClass: ClassSelfService, Strategy: StrategyBastion, Confidence: 0.40, Reason: "条码/二维码扫描（偏自助）"},
	{ID: "R-COM-02", Feature: "scanner", EndpointClass: ClassCheckup, Strategy: StrategyBastion, Confidence: 0.30, Reason: "条码/二维码扫描（偏查体）"},
	{ID: "R-POL-01", Feature: "camera", Confidence: 0, Reason: "摄像头：院规要求关闭且不得留存人脸图像"},
}

// 桥接层 reason_code（团队接口约定）。
const (
	ReasonCodeBridgeLowConfidence = "low_confidence"
	ReasonCodeBridgeClassConflict = "class_conflict"
)

var (
	// ErrLowConfidence 表示证据不足（无命中或最高分低于 0.6）。
	ErrLowConfidence = errors.New("pipeline: endpoint class low confidence")
	// ErrClassConflict 表示两个互斥类别同时拿到高强度证据。
	ErrClassConflict = errors.New("pipeline: endpoint class conflict")
)

// Classifier 持有一份内嵌规则表与其版本号。
type Classifier struct {
	Rules         []Rule
	Version       string
	MinConfidence float64 // <=0 时取 0.6
}

// NewRuleClassifier 构造 Classifier；空规则表回落到 DefaultRules。
func NewRuleClassifier(rules []Rule) *Classifier {
	if len(rules) == 0 {
		rules = DefaultRules
	}
	return &Classifier{Rules: rules, Version: "embedded-rules-v1", MinConfidence: 0.6}
}

// ClassifyWithRuleList 按外设清单与给定规则表分类。
//
// 返回 (classification, reasonCode, err)：
//   - 成功：reasonCode 为空，err 为 nil；
//   - 低置信度：reasonCode=low_confidence，err 包裹 ErrLowConfidence；
//   - 类别冲突：reasonCode=class_conflict，err 包裹 ErrClassConflict。
//
// 被拒时 classification 非 nil 且 EndpointClass=unknown /
// Strategy=manual_review，调用方可以直接把它交给人工复核界面，同时按
// reasonCode 写一行 manual_review。
func ClassifyWithRuleList(peripherals []string, rules []Rule) (*Classification, string, error) {
	if len(rules) == 0 {
		rules = DefaultRules
	}
	scores := map[string]float64{}
	hits := map[string][]string{}
	notes := []string{}
	for _, entry := range peripherals {
		category := ruleFeature(entry)
		for _, rule := range rules {
			if rule.Feature == "" || !strings.EqualFold(rule.Feature, category) && !strings.EqualFold(rule.Feature, entry) {
				continue
			}
			if rule.EndpointClass == "" {
				if rule.Reason != "" {
					notes = append(notes, rule.Reason)
				}
				continue
			}
			scores[rule.EndpointClass] += rule.Confidence
			hits[rule.EndpointClass] = append(hits[rule.EndpointClass], rule.ID)
		}
	}
	if len(scores) == 0 {
		return rejectedClassification("无可用分类证据，转人工确认", 0),
			ReasonCodeBridgeLowConfidence,
			fmt.Errorf("%w: no rule matched peripherals %v", ErrLowConfidence, peripherals)
	}

	classes := make([]string, 0, len(scores))
	for class := range scores {
		classes = append(classes, class)
	}
	sort.Slice(classes, func(i, j int) bool {
		if scores[classes[i]] != scores[classes[j]] {
			return scores[classes[i]] > scores[classes[j]]
		}
		return classes[i] < classes[j]
	})
	top, second := classes[0], 0.0
	if len(classes) > 1 {
		second = scores[classes[1]]
	}
	if math.Abs(scores[top]-second) < 1e-9 && second > 0 {
		reason := fmt.Sprintf("分类证据冲突：%s 得分相同（%.2f），转人工确认",
			strings.Join(classes[:2], " / "), scores[top])
		return rejectedClassification(reason, scores[top]),
			ReasonCodeBridgeClassConflict,
			fmt.Errorf("%w: %s vs %s both %.2f", ErrClassConflict, classes[0], classes[1], scores[top])
	}
	if scores[top] < 0.6 {
		reason := fmt.Sprintf("分类证据不足：%s 得分 %.2f < 0.60，转人工确认", top, scores[top])
		return rejectedClassification(reason, scores[top]),
			ReasonCodeBridgeLowConfidence,
			fmt.Errorf("%w: %s score %.2f", ErrLowConfidence, top, scores[top])
	}

	conf := 100.0
	if total := scores[top] + second; total > 0 {
		conf = math.Round(100 * scores[top] / total)
	}
	strategy := strategyForClass(top)
	for _, rule := range rules {
		if rule.EndpointClass == top && rule.Strategy != "" {
			strategy = rule.Strategy
			break
		}
	}
	reason := fmt.Sprintf("命中规则 %s：%s 得分 %.2f（置信度 %.0f%%）",
		strings.Join(hits[top], "、"), top, scores[top], conf)
	if len(notes) > 0 {
		reason += "；" + strings.Join(notes, "、")
	}
	return &Classification{
		EndpointClass: top,
		Strategy:      strategy,
		Reason:        reason,
		Confidence:    int(conf),
	}, "", nil
}

// ruleFeature 取 "<category>:<model>" 的类别部分；无冒号时返回原文。
func ruleFeature(entry string) string {
	if i := strings.IndexByte(entry, ':'); i > 0 {
		return entry[:i]
	}
	return entry
}

func rejectedClassification(reason string, score float64) *Classification {
	return &Classification{
		EndpointClass: ClassUnknown,
		Strategy:      StrategyManualReview,
		Reason:        reason,
		Confidence:    int(math.Round(score * 100)),
	}
}

// ManualReviewStore 是 Review 需要的最小写能力。
type ManualReviewStore interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Review 把一次低置信度/类别冲突分流落进 manual_review 表，等科室核对实物。
// detail 可以是任意文本；若它本身已是合法 JSON 则原样存，否则包装成
// {"detail": "..."}，保证 detail_json 列永远是合法 JSON。
func (c *Classifier) Review(ctx context.Context, store ManualReviewStore, endpointID, reasonCode, detail string) error {
	if store == nil {
		return errors.New("pipeline: Classifier.Review: store is nil")
	}
	if endpointID == "" || reasonCode == "" {
		return errors.New("pipeline: Classifier.Review: endpoint_id and reason_code are required")
	}
	payload := detail
	if !json.Valid([]byte(payload)) {
		blob, err := json.Marshal(map[string]string{"detail": detail})
		if err != nil {
			return fmt.Errorf("pipeline: Classifier.Review: marshal detail: %w", err)
		}
		payload = string(blob)
	}
	version := "embedded-rules-v1"
	if c != nil && c.Version != "" {
		version = c.Version
	}
	_, err := store.ExecContext(ctx, `
		INSERT INTO manual_review(endpoint_id, reason_code, detail_json, rule_version)
		VALUES (?, ?, ?, ?)`, endpointID, reasonCode, payload, version)
	if err != nil {
		return fmt.Errorf("pipeline: Classifier.Review: insert: %w", err)
	}
	return nil
}
