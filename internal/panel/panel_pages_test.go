// Package panel — 三屏静态断言测试（T32/T33/T34）
//
// 与 panel_test.go 同理：面板是无构建链的静态资源包，这里用「读字节 +
// 关键契约断言」守住 UI 基线与前后端契约，而不启动无头浏览器。
//
// 覆盖：
//   - 三屏文件存在且非空；
//   - tokens.css 变量数 ≥25 且其它新文件无裸色值；
//   - 列表页五分组 / 四维筛选 / 三态 / SSE 重连横幅 / ARIA；
//   - 详情页历史倒序 / 字段级 diff / 回写冲突 / 回滚二次确认 / 无原生弹窗；
//   - 守则弹窗规则文件渲染与缺文件降级；升级页 missingFields / 受影响终端；
//   - 七态（focus-visible / disabled / loading / empty / error）、reduced-motion、
//     tabular-nums、无 emoji 图标。
package panel

import (
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var (
	reCSSVar      = regexp.MustCompile(`--[a-zA-Z0-9][a-zA-Z0-9-]*\s*:`)
	reHexColor    = regexp.MustCompile(`#[0-9a-fA-F]{3,8}\b`)
	reFuncColor   = regexp.MustCompile(`(?:rgba?|hsla?)\s*\(`)
	rePxFontSize  = regexp.MustCompile(`font-size\s*:\s*[0-9.]+px`)
	reEmoji       = regexp.MustCompile(`[\x{1F300}-\x{1F9FF}\x{1FA70}-\x{1FAFF}\x{2600}-\x{26FF}\x{2700}-\x{27BF}\x{1F1E6}-\x{1F1FF}]`)
	reNativePopup = regexp.MustCompile(`\b(?:alert|confirm)\s*\(`)
)

const (
	listHTML       = "templates/list.html"
	detailHTML     = "templates/detail.html"
	onboardingHTML = "templates/onboarding.html"
	upgradeHTML    = "templates/upgrade.html"
	tokensCSS      = "static/tokens.css"
	listCSS        = "static/list.css"
	detailCSS      = "static/detail.css"
	policyCSS      = "static/policy.css"
	listJS         = "static/list.js"
	detailJS       = "static/detail.js"
	policyJS       = "static/policy.js"
)

// newPanelRelPaths 列出本轮新增的全部静态资源相对路径。
func newPanelRelPaths() []string {
	return []string{
		listHTML, detailHTML, onboardingHTML, upgradeHTML,
		tokensCSS, listCSS, detailCSS, policyCSS,
		listJS, detailJS, policyJS,
	}
}

func readNew(t *testing.T, rel string) string {
	t.Helper()
	return mustRead(t, filepath.Join(panelDir(t), filepath.FromSlash(rel)))
}

func readAllNew(t *testing.T) map[string]string {
	t.Helper()
	out := make(map[string]string, len(newPanelRelPaths()))
	for _, rel := range newPanelRelPaths() {
		out[rel] = readNew(t, rel)
	}
	return out
}

func assertContainsAll(t *testing.T, name, content string, needles []string) {
	t.Helper()
	for _, n := range needles {
		if !strings.Contains(content, n) {
			t.Errorf("%s: missing required marker %q", name, n)
		}
	}
}

// TestNewPanelPagesExist 是三屏的 fail-loud 哨兵：改名/移动/清空都会先炸这里。
func TestNewPanelPagesExist(t *testing.T) {
	for _, rel := range newPanelRelPaths() {
		content := readNew(t, rel) // 缺失时 mustRead 直接 Fatalf
		if len(strings.TrimSpace(content)) == 0 {
			t.Errorf("%s: file is empty", rel)
		}
	}
}

// TestTokensCssVariableCountAndNoBareColors 守住「令牌先行」硬约束：
// tokens.css 至少 25 个变量，其它新文件不得出现裸色值/裸 px 字号。
func TestTokensCssVariableCountAndNoBareColors(t *testing.T) {
	tokens := readNew(t, tokensCSS)
	n := len(reCSSVar.FindAllString(tokens, -1))
	if n < 25 {
		t.Errorf("tokens.css: only %d CSS variables, want >=25", n)
	}
	assertContainsAll(t, tokensCSS, tokens, []string{
		":root", "--font-sans", "--font-mono", "--danger:", "--success:",
		"--warning:", "--info:", "--brand-600", "--color-ring", "prefers-reduced-motion",
	})
	// 语义色必须是中文医疗语义：danger=危险、success=通过（非股市红绿）。
	if !strings.Contains(tokens, "--danger: #B42318") {
		t.Errorf("tokens.css: --danger must be #B42318 (医疗危险语义)")
	}
	if !strings.Contains(tokens, "--success: #067647") {
		t.Errorf("tokens.css: --success must be #067647 (医疗通过语义)")
	}

	for rel, content := range readAllNew(t) {
		if rel == tokensCSS {
			continue
		}
		if m := reHexColor.FindString(content); m != "" {
			t.Errorf("%s: bare hex color %q outside tokens.css", rel, m)
		}
		if m := reFuncColor.FindString(content); m != "" {
			t.Errorf("%s: bare color function %q outside tokens.css", rel, m)
		}
		if m := rePxFontSize.FindString(content); m != "" {
			t.Errorf("%s: px font-size %q (must use rem var)", rel, m)
		}
	}
}

// TestListRendersFourStates 校验列表页五分组与 4 态状态按钮 + ARIA。
// （函数名沿用 task.json id=32 proof 的命名。）
func TestListRendersFourStates(t *testing.T) {
	html := readNew(t, listHTML)
	for _, s := range []string{"pending", "connected", "checking", "disconnected", "disabled"} {
		if !strings.Contains(html, `data-state="`+s+`"`) {
			t.Errorf("list.html: missing state group %q", s)
		}
	}
	assertContainsAll(t, listHTML, html, []string{
		`aria-busy="`, `aria-pressed="`, `role="status"`, `aria-live="polite"`,
		"status-chip", "class=\"chip-dot\"", "告警",
	})
	// 每行七列：编号/科室/类别/状态/最近心跳/配置版本/告警。
	for _, col := range []string{"终端编号 / 序列号", "科室", "类别", "当前状态", "最近心跳", "配置版本", "告警"} {
		if !strings.Contains(html, col) {
			t.Errorf("list.html: missing column %q", col)
		}
	}
}

// TestListFiltersByDeptAndState 校验四维筛选 + 编号搜索 + URL query 可分享。
func TestListFiltersByDeptAndState(t *testing.T) {
	html := readNew(t, listHTML)
	js := readNew(t, listJS)
	assertContainsAll(t, listHTML, html, []string{
		`name="dept"`, `name="endpointClass"`, `name="state"`,
		`name="alert"`, `name="q"`, `name="sort"`,
		`x-model="filters.dept"`, `x-model="filters.endpointClass"`,
		`x-model="filters.alert"`, `x-model="filters.q"`,
		"全部科室", "全部类别", "全部状态", "有告警", "无告警",
	})
	assertContainsAll(t, listJS, js, []string{
		"applyFilters", "URLSearchParams", "history.replaceState",
		"f.dept", "f.endpointClass", "f.alert", "f.q",
	})
}

// TestListEmptyStateHasGuidance 校验 loading / empty / error 三态，
// 且 empty 给出「接入终端」引导、error 给出重试。
func TestListEmptyStateHasGuidance(t *testing.T) {
	html := readNew(t, listHTML)
	assertContainsAll(t, listHTML, html, []string{
		"正在读取终端列表", "skeleton-row",
		"还没有接入记录", "导入 manifest YAML", "接入终端",
		"列表加载失败", "重试", "error-code", "error-reason",
	})
}

// TestListSSEBannerAndThreeStates 校验 SSE 断线重连横幅与自动重连。
func TestListSSEBannerAndThreeStates(t *testing.T) {
	html := readNew(t, listHTML)
	js := readNew(t, listJS)
	assertContainsAll(t, listHTML, html, []string{
		"reconnect-banner", "实时连接已断开，正在重连", "立即重连", `aria-live="assertive"`,
	})
	assertContainsAll(t, listJS, js, []string{
		"new EventSource('/api/v1/events')", "sseDisconnected", "reconnectDelay", "setTimeout",
	})
}

// TestDetailHistoryDescending 校验详情页两栏布局与配置历史倒序。
func TestDetailHistoryDescending(t *testing.T) {
	html := readNew(t, detailHTML)
	js := readNew(t, detailJS)
	assertContainsAll(t, detailHTML, html, []string{
		"detail-grid", "col-left", "col-right", "心跳时间线",
		"配置历史", "倒序", "history-list", "timeline",
	})
	assertContainsAll(t, detailJS, js, []string{
		"parseYamlDocs", "/history.yaml", "sort(function (a, b)", "event_id",
	})
}

// TestDetailDiffHighlightsFields 校验相邻版本字段级 diff 高亮。
func TestDetailDiffHighlightsFields(t *testing.T) {
	html := readNew(t, detailHTML)
	js := readNew(t, detailJS)
	css := readNew(t, detailCSS)
	assertContainsAll(t, detailHTML, html, []string{
		"diff-panel", "相邻版本字段级差异", "diffRows", "diff-old", "diff-new",
		"prev_yaml", "next_yaml", "显示全部字段",
	})
	assertContainsAll(t, detailJS, js, []string{
		"computeDiff", "flattenYAML", "toggleSelect", "selectedIds.length === 2",
		"'add'", "'remove'", "'change'",
	})
	assertContainsAll(t, detailCSS, css, []string{
		".diff-row.change", ".diff-row.add", ".diff-row.remove", "tabular-nums",
	})
}

// TestDetailWriteBackWithConflict 校验可编辑回写：inline 校验 +
// Idempotency-Key + expected_event_id + 409 两条路。
func TestDetailWriteBackWithConflict(t *testing.T) {
	html := readNew(t, detailHTML)
	js := readNew(t, detailJS)
	assertContainsAll(t, detailHTML, html, []string{
		`aria-invalid`, `aria-describedby`, `name="next_yaml"`, `name="requires_v"`,
		`name="operator"`, `name="expected_event_id"`, "conflict-panel",
		"查看差异", "重新提交", "待审批覆盖回写",
	})
	assertContainsAll(t, detailJS, js, []string{
		"Idempotency-Key", "expected_event_id", "validateForm", "r.status === 409",
		"'/config'", "resubmit", "viewConflictDiff", "newIdempotencyKey",
	})
}

// TestDetailRollbackRequiresTypedConfirm 校验回滚二次确认：
// 必须键入 endpoint_id 才可提交，且禁用浏览器原生弹窗。
func TestDetailRollbackRequiresTypedConfirm(t *testing.T) {
	html := readNew(t, detailHTML)
	js := readNew(t, detailJS)
	assertContainsAll(t, detailHTML, html, []string{
		"<dialog", "rollback-dialog", "rollbackTyped", `name="rollback_typed"`,
		`:aria-disabled="`, "确认回滚", "请键入终端编号", "toast-stack",
	})
	assertContainsAll(t, detailJS, js, []string{
		"showModal", "rollbackTyped !== this.endpointId", "confirmRollback", "closeRollback", "showToast",
	})
	for _, name := range []string{detailHTML, detailJS} {
		if m := reNativePopup.FindString(readNew(t, name)); m != "" {
			t.Errorf("%s: native popup API %q forbidden by UI baseline", name, m)
		}
	}
}

// TestDetailActionsAndIcons 校验 ≥3 操作动作与 SVG 图标（无 emoji）。
func TestDetailActionsAndIcons(t *testing.T) {
	html := readNew(t, detailHTML)
	for _, action := range []string{"筛选到本终端", "导出 history.yaml", "刷新心跳", "回滚到此版本", "标记待覆盖", "提交待覆盖"} {
		if !strings.Contains(html, action) {
			t.Errorf("detail.html: missing action %q", action)
		}
	}
	if strings.Count(html, "<symbol id=") < 8 {
		t.Errorf("detail.html: too few inline SVG symbols")
	}
}

// TestOnboardingRendersFromPolicyFile 校验守则弹窗从规则文件渲染、三组分组、
// Esc 关闭与焦点回收。
func TestOnboardingRendersFromPolicyFile(t *testing.T) {
	html := readNew(t, onboardingHTML)
	js := readNew(t, policyJS)
	assertContainsAll(t, onboardingHTML, html, []string{
		"onboarding-dialog", "<dialog", "必填字段", "常见拒因", "处理路径",
		"policy.required_fields", "policy.common_rejections", "policy.handling_paths",
		"我已阅读并确认", "enroll.html#field-", "重新查看守则",
	})
	assertContainsAll(t, policyJS, js, []string{
		"/rules/hospital_policy.yaml", "/rules/endpoint_classify.yaml",
		"parseCommentedJSON", "hospital_policy", "showModal", "addEventListener('close'",
		"focus", "sessionStorage",
	})
}

// TestOnboardingHandlesMissingPolicy 校验规则文件缺失时的可读错误态 + 重试。
func TestOnboardingHandlesMissingPolicy(t *testing.T) {
	html := readNew(t, onboardingHTML)
	js := readNew(t, policyJS)
	assertContainsAll(t, onboardingHTML, html, []string{
		"守则规则文件暂不可用", "error-code", "error-reason", "重试加载", "联系信息科",
	})
	assertContainsAll(t, policyJS, js, []string{
		"HTTP_", "POLICY_PARSE_ERROR", "缺失或格式错误", "loadPolicy",
	})
}

// TestUpgradePageListsAffectedEndpoints 校验升级页：missingFields / 迁移提示 /
// 受影响终端 / 两个操作入口 / 空态。
func TestUpgradePageListsAffectedEndpoints(t *testing.T) {
	html := readNew(t, upgradeHTML)
	js := readNew(t, policyJS)
	assertContainsAll(t, upgradeHTML, html, []string{
		"当前配置版本低于院内门限", "升级服务器", "查看受影响终端",
		"缺失字段", "migrationHints", "affectedEndpoints",
		"没有受影响的终端", "error-code", "重试",
	})
	assertContainsAll(t, policyJS, js, []string{
		"missingFields", "migrationHints", "affectedEndpoints", "UPGRADE_DATA",
		"upgrade.pin", "min_config_version", "/api/v1/endpoints", "requestUpgrade",
	})
}

// TestPanelPagesNoEmojiIcons 守住「禁止 emoji 当图标」硬约束。
func TestPanelPagesNoEmojiIcons(t *testing.T) {
	for rel, content := range readAllNew(t) {
		if m := reEmoji.FindString(content); m != "" {
			t.Errorf("%s: emoji character %q used as icon", rel, m)
		}
	}
}

// TestPanelPagesA11yAndMotion 校验七态中的 focus-visible / disabled、三态、
// reduced-motion 降级与数值列 tabular-nums。
func TestPanelPagesA11yAndMotion(t *testing.T) {
	for _, rel := range []string{tokensCSS, listCSS, detailCSS, policyCSS} {
		css := readNew(t, rel)
		if !strings.Contains(css, "prefers-reduced-motion") {
			t.Errorf("%s: missing prefers-reduced-motion block", rel)
		}
	}
	// 令牌文件提供焦点环变量，组件文件落实 focus-visible 可见样式。
	if !strings.Contains(readNew(t, tokensCSS), "--color-ring") {
		t.Errorf("tokens.css: missing --color-ring focus token")
	}
	for _, rel := range []string{listCSS, detailCSS, policyCSS} {
		css := readNew(t, rel)
		if !strings.Contains(css, "focus-visible") {
			t.Errorf("%s: missing focus-visible style", rel)
		}
	}
	for _, rel := range []string{listCSS, detailCSS, policyCSS} {
		css := readNew(t, rel)
		if !strings.Contains(css, "tabular-nums") {
			t.Errorf("%s: numeric columns lack tabular-nums", rel)
		}
	}
	// disabled 态与三态标记在渲染结果中可见。
	for _, rel := range []string{listHTML, detailHTML, onboardingHTML, upgradeHTML} {
		html := readNew(t, rel)
		if !strings.Contains(html, "disabled") {
			t.Errorf("%s: missing disabled state", rel)
		}
		if !strings.Contains(html, "<noscript>") {
			t.Errorf("%s: missing noscript degradation hint", rel)
		}
	}
}
