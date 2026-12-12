// Package configversion — redirect.go (T7)
//
// MIN_CONFIG_VERSION 的「面板重定向」服务端判定。旧版本终端打开面板时
// 被强制切到「需要升级」页（/upgrade.html），且不能靠手改前端 JS 绕过：
// 服务端用同一套 IsBelowVersion 比较，并在需要升级时返回 426 语义码。
//
// 这里刻意复用 requires.go 的 LoadMinConfigVersion / IsBelowVersion，
// 不另起一套比较逻辑——Go 端与面板 app.js 的 isBelow 必须保持一致。
package configversion

// StatusUpgradeRequired 是 HTTP 426 Upgrade Required。面板 handler 在
// NeedsUpgrade 为真时以此状态码响应（并带 RedirectHint 的 JSON），
// 前端据此跳转 /upgrade.html，而不是靠 200 + 前端 alert 提示。
const StatusUpgradeRequired = 426

// upgradeURL 是升级页的固定路径。常量集中在一处，避免 handler 里的
// 模板与这里各写一份后漂移。
const upgradeURL = "/upgrade.html"

// NeedsUpgrade 报告当前客户端 schema 版本是否需要升级。
//
// 语义与 IsBelowVersion 一致：
//   - MIN_CONFIG_VERSION 为空 / 只含空白时视为「无门槛」，返回 false；
//   - current 低于下限返回 true；
//   - 版本串非法时也返回 false（不把「解析不了」当成「需要升级」，
//     解析错误由入口处的校验逻辑按 ErrInvalidVersion 报告）。
//
// 之所以忽略 IsBelowVersion 的 error，是因为这里只需要一个布尔开关；
// 需要区分「非法版本」与「确实过低」的调用方应直接调用 IsBelowVersion。
func NeedsUpgrade(current string) bool {
	min := LoadMinConfigVersion()
	if min == "" {
		return false
	}
	below, err := IsBelowVersion(current, min)
	if err != nil {
		return false
	}
	return below
}

// RedirectHint 返回升级页需要的结构化上下文。字段固定为：
//
//	upgrade_required bool   —— 是否需要升级
//	current          string —— 终端上报的 schema 版本
//	min_required     string —— MIN_CONFIG_VERSION 原值（空 = 无门槛）
//	upgrade_url      string —— 固定 "/upgrade.html"
//
// 无论是否需要升级都返回完整结构，便于面板在「无需升级」时也拿到
// 同一份数据渲染状态条，避免前端对 null 做特殊处理。
func RedirectHint(current string) map[string]any {
	min := LoadMinConfigVersion()
	return map[string]any{
		"upgrade_required": NeedsUpgrade(current),
		"current":          current,
		"min_required":     min,
		"upgrade_url":      upgradeURL,
	}
}
