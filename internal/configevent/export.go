// Package configevent — export.go (T8 / T23)
//
// StreamYAML 把某台终端的审计链导出为可直接 diff / grep 的 YAML 流；
// Diff 把两段 manifest 按「key: value」逐字段比对，给面板与 LLM 共用的
// 结构化差异产物。两者都不引入新的第三方依赖：YAML 的语法闭集很小
// （普通标量 / 双引号标量 / 块标量 / null / --- 分隔），手写即可覆盖。
//
// 事件的枚举复用 history.go 的 ListByEndpoint，因此导出顺序与面板的
// 「变更历史」一致：event_id 倒序（最新在前），一次最多取 1000 条。
package configevent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// exportLimit 是一次导出允许读取的最大事件数。与面板历史页的
// 「最近 N 条」语义一致；1000 足以覆盖单台终端的实际审计链长度，
// 同时给 SQL 的 LIMIT 一个确定上界（防止误导出全表）。
const exportLimit = 1000

// blockScalarThreshold 是「单行但很长」的值改用块标量的阈值（字符数）。
// 块标量让HistoryYaml 的可读性不因一行上千字符而崩坏，也便于按行 diff。
const blockScalarThreshold = 120

// ErrExportWriterMissing 是 StreamYAML 收到 nil writer 时的错误。
var ErrExportWriterMissing = errors.New("configevent: export: writer is required")

// FieldChange 是一个字段级差异。Before / After 为空串分别表示「新增」/
// 「删除」；调用方据此在面板上高亮为绿色 / 红色 / 黄色。
type FieldChange struct {
	Path   string
	Before string
	After  string
}

// StreamYAML 按 event_id 倒序把 endpointID 的事件写成 YAML 流。
//
// 每条事件输出的字段（顺序固定）：
//
//	event_id / operator / requires_v / state_after /
//	ack_at / applied_at / prev_yaml / next_yaml
//
// 值形态约定：
//   - 多行或超过 blockScalarThreshold 的字符串 → 块标量；
//     以 \n 结尾用 `|`，不以 \n 结尾用 `|-`，保证 yaml.v3 往返相等；
//   - 空字符串 / nil 指针 → 显式 `null`；
//   - 时间 → RFC3339 双引号字符串；
//   - 普通字符串 → 只有包含 YAML 敏感字符时才加双引号。
//
// 事件之间用单独一行的 `---` 分隔（n 条事件产生 n-1 个分隔符）。
func StreamYAML(ctx context.Context, store HistoryStore, endpointID string, w io.Writer) error {
	if store == nil {
		return ErrHistoryStoreMissing
	}
	if w == nil {
		return ErrExportWriterMissing
	}
	events, err := ListByEndpoint(ctx, store, endpointID, exportLimit)
	if err != nil {
		return err
	}

	// 先写进内存 buffer 再一次性交给 w：每条事件的格式是固定的小块，
	// 避免把大量微小 Write 调用压到调用方（可能是 HTTP response writer）。
	var out strings.Builder
	for i, evt := range events {
		if i > 0 {
			out.WriteString("---\n")
		}
		if err := writeEventYAML(&out, evt); err != nil {
			return err
		}
	}
	_, err = io.WriteString(w, out.String())
	return err
}

func writeEventYAML(out *strings.Builder, evt EndpointConfigEvent) error {
	writeID(out, "event_id", evt.EventID)
	writeString(out, "operator", evt.Operator)
	writeString(out, "requires_v", evt.RequiresV)
	writeString(out, "state_after", evt.StateAfter)
	writeTime(out, "ack_at", evt.AckAt)
	writeTime(out, "applied_at", evt.AppliedAt)
	if evt.PrevYAML == nil {
		out.WriteString("prev_yaml: null\n")
	} else {
		writeString(out, "prev_yaml", *evt.PrevYAML)
	}
	writeString(out, "next_yaml", evt.NextYAML)
	return nil
}

func writeID(out *strings.Builder, key string, id *int64) {
	if id == nil {
		fmt.Fprintf(out, "%s: null\n", key)
		return
	}
	fmt.Fprintf(out, "%s: %d\n", key, *id)
}

func writeTime(out *strings.Builder, key string, t *time.Time) {
	if t == nil || t.IsZero() {
		fmt.Fprintf(out, "%s: null\n", key)
		return
	}
	fmt.Fprintf(out, "%s: %s\n", key, strconv.Quote(t.UTC().Format(time.RFC3339)))
}

// writeString 按值的形态选择普通标量 / 双引号标量 / 块标量。
func writeString(out *strings.Builder, key, value string) {
	if value == "" {
		fmt.Fprintf(out, "%s: null\n", key)
		return
	}
	if needsBlockScalar(value) {
		writeBlockScalar(out, key, value)
		return
	}
	fmt.Fprintf(out, "%s: %s\n", key, yamlPlainScalar(value))
}

func needsBlockScalar(value string) bool {
	return strings.Contains(value, "\n") || strings.Contains(value, "\r") || len(value) > blockScalarThreshold
}

// writeBlockScalar 输出 `|` / `|-` 块标量。缩进固定为两个空格；
// 值里的每一行都缩进，空行写成两个空格（YAML 块标量允许空行只有缩进）。
func writeBlockScalar(out *strings.Builder, key, value string) {
	indicator := "|"
	if !strings.HasSuffix(value, "\n") {
		indicator = "|-"
	}
	fmt.Fprintf(out, "%s: %s\n", key, indicator)
	// 统一按 \n 切行；\r\n 中的 \r 会被 TrimRight 去掉，避免写入
	// 不可见的回车字符导致 yaml.v3 解析出带 \r 的字符串。
	lines := strings.Split(strings.TrimSuffix(value, "\n"), "\n")
	for _, line := range lines {
		line = strings.TrimSuffix(line, "\r")
		if line == "" {
			out.WriteString("  \n")
			continue
		}
		out.WriteString("  ")
		out.WriteString(line)
		out.WriteByte('\n')
	}
}

// yamlPlainScalar 判断一个字符串能否不加引号直接作 YAML 标量。
// 不能的情况包括：保留字、以敏感字符开头、含 ": " / " #"、首尾空白、
// 看起来像数字或布尔值。其余情况原样输出，便于 grep。
func yamlPlainScalar(s string) string {
	if s != strings.TrimSpace(s) {
		return strconv.Quote(s)
	}
	lower := strings.ToLower(s)
	switch lower {
	case "null", "~", "true", "false", "yes", "no", "on", "off":
		return strconv.Quote(s)
	}
	if _, err := strconv.ParseFloat(s, 64); err == nil {
		return strconv.Quote(s)
	}
	first := s[0]
	if strings.ContainsRune("-?:,[]{}#&*!|>'\"%@`", rune(first)) {
		return strconv.Quote(s)
	}
	if strings.Contains(s, ": ") || strings.Contains(s, " #") {
		return strconv.Quote(s)
	}
	return s
}

// Diff 按行解析 `key: value`（忽略空行与 # 注释行），逐字段比较
// prev / next，返回新增（Before 为空）、删除（After 为空）与改值三类
// 差异。结果按 Path 字典序排列，保证面板与报告输出稳定。
//
// 目前只解析顶层键：manifest 的嵌套结构在持久化前已经拍平成
// `a.b.c: value` 形式的键路径，逐行解析即可拿到完整路径。
func Diff(prev, next string) []FieldChange {
	before := parseFields(prev)
	after := parseFields(next)

	paths := make([]string, 0, len(before)+len(after))
	seen := make(map[string]struct{}, len(before)+len(after))
	for p := range before {
		paths = append(paths, p)
		seen[p] = struct{}{}
	}
	for p := range after {
		if _, ok := seen[p]; !ok {
			paths = append(paths, p)
			seen[p] = struct{}{}
		}
	}
	sortStrings(paths)

	changes := make([]FieldChange, 0, len(paths))
	for _, p := range paths {
		b, inBefore := before[p]
		a, inAfter := after[p]
		switch {
		case !inBefore:
			changes = append(changes, FieldChange{Path: p, After: a})
		case !inAfter:
			changes = append(changes, FieldChange{Path: p, Before: b})
		case b != a:
			changes = append(changes, FieldChange{Path: p, Before: b, After: a})
		}
	}
	return changes
}

// parseFields 把逐行 `key: value` 文本解析成键 → 值映射。同一键
// 出现多次时取最后一次（与常见配置覆盖语义一致）。
func parseFields(s string) map[string]string {
	fields := make(map[string]string)
	for _, line := range strings.Split(s, "\n") {
		line = strings.TrimSuffix(line, "\r")
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		idx := strings.IndexByte(line, ':')
		if idx < 0 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		if key == "" {
			continue
		}
		fields[key] = strings.TrimSpace(line[idx+1:])
	}
	return fields
}

// sortStrings 是插入排序：Diff 的输入规模是 manifest 的字段数（几十个），
// 直接内联比引入 sort 包更轻，且避免与其他文件的导入产生耦合。
func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}
