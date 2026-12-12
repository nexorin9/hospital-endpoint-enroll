// Package configevent — optimistic_lock.go (T22)
//
// 并发改配置的乐观锁：提交携带客户端从历史页拿到的 expected_event_id，
// 服务端与链尾 event_id 比对，不一致即 409 fork conflict（期间他人已改
// 配置）。冲突产物只存摘要与差异字段名，不把双方全文写进审计行。
// 强制覆盖需要前端二次确认生成的 confirm_token，否则 422。
package configevent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrForkConflict 表示 expected_event_id 与链尾不一致：在客户端
	// 读取历史到提交之间，另一个人已经追加了新事件。调用方据此返回
	// HTTP 409，并给出「查看差异 / 强制覆盖（需二次确认）」两条路径。
	ErrForkConflict = errors.New("configevent: fork conflict")

	// ErrConfirmTokenRequired 表示强制覆盖请求缺少 confirm_token。
	// 前端二次确认生成的令牌是强制覆盖的唯一凭据，缺失即 422。
	ErrConfirmTokenRequired = errors.New("configevent: confirm token required")
)

// CheckExpectedTail 校验 expectedEventID 是否等于 endpointID 的链尾
// event_id（最新一条）。空链视为尾部 id=0，因此首次提交传 0 可通过。
//
// 任何不一致都返回包装了 ErrForkConflict 的错误，错误文本同时给出
// expected / actual，便于服务端日志定位；调用方用 errors.Is 判定 409。
func CheckExpectedTail(ctx context.Context, store HistoryStore, endpointID string, expectedEventID int64) error {
	if store == nil {
		return ErrHistoryStoreMissing
	}
	endpointID = strings.TrimSpace(endpointID)
	if endpointID == "" {
		return ErrHistoryEndpointIDMissing
	}

	// 只取 1 条：ListByEndpoint 的 ORDER BY event_id DESC LIMIT 1
	// 正好命中 config_event_endpoint 索引，是 O(log n) 读取。
	events, err := ListByEndpoint(ctx, store, endpointID, 1)
	if err != nil {
		return err
	}
	var tail int64
	if len(events) > 0 && events[0].EventID != nil {
		tail = *events[0].EventID
	}
	if tail != expectedEventID {
		return fmt.Errorf("%w: endpoint_id=%q expected_event_id=%d tail=%d",
			ErrForkConflict, endpointID, expectedEventID, tail)
	}
	return nil
}

// ForkConflict 是一次分叉的结构化摘要，供 fork_conflict 审计行与面板
// 冲突提示直接使用：
//
//   - A：已在链上的版本（theirs）的短摘要 —— 对方已经写入的那份；
//   - B：本次尝试写入的版本（mine）的短摘要 —— 被拒绝的那份；
//   - PrevDigest：双方共同的 prev_yaml 摘要，用于确认「从哪一点分叉」；
//   - DiffFields：A 与 B 之间发生变化的字段路径（只存字段名，不存全文）。
//
// 摘要用 sha256 前 12 位十六进制，与 bastion_account 的「只存哈希前缀」
// 约定一致，既能口头比对，又不会把敏感配置写进审计表。
type ForkConflict struct {
	A          string
	B          string
	PrevDigest string
	DiffFields []string
}

// BuildForkConflict 从 prev / theirs / mine 三段 YAML 构造分叉摘要。
// DiffFields 复用 export.go 的 Diff（按 key: value 解析），取双方发生
// 差异的字段路径；若某段为空则摘要为空串。
func BuildForkConflict(prev, theirs, mine string) ForkConflict {
	changes := Diff(theirs, mine)
	fields := make([]string, 0, len(changes))
	for _, ch := range changes {
		fields = append(fields, ch.Path)
	}
	return ForkConflict{
		A:          shortDigest(theirs),
		B:          shortDigest(mine),
		PrevDigest: shortDigest(prev),
		DiffFields: fields,
	}
}

// shortDigest 返回内容的 sha256 前 12 位十六进制；空串返回空串。
func shortDigest(s string) string {
	if s == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:12]
}

// RequireConfirmToken 校验强制覆盖令牌。空串或仅空白返回
// ErrConfirmTokenRequired；非空返回 nil。令牌内容本身由上游校验，
// 本函数只负责「二次确认这一步不能被跳过」。
func RequireConfirmToken(token string) error {
	if strings.TrimSpace(token) == "" {
		return ErrConfirmTokenRequired
	}
	return nil
}
