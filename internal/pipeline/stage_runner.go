package pipeline

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// stage_runner.go — T17：段级执行器与断点续跑。
//
// Enroll 的五段流水线要么整段跑完，要么整段失败。现场问题是：堡垒机侧超时后
// 运维重跑一次，前四段（指纹、manifest、分类、适配）明明已经成功并且产物没变，
// 却仍要重新算一遍；更糟的是重跑时若外设清单变了，前四段的结果可能与上一次
// 写入的 manifest 不一致。Runner 把每一段的尝试记进 pipeline_stage_run，
// 用 (endpoint_id, stage, manifest_digest) 作为幂等键：
//   - 同 digest 已有 ok 行 → ShouldSkip 返回 true，调用方跳过该段；
//   - digest 变了 → 没有任何 ok 行命中，全部重跑。
//
// 注意：Runner 只负责「记录与判定」，不替调用方执行业务逻辑。传进来的
// StageFunc 才是真正的一段工作；这样它需要哪些上下文、产生哪些产物，都由
// 调用方决定，Runner 不碰 manifest 的具体字段。

// StageFunc 是一段流水线工作。ctx 由 RunStage 透传，便于取消。
type StageFunc func(ctx context.Context) error

// StageResult 是一段执行的可观测结果，返回值与写库内容一一对应。
type StageResult struct {
	Stage     string
	Status    string // ok / failed / skipped
	LatencyMS int64
	ErrorCode string // 失败码；成功为空
}

// StageDB 是 Runner 需要的最小数据库能力。*sql.DB、storage.Store、*sql.Tx
// 都满足；用接口而不是具体类型是为了能在单测里塞轻量 stub。
type StageDB interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Runner 记录段级尝试，并提供断点续跑判定。零值 Runner 可用但 refuses
// 所有写操作（Store 为 nil）——显式构造 NewRunner 是推荐路径。
type Runner struct {
	Store StageDB

	// ManifestDigest 是本轮流水线产物的摘要。RunStage 把它写进
	// pipeline_stage_run.manifest_digest；digest 变化自然使旧 ok 行不再命中。
	// 用 SetManifestDigest 修改，不要在多轮流水线之间复用同一个 Runner 实例。
	ManifestDigest string
}

// NewRunner 用给定 store 构造 Runner。
func NewRunner(store StageDB) *Runner { return &Runner{Store: store} }

// SetManifestDigest 设置本轮 manifest 摘要，返回 Runner 方便链式调用。
func (r *Runner) SetManifestDigest(digest string) *Runner {
	if r != nil {
		r.ManifestDigest = digest
	}
	return r
}

// errorCoded 是业务错误可以实现的接口：给出稳定的机器可读错误码，
// 避免把 err.Error() 这种带变量内容的文本写进 error_code 列。
type errorCoded interface {
	ErrorCode() string
}

const (
	// StageStatusOK 表示一段成功完成。
	StageStatusOK = "ok"
	// StageStatusFailed 表示一段失败；ErrorCode 记录原因。
	StageStatusFailed = "failed"
	// StageStatusSkipped 表示命中断点续跑条件而被跳过。
	StageStatusSkipped = "skipped"
)

// ErrStageCodeDefault 是未实现 ErrorCode() 的错误落库时使用的兜底码。
const ErrStageCodeDefault = "E_STAGE_FAILED"

// RunStage 执行 fn 并把一次尝试写进 pipeline_stage_run。
//
// 返回值 (result, err)：err 是 fn 的原始错误（便于调用方 errors.Is 判断），
// 无论成功失败都会尽量写一行审计；写库失败时 err 会被包装成包含写库原因的
// 错误，避免「业务成功了但断点记录丢了」被静默吞掉。
func (r *Runner) RunStage(ctx context.Context, endpointID, stage string, attempt int, fn StageFunc) (StageResult, error) {
	res := StageResult{Stage: stage, Status: StageStatusFailed}
	if r == nil || r.Store == nil {
		return res, errors.New("pipeline: Runner.RunStage: store is nil")
	}
	if endpointID == "" || stage == "" {
		return res, errors.New("pipeline: Runner.RunStage: endpoint_id and stage are required")
	}
	if attempt < 1 {
		attempt = 1
	}

	start := time.Now()
	var runErr error
	if fn != nil {
		runErr = fn(ctx)
	}
	res.LatencyMS = time.Since(start).Milliseconds()

	if runErr == nil {
		res.Status = StageStatusOK
	} else {
		var coded errorCoded
		if errors.As(runErr, &coded) && coded.ErrorCode() != "" {
			res.ErrorCode = coded.ErrorCode()
		} else {
			res.ErrorCode = ErrStageCodeDefault
		}
	}

	_, writeErr := r.Store.ExecContext(ctx, `
		INSERT INTO pipeline_stage_run
		    (endpoint_id, stage, attempt, status, latency_ms, error_code, manifest_digest)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		endpointID, stage, attempt, res.Status, res.LatencyMS,
		nullIfEmpty(res.ErrorCode), nullIfEmpty(r.ManifestDigest))
	if writeErr != nil {
		return res, fmt.Errorf("pipeline: Runner.RunStage: record stage run: %w (stage error: %v)", writeErr, runErr)
	}
	return res, runErr
}

// SkipStage 写一行 skipped 结果，供调用方在 ShouldSkip=true 时留下可审计痕迹。
func (r *Runner) SkipStage(ctx context.Context, endpointID, stage string, attempt int) (StageResult, error) {
	res := StageResult{Stage: stage, Status: StageStatusSkipped}
	if r == nil || r.Store == nil {
		return res, errors.New("pipeline: Runner.SkipStage: store is nil")
	}
	if attempt < 1 {
		attempt = 1
	}
	_, err := r.Store.ExecContext(ctx, `
		INSERT INTO pipeline_stage_run
		    (endpoint_id, stage, attempt, status, latency_ms, error_code, manifest_digest)
		VALUES (?, ?, ?, ?, 0, NULL, ?)`,
		endpointID, stage, attempt, StageStatusSkipped, nullIfEmpty(r.ManifestDigest))
	return res, err
}

// ShouldSkip 报告 (endpointID, stage, digest) 是否已有成功记录。
//
// digest 参数显式传入而不是从 Runner 读：调用方可以用同一个 Runner 比较多个
// 候选 digest，判断是否发生了「产物变更 → 全量重跑」。空 digest 只匹配
// 空 digest 的历史行，不会误命中带 digest 的旧记录。
func (r *Runner) ShouldSkip(ctx context.Context, endpointID, stage, manifestDigest string) (bool, error) {
	if r == nil || r.Store == nil {
		return false, errors.New("pipeline: Runner.ShouldSkip: store is nil")
	}
	var n int
	err := r.Store.QueryRowContext(ctx, `
		SELECT COUNT(*)
		FROM pipeline_stage_run
		WHERE endpoint_id = ? AND stage = ? AND status = ? AND manifest_digest IS ?`,
		endpointID, stage, StageStatusOK, nullIfEmpty(manifestDigest)).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("pipeline: Runner.ShouldSkip: query: %w", err)
	}
	return n > 0, nil
}

// ResumeTokenFromDB 基于最近一条（成功或失败）段记录生成续跑 token，
// 形如 "endpointID:stage:status:attempt"。没有记录时返回 "endpointID:start"。
// 与 ResumeToken 的区别是这里带 ctx 与错误返回，适合严谨的服务端调用路径。
func (r *Runner) ResumeTokenFromDB(ctx context.Context, endpointID string) (string, error) {
	if r == nil || r.Store == nil {
		return "", errors.New("pipeline: Runner.ResumeTokenFromDB: store is nil")
	}
	var stage, status string
	var attempt int
	err := r.Store.QueryRowContext(ctx, `
		SELECT stage, status, attempt
		FROM pipeline_stage_run
		WHERE endpoint_id = ?
		ORDER BY id DESC LIMIT 1`, endpointID).Scan(&stage, &status, &attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return endpointID + ":start", nil
	}
	if err != nil {
		return "", fmt.Errorf("pipeline: Runner.ResumeTokenFromDB: query: %w", err)
	}
	return strings.Join([]string{endpointID, stage, status, strconv.Itoa(attempt)}, ":"), nil
}

// ResumeToken 是 ResumeTokenFromDB 的便捷形式，用 context.Background()。
// 签名刻意不带 ctx/error：面板侧的「继续上次」按钮只需要一个可显示、可比较
// 的短串；需要严谨错误处理的路径用 ResumeTokenFromDB。
func (r *Runner) ResumeToken(endpointID string) string {
	tok, err := r.ResumeTokenFromDB(context.Background(), endpointID)
	if err != nil {
		return endpointID + ":unknown"
	}
	return tok
}

// nullIfEmpty 把空串转成 SQL NULL，使 error_code / manifest_digest 列在无值
// 时保持 NULL 而不是空串，符合 schema 的语义（也便于 IS ? 查询）。
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
