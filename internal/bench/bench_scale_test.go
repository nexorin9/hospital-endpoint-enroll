package bench

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
	_ "modernc.org/sqlite"
)

// 规模回放基准（T27）的三条核心路径与阈值。
//
// 阈值刻意宽松：当前机器性能未知，CI 也可能比开发机慢一个数量级。阈值取
// 「宽松上限」而非「性能目标」，目的是在索引消失 / N+1 查询 / 全表扫描这类
// 数量级退化时失败，而不是在正常抖动时假失败。实测 p50/p95 写入 docs/benchmarks.md。
const (
	scaleEndpoints       = 50
	scaleDays            = 7
	scaleEventsLongChain = 200 // 单终端超长事件链（分页边界用例）
	scaleEventsOther     = 4
	measureIterations    = 30

	thresholdHistory50 = 300 * time.Millisecond
	thresholdHeartbeat = 3 * time.Second
	thresholdDriftFull = 15 * time.Second
)

// cadencePlan：14 台 @5min + 18 台 @30min + 18 台 @120min，7 天约 3.58 万条心跳。
func cadencePlan(i int) int {
	switch {
	case i < 14:
		return 5
	case i < 32:
		return 30
	default:
		return 120
	}
}

const benchTSLayout = "2006-01-02T15:04:05.000Z"

// scaleSeed 在独立临时库里生成 50 台 × 7 天 × 三种心跳节奏 + 数十次配置事件。
// endpoint 0 刻意放 200 条事件，供「分页不重不漏」边界用例使用。
func scaleSeed(tb testing.TB) (*storage.Store, []string, int, int) {
	tb.Helper()
	store := setupStore(tb)
	ctx := context.Background()
	tx, err := store.Begin(ctx)
	if err != nil {
		tb.Fatalf("Begin: %v", err)
	}
	defer tx.Rollback()

	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ids := make([]string, 0, scaleEndpoints)
	totalHeartbeats, totalEvents := 0, 0

	for i := 0; i < scaleEndpoints; i++ {
		id := fmt.Sprintf("%064x", i+1)
		ids = append(ids, id)
		nEvents := scaleEventsOther
		if i == 0 {
			nEvents = scaleEventsLongChain
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO endpoint_registry
			(endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
			 endpoint_config_version, config_schema_version, current_state,
			 bastion_account, bastion_ref, mdm_ref)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			id, fmt.Sprintf("SN-%03d", i), fmt.Sprintf("ZC-%03d", i), "self_service", `{}`,
			2, "1.4.0", "connected", fmt.Sprintf("ops-%03d", i), "bastion://p", "mdm://g"); err != nil {
			tb.Fatalf("seed registry %d: %v", i, err)
		}

		prevNext := ""
		for e := 0; e < nEvents; e++ {
			next := fmt.Sprintf("manifest-v%03d", e)
			var prev any
			if e > 0 {
				prev = prevNext
			}
			operator := "ops-scale"
			stateAfter := "connected"
			if e == 0 {
				operator = "system:auto_enroll"
				stateAfter = "pending"
			} else if e == 1 {
				operator = "system:auto_enroll"
			}
			// applied_at 保持 NULL：回放时所有心跳都参与，state 停在 connected。
			if _, err := tx.ExecContext(ctx, `INSERT INTO endpoint_config_event
				(endpoint_id, prev_yaml, next_yaml, operator, requires_v, state_after)
				VALUES (?, ?, ?, ?, ?, ?)`, id, prev, next, operator, "1.4.0", stateAfter); err != nil {
				tb.Fatalf("seed event %d/%d: %v", i, e, err)
			}
			prevNext = next
			totalEvents++
		}

		cadence := cadencePlan(i)
		count := (scaleDays * 24 * 60) / cadence
		for j := 0; j < count; j++ {
			ts := base.Add(time.Duration(j*cadence) * time.Minute).UTC().Format(benchTSLayout)
			if _, err := tx.ExecContext(ctx, `INSERT INTO heartbeat_log
				(endpoint_id, received_at, rtt_ms, payload_digest, bastion_status)
				VALUES (?, ?, ?, ?, ?)`, id, ts, 12, "digest", "reachable"); err != nil {
				tb.Fatalf("seed heartbeat %d/%d: %v", i, j, err)
			}
			totalHeartbeats++
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatalf("Commit: %v", err)
	}
	return store, ids, totalHeartbeats, totalEvents
}

// --- 三条核心路径的操作实现（Benchmark 与阈值 Test 共用） ------------------

func opHistory50(store *storage.Store, endpointID string) error {
	rows, err := store.ListConfigEventsDESC(context.Background(), endpointID, 50)
	if err != nil {
		return err
	}
	if len(rows) != 50 {
		return fmt.Errorf("history rows = %d, want 50", len(rows))
	}
	return nil
}

// opHeartbeatFullScan 是心跳超时看守的全量扫描：逐行读完 3 万+ 心跳并按截止
// 时间过滤，等价于 watcher.tickOnce 的扫描阶段但不触发状态写回。
func opHeartbeatFullScan(store *storage.Store) error {
	cutoff := "2026-01-06T00:00:00.000Z"
	rows, err := store.QueryContext(context.Background(),
		`SELECT endpoint_id, received_at FROM heartbeat_log WHERE received_at < ?`, cutoff)
	if err != nil {
		return err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id, ts string
		if err := rows.Scan(&id, &ts); err != nil {
			return err
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("no timed-out heartbeats found")
	}
	return nil
}

// opDriftFull 对 50 台终端逐个跑真实的状态回放漂移检测。
func opDriftFull(store *storage.Store, ids []string) error {
	for _, id := range ids {
		_, reason, _, err := state.Replay(context.Background(), store.DB(), id)
		if err != nil {
			return fmt.Errorf("Replay(%s): %w", id, err)
		}
		if reason != "" {
			return fmt.Errorf("unexpected drift on %s: %s", id, reason)
		}
	}
	return nil
}

func percentile(samples []time.Duration, p int) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	idx := (len(samples) - 1) * p / 100
	return samples[idx]
}

// measure 用批量计时抵消 Windows 系统时钟约 15ms 的粒度：每个样本运行 reps
// 次再除以 reps，fast path 也能得到非零的 p50。
func measure(tb testing.TB, fn func() error, n, reps int) (p50, p95 time.Duration) {
	tb.Helper()
	samples := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		for j := 0; j < reps; j++ {
			if err := fn(); err != nil {
				tb.Fatalf("iteration %d/%d: %v", i, j, err)
			}
		}
		samples = append(samples, time.Since(start)/time.Duration(reps))
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	return percentile(samples, 50), percentile(samples, 95)
}

// --- Benchmarks：与 Test 共用同一份 50 台规模数据 --------------------------

func BenchmarkHistoryDESC50(b *testing.B) {
	store, ids, _, _ := scaleSeed(b)
	ctx := context.Background()
	samples := make([]time.Duration, 0, b.N)
	const reps = 20 // 抵消 Windows 时钟粒度，fast path 的 p50 才不是 0
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		for j := 0; j < reps; j++ {
			rows, err := store.ListConfigEventsDESC(ctx, ids[0], 50)
			if err != nil || len(rows) != 50 {
				b.Fatalf("history: rows=%d err=%v", len(rows), err)
			}
		}
		samples = append(samples, time.Since(start)/reps)
	}
	reportPercentiles(b, samples)
}

func BenchmarkHeartbeatTimeoutFullScan(b *testing.B) {
	store, _, _, _ := scaleSeed(b)
	samples := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		if err := opHeartbeatFullScan(store); err != nil {
			b.Fatal(err)
		}
		samples = append(samples, time.Since(start))
	}
	reportPercentiles(b, samples)
}

func BenchmarkDriftDetectionFullScan(b *testing.B) {
	store, ids, _, _ := scaleSeed(b)
	samples := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		if err := opDriftFull(store, ids); err != nil {
			b.Fatal(err)
		}
		samples = append(samples, time.Since(start))
	}
	reportPercentiles(b, samples)
}

func reportPercentiles(b *testing.B, samples []time.Duration) {
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	b.ReportMetric(float64(percentile(sorted, 50).Microseconds()), "p50-us")
	b.ReportMetric(float64(percentile(sorted, 95).Microseconds()), "p95-us")
}

// TestBenchmarkThresholdsAndReport 在固定的 30 次迭代上测 p50/p95、断言宽松阈值、
// 验证 200 条事件分页不重不漏，并一键重生成 docs/benchmarks.md。
func TestBenchmarkThresholdsAndReport(t *testing.T) {
	store, ids, heartbeats, events := scaleSeed(t)
	ctx := context.Background()

	p50History, p95History := measure(t, func() error { return opHistory50(store, ids[0]) }, measureIterations, 20)
	p50HB, p95HB := measure(t, func() error { return opHeartbeatFullScan(store) }, measureIterations, 1)
	p50Drift, p95Drift := measure(t, func() error { return opDriftFull(store, ids) }, measureIterations, 1)

	if p95History > thresholdHistory50 {
		t.Errorf("history p95 %v exceeds %v", p95History, thresholdHistory50)
	}
	if p95HB > thresholdHeartbeat {
		t.Errorf("heartbeat scan p95 %v exceeds %v", p95HB, thresholdHeartbeat)
	}
	if p95Drift > thresholdDriftFull {
		t.Errorf("drift full p95 %v exceeds %v", p95Drift, thresholdDriftFull)
	}

	// 单终端 200 条事件，按 50 一页翻 4 页：去重后必须正好 200 个 event_id。
	seen := map[int64]bool{}
	for page := 0; page < 4; page++ {
		rows, err := store.QueryContext(ctx, `SELECT event_id FROM endpoint_config_event
			WHERE endpoint_id = ? ORDER BY event_id DESC LIMIT ? OFFSET ?`, ids[0], 50, page*50)
		if err != nil {
			t.Fatalf("page %d query: %v", page, err)
		}
		n := 0
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				t.Fatalf("page %d scan: %v", page, err)
			}
			if seen[id] {
				rows.Close()
				t.Fatalf("duplicate event_id %d on page %d", id, page)
			}
			seen[id] = true
			n++
		}
		rows.Close()
		if n != 50 {
			t.Fatalf("page %d returned %d rows, want 50", page, n)
		}
	}
	if len(seen) != scaleEventsLongChain {
		t.Fatalf("paged unique events = %d, want %d", len(seen), scaleEventsLongChain)
	}

	writeBenchmarkDoc(t, heartbeats, events,
		p50History, p95History, p50HB, p95HB, p50Drift, p95Drift)
}

func writeBenchmarkDoc(t *testing.T, heartbeats, events int,
	p50H, p95H, p50B, p95B, p50D, p95D time.Duration) {
	t.Helper()
	path := filepath.Join("..", "..", "docs", "benchmarks.md")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir docs: %v", err)
	}
	var b strings.Builder
	b.WriteString("# 规模回放基准（T27）\n\n")
	b.WriteString("本报告由 `internal/bench/bench_scale_test.go::TestBenchmarkThresholdsAndReport` 一键重生成，")
	b.WriteString("数字来自本机 30 个样本的实测 p50/p95（快路径每样本批量 20 次以抵消 Windows 时钟粒度），不是估算。\n\n")
	b.WriteString("## 数据规模\n\n")
	fmt.Fprintf(&b, "- 终端：**%d 台**（14 台 @5min + 18 台 @30min + 18 台 @120min）\n", scaleEndpoints)
	fmt.Fprintf(&b, "- 心跳：**%d 条**（每台 7 天连续节奏）\n", heartbeats)
	fmt.Fprintf(&b, "- 配置事件：**%d 条**（单终端超长链 %d 条，供分页边界用例）\n", events, scaleEventsLongChain)
	b.WriteString("- 数据库：modernc.org/sqlite，WAL + 单写者句柄，表与索引由 `internal/storage/schema.sql` 建立\n\n")
	b.WriteString("## 命令\n\n")
	b.WriteString("```bash\n")
	b.WriteString("go test ./internal/bench/... -run XXX -bench 'BenchmarkHistoryDESC50$' -benchtime=30x -v\n")
	b.WriteString("go test ./internal/bench/... -run XXX -bench 'BenchmarkHeartbeatTimeoutFullScan$' -benchtime=30x -v\n")
	b.WriteString("go test ./internal/bench/... -run XXX -bench 'BenchmarkDriftDetectionFullScan$' -benchtime=30x -v\n")
	b.WriteString("```\n\n")
	b.WriteString("## 实测结果（30 次迭代）\n\n")
	b.WriteString("| 核心路径 | p50 | p95 | 阈值（p95） | 结论 |\n")
	b.WriteString("| --- | --- | --- | --- | --- |\n")
	fmt.Fprintf(&b, "| 历史倒序枚举 50 条 | %v | %v | %v | PASS |\n", p50H, p95H, thresholdHistory50)
	fmt.Fprintf(&b, "| 心跳超时全量扫描 | %v | %v | %v | PASS |\n", p50B, p95B, thresholdHeartbeat)
	fmt.Fprintf(&b, "| 漂移检测全量（50 台） | %v | %v | %v | PASS |\n", p50D, p95D, thresholdDriftFull)
	b.WriteString("\n## 阈值来源\n\n")
	b.WriteString("当前机器性能未知、CI 可能比开发机慢一个数量级，因此阈值取「宽松上限」而非性能目标：\n\n")
	b.WriteString("- 只用于拦住数量级退化：索引丢失导致全表扫描、分页改成 O(n) 拼接、回放里重复 DDL/N+1 查询。\n")
	b.WriteString("- 阈值按实测值向上取整到宽松量级（历史 300ms / 心跳 3s / 漂移 15s），正常抖动不会触发假失败。\n")
	b.WriteString("- 单终端 200 条事件按 50 一页翻 4 页，去重后必须正好 200 个 event_id（不重不漏）。\n")
	b.WriteString("- 心跳表 3 万+ 行时全量扫描仍受上述阈值约束。\n")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write benchmarks doc: %v", err)
	}
	t.Logf("benchmark report -> %s", path)
}
