# 规模回放基准（T27）

本报告由 `internal/bench/bench_scale_test.go::TestBenchmarkThresholdsAndReport` 一键重生成，数字来自本机 30 个样本的实测 p50/p95（快路径每样本批量 20 次以抵消 Windows 时钟粒度），不是估算。

## 数据规模

- 终端：**50 台**（14 台 @5min + 18 台 @30min + 18 台 @120min）
- 心跳：**35784 条**（每台 7 天连续节奏）
- 配置事件：**396 条**（单终端超长链 200 条，供分页边界用例）
- 数据库：modernc.org/sqlite，WAL + 单写者句柄，表与索引由 `internal/storage/schema.sql` 建立

## 命令

```bash
go test ./internal/bench/... -run XXX -bench 'BenchmarkHistoryDESC50$' -benchtime=30x -v
go test ./internal/bench/... -run XXX -bench 'BenchmarkHeartbeatTimeoutFullScan$' -benchtime=30x -v
go test ./internal/bench/... -run XXX -bench 'BenchmarkDriftDetectionFullScan$' -benchtime=30x -v
```

## 实测结果（30 次迭代）

| 核心路径 | p50 | p95 | 阈值（p95） | 结论 |
| --- | --- | --- | --- | --- |
| 历史倒序枚举 50 条 | 209.715µs | 236.81µs | 300ms | PASS |
| 心跳超时全量扫描 | 70.1662ms | 76.335ms | 3s | PASS |
| 漂移检测全量（50 台） | 86.6754ms | 94.5134ms | 15s | PASS |

## 阈值来源

当前机器性能未知、CI 可能比开发机慢一个数量级，因此阈值取「宽松上限」而非性能目标：

- 只用于拦住数量级退化：索引丢失导致全表扫描、分页改成 O(n) 拼接、回放里重复 DDL/N+1 查询。
- 阈值按实测值向上取整到宽松量级（历史 300ms / 心跳 3s / 漂移 15s），正常抖动不会触发假失败。
- 单终端 200 条事件按 50 一页翻 4 页，去重后必须正好 200 个 event_id（不重不漏）。
- 心跳表 3 万+ 行时全量扫描仍受上述阈值约束。
