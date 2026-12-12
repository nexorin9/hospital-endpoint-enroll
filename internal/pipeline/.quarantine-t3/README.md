# 隔离区：任务 3 首次落盘的 pipeline 实现

这里存放的是任务 3 **第一次**落盘的 13 个 `internal/pipeline` 文件。它们没有对上任务 2
真正交付的 `internal/storage` API，因此被移到这里保留，而不是删掉。

Go 会跳过以 `.` 或 `_` 开头的目录，所以这个目录里的代码**不参与** `go build ./...`、
`go vet ./...` 和 `go test ./...`，也不会污染后续任务的编译。

## 为什么移走

首轮实现是照着 task.json 的文字（而不是当时磁盘上真实的 `storage` 包）写的，签名与
任务 2 实际交付的对不上：

| 首轮假设 | 任务 2 实际交付 |
|---|---|
| `store.Begin(ctx)` 开事务 | `storage.Store` 封装连接，无 `Begin` |
| `store.DB()` 取裸 `*sql.DB` | `storage.Store` 只暴露方法（`UpsertEndpoint` / `AppendConfigEvent` / `ListConfigEventsDESC` …） |
| `internal/manifest.Manifest` 独立类型 | manifest 在 `internal/pipeline` 内以 `map[string]any` + 规范化 YAML 落库 |
| `PipelineOptions` 一等参数 | task.json 规定 `EnrollOptions` **只**有 `Requires` / `StatusFn` 两个字段 |
| `ReadInventory(ctx, serial, asset)` | `ReadInventory(ctx, serial, asset, inv InventoryReader)`，可注入 reader |
| `fn func(step string)` 单参回调 | `StatusFn(step string, ok bool, detail string) error`，且每段进出各回调一次 |

## 保留价值

- `samples.go` 里的样例设备数据被本轮 `examples/inventory.sample.json` 取代，但
  `manifest.go` 记录的 manifest 字段命名仍是后续任务 4–7 解析阶段的对照参考。
- `transform.go` / `classify.go` 记录了分类与适配两段的接口形状，任务 4 起按
  `ErrStageNotImplemented` 占位的签名继续演进。

## 处理方式

任务 4 起，`InferEndpointManifest` / `Classify` / `NewEndpointTransform` 的真实实现
从本目录取用思路重写到 `internal/pipeline/*.go` 上；本目录在发布前清理任务里移除。