# 隔离区：任务 3 首次落盘的 CLI 冒烟测试

`cli_smoke_test.go` 是任务 3 第一次落盘的 CLI 端到端测试。它断言的是首轮那个
7 参数版本的 `pipeline.Enroll(ctx, req, opts, writer, tx, status, ...)`，与本轮
`Enroll(ctx, EnrollRequest, EnrollOptions, *storage.Store)` 的签名不兼容，因此移到这里保留。

同样地，Go 会跳过以 `.` 开头的目录，所以它不在 `go test ./cmd/...` 的编译范围内。

## 本轮替代物

等价的覆盖已由 `cmd/agent/enroll_cli_test.go` 重新写就，并且更贴 task.json 的自检命令：

- `TestEnrollSelfCheckEndToEnd` —— 跑 task 3 原文那条 `enroll` 命令，断言 exit 0、
  stdout 打出 `endpoint_id=` / `endpoint_config_version=1` / `state=pending` /
  `config_event_prev_yaml=NULL`，并直接查库确认 `endpoint_registry` 1 行、
  `endpoint_config_event` 1 行且 `prev_yaml` 为 SQL NULL。
- `TestEnrollRejectsMissingFlagsAndBadClass` —— 6 类非法输入必须非零退出且不写库。
- `TestEnrollExitCodeSeparatesUsageFromRuntime` —— 缺参数退出 2（用法错），
  设备不在清单退出 1（运行错），方便封装脚本只靠退出码分支。
- `TestNotImplementedSubcommandsFailLoudly` —— `serve` / `rollback` / `doctor`
  在本构建里必须响亮地失败，而不是静默空转。
- `TestHelpAndVersion` —— `help` / `version` / 未知子命令的退出码与文案。

## 处理方式

发布前清理任务移除本目录。