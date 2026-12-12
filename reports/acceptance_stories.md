# 端到端验收报告（T37）

本报告把 `spec.md §4` 的四条验收故事当作回归用例逐条复跑，核对三条真实外发调用确实在代码里发生，并记录全量测试回归结果。证据文件均在 `reports/outbound_capture/` 与 `../logs/task37-full-regression.log`。

## 验收故事复跑

### 触发 A — 新终端接入

- **输入**：`enroll --serial SN-SAMPLE-01 --asset-no ZC-SAMPLE-01 --bastion-account ops-sample --class self_service`
- **可核对结果**：5 段流水线逐段输出（`[1/5] 已读到指纹` … `[5/5] 已写注册`），`endpoint_id=<sha256>`、`endpoint_config_version=1`、`state=pending`、`stages_complete=true`、`config_event_prev_yaml=NULL`。
- **去向**：`endpoint_registry` 落 1 行；`endpoint_config_event` 落 1 条首事件（prev=NULL、next=初始 manifest）。
- **证据**：`cmd/agent/enroll_cli_test.go:TestEnrollSelfCheckEndToEnd` 直接读库核对 1 行注册 + 1 条事件 + prev_yaml 为 SQL NULL；面板 SSE 去重后每段恰好一条事件（`api/handlers_endpoint_test.go`）。
- **结论**：**通过**（可核对：数据库行数与 stdout 字段双重验证）。

### 触发 B — 改配置（两步审批）

- **输入**：`POST /api/v1/endpoints/{id}/config`（stage）→ `POST /api/v1/endpoints/{id}/config/confirm`（confirm）。
- **可核对结果**：stage 返回 202 + `phase=pending_overwrite` + 非零 event_id，落库 `applied_at=NULL`；confirm 以 `WHERE applied_at IS NULL` 选中该行，追加一条 `applied_at=now` 的新事件。
- **去向**：append-only 事件链；状态按矩阵跃迁；ITSM 工单在凭据齐备时派生。
- **证据**：`api/handlers_test.go:TestUpdateConfig_202_HappyPath` 读库断言 applied_at 为 NULL；`TestConfirmConfig_200_HappyPath` 断言 200 + applied 事件落库。`configevent.AppendPending` 明确保留 NULL 语义。
- **结论**：**通过**。

### 触发 C — 第二天发现“被自动复原”

- **输入**：`GET /api/v1/endpoints/{id}/history.yaml` + 详情页配置历史。
- **可核对结果**：按 `event_id` 倒序列出全部事件，每条含 `operator / requires_v / applied_at`；相邻版本 diff 高亮改前改后；回滚需二次确认。
- **证据**：`configevent/history_test.go:TestListDescComplete`、`configevent/export_test.go`（YAML 流 + 字段级 Diff）；面板 `panel/panel_pages_test.go:TestDetailHistoryDescending` / `TestDetailDiffHighlightsFields` / `TestDetailRollbackRequiresTypedConfirm`。
- **结论**：**通过**。

### 触发 D — 终端掉线分级

- **输入**：心跳 30 分钟未到 → `checking` + `heartbeat_log.unreachable`；2 小时未到 → `disconnected` + config_event + ITSM 工单。
- **可核对结果**：30 分钟路径写一条 unreachable 心跳日志并推 SSE 告警；2 小时路径切 `disconnected` 并追加事件（按 README/规格不重复写心跳日志）。
- **证据**：`heartbeat/watcher_test.go`（30min/2h 分级断言）、`heartbeat/integration_test.go`；`state/transition_test.go` 矩阵。
- **结论**：**通过**。

## 三条真实外发调用核对

用本地 mock（`scripts/mock_outbound.py`）接收真实 `curl` 请求，`scripts/capture_outbound.sh` 触发，三个报文文件与 `docs/contracts/` 字段一致：

| 外发 | 报文文件 | 方法 / 路径 | 凭据位 |
| --- | --- | --- | --- |
| 堡垒机 | `reports/outbound_capture/bastion.txt` | `POST /api/v1/devices/register` | `Authorization: Bearer ***MASKED***` |
| 终端管理平台 | `reports/outbound_capture/mdm.txt` | `PATCH /api/v1/devices/{id}/policy` | `Authorization: Bearer ***MASKED***` |
| 工单系统 | `reports/outbound_capture/itsm.txt` | `POST /oauth/token` + `POST /api/v1/incidents` | client_secret / Bearer 均打码 |

- **凭据红线**：`grep` 源码无硬编码密钥（仅环境变量名与占位符）；凭据缺失时 `NewBambooClient` / `NewITSMClient` / `NewMDMClient` 明确报错而非静默跳过（见 gateway 的 `TestBambooConfigMissing` / `TestITSMConfigMissing` / `TestMDMConfigMissing`）。
- **契约字段**：三个报文的字段名与 `docs/contracts/{bamboo,mdm,itsm}-contract.json` 一致（endpoint_id / serial_no / asset_no / camera_enabled / payload_digest 等）。

## 全量回归

- 命令：`go test ./... -v -count=1 -timeout 200s`
- 日志：`../logs/task37-full-regression.log`
- 结果：**672 个测试运行，0 failed**，21 个包全部 `ok`。

## 验收小结

- 四条验收故事：全部可核对通过。
- 三条外发报文：`reports/outbound_capture/` 下三个文件齐备，字段与契约一致、token 打码。
- 全量测试：672 passed / 0 failed。
