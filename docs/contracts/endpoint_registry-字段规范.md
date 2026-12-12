# endpoint_registry 字段规范（落盘版）

> 来源：`spec.md` §3.1 / §3.2 / §3.3 / §6 / §7；实现对齐 `internal/storage/schema.sql`、`internal/storage/registry.go`、`internal/pipeline/write.go`、`internal/importer/`。
> 本文件是 T16 的字段契约基线：T28–T30 出站客户端、T16 批量导入器与面板渲染都必须引用同一份定义，任何一侧改字段都要同步改这里。

## 1. `endpoint_registry` — 注册表主表（spec §3.1）

| 列 | 类型 | 必填 | 约束 / 取值 | 来源 | 说明 |
|---|---|---|---|---|---|
| `endpoint_id` | TEXT PK | ✓ | 64 位 sha256 十六进制 | spec §3.1 | `sha256(serial_no + NUL + asset_no + NUL + bastion_account)`，NUL 分隔防碰撞；`pipeline.EndpointIdFromFingerprint` / `importer.EndpointIDFromFingerprint` 同算法 |
| `serial_no` | TEXT | ✓ | 非空；导入时限长 ≤ 64 字节 | spec §3.1 | 设备序列号；人工录入字段，允许中文 |
| `asset_no` | TEXT | ✓ | 非空；导入时限长 ≤ 64 字节 | spec §3.1 | 院内资产编号（财务/总务登记） |
| `endpoint_class` | TEXT | ✓ | `self_service / checkup / print / iot` | spec §3.1 | CHECK 约束；导入器接受中文别名（自助终端 / 查体终端 / 打印终端 / 物联网终端） |
| `manifest_json` | TEXT | ✓ | JSON（YAML 子集） | spec §3.1 | 终端 manifest 快照；导入器写入 serial_no / asset_no / endpoint_class / bastion_account 哈希前缀 / imported_from / config_schema_version |
| `endpoint_config_version` | INTEGER | ✓ | ≥ 1，同 endpoint_id 单调递增 | spec §3.1 | 首次落库为 1；重复接入 UPSERT +1 |
| `config_schema_version` | TEXT | ✓ | semver，如 `1.0.0` | spec §3.1 | 与 `manifest_json` 配套；导入默认 `1.0.0` |
| `current_state` | TEXT | ✓ | `pending / connected / checking / disconnected / disabled` | spec §3.1 / §4 | CHECK 约束；导入落 `pending`，ack 守则后才进 `connected` |
| `bastion_account` | TEXT | ✓ | 仅存哈希前缀（8 位十六进制） | spec §3.1 凭据红线 | 明文只从 env 读、不入库；导入器用 `HashAccountPrefix` 处理 |
| `bastion_ref` | TEXT | ✓ | 引用串，URL + token 从 env 读 | spec §3.1 | 未解析时为 `pending://bastion` |
| `mdm_ref` | TEXT | ✓ | 引用串 | spec §3.1 | 未解析时为 `pending://mdm` |
| `last_seen_at` | DATETIME | | UTC，`2006-01-02T15:04:05.000Z` | spec §3.1 | 30 分钟未更新切 `checking` |
| `created_at` | DATETIME | ✓ | DB 默认 now | spec §3.1 | 注册时间，不可变 |
| `updated_at` | DATETIME | ✓ | DB 默认 now，写时刷新 | spec §3.1 | 最近状态变更时间 |
| `ack_at` | DATETIME | | NULL = 未 ack | spec §4 触发 A | 一次性接入守则人工确认时间；重复导入不覆盖 |

## 2. `endpoint_config_event` — 配置变更事件链（spec §3.2，append-only）

| 列 | 类型 | 必填 | 约束 / 取值 | 来源 | 说明 |
|---|---|---|---|---|---|
| `event_id` | INTEGER PK AUTOINCREMENT | ✓ | 单调递增，不复用 | spec §3.2 | 链序即 event_id 顺序 |
| `endpoint_id` | TEXT FK | ✓ | 指向 registry | spec §3.2 | 外键约束开启 |
| `prev_yaml` | TEXT | | 首次为 SQL NULL | spec §4 触发 A | NULL 是「初始 manifest」标记；触发器禁止 UPDATE |
| `next_yaml` | TEXT | ✓ | JSON（YAML 子集） | spec §3.2 | 改后配置快照；导入器与 `manifest_json` 同值 |
| `operator` | TEXT | ✓ | 信息科账号或 `system:*` | spec §3.2 | 导入默认 `system:asset_ledger_import` |
| `requires_v` | TEXT | ✓ | 必须等于注册表 `config_schema_version` | spec §3.2「写盘时校验」 | 不一致时 `AppendConfigEvent` 拒绝写入 |
| `ack_at` | DATETIME | | 人工确认时间 | spec §3.2 | 待审批覆盖时为 NULL |
| `applied_at` | DATETIME | | 真正写到堡垒机/MDM 的时间 | spec §3.2 | 外发失败时保持 NULL，不假装生效 |
| `state_after` | ENUM | ✓ | 5 态之一 | spec §3.2 | 写完后的状态；导入为 `pending` |

## 3. `heartbeat_log` — 心跳流水（spec §3.3）

| 列 | 类型 | 必填 | 约束 / 取值 | 来源 | 说明 |
|---|---|---|---|---|---|
| `id` | INTEGER PK AUTOINCREMENT | ✓ | — | schema.sql | 流水序号 |
| `endpoint_id` | TEXT FK | ✓ | 指向 registry | spec §3.3 | — |
| `received_at` | DATETIME | ✓ | 服务端接收时间 | spec §3.3 | 不能用终端本地时钟 |
| `rtt_ms` | INTEGER | | ≥ 0 | spec §3.3 | 往返时延 |
| `payload_digest` | TEXT | | manifest 摘要 | spec §3.3 / §4 | 三方对账用 |
| `bastion_status` | ENUM | | `unknown / reachable / auth_denied / unreachable` | spec §3.3 / §7 | 401/403 落 `auth_denied`，超时落 `unreachable` |

## 4. `pending_itsm_audit` — ITSM 失败重放队列（spec §5 / §6）

| 列 | 类型 | 必填 | 说明 | 来源 |
|---|---|---|---|---|
| `id` | INTEGER PK AUTOINCREMENT | ✓ | 队列序号 | schema.sql |
| `endpoint_id` | TEXT FK | ✓ | 关联终端 | spec §5 |
| `incident_payload` | TEXT | ✓ | 原始 POST body JSON | spec §5「失败不丢事件」 |
| `retry_count` | INTEGER | ✓ | 默认 0 | task T12/T30 |
| `last_error` | TEXT | | 最近失败原因 | task T12/T30 |
| `next_retry_at` | DATETIME | ✓ | 下次重放时间 | task T12/T30 |
| `created_at` | DATETIME | ✓ | 入队时间 | schema.sql |

## 5. 导入器最小字段与列名别名（T16）

最小必填四列：`serial_no` / `asset_no` / `endpoint_class` / `bastion_account`。其余列忽略而不拒绝；缺列的行按原因码跳过。

| 规范字段 | 接受的列名（大小写 / `_` `-` 空格不敏感） |
|---|---|
| `serial_no` | `serial_no`, `Serial No`, `SN`, `serial`, `序列号`, `设备序列号`, `设备编号`, `终端序列号` |
| `asset_no` | `asset_no`, `Asset No`, `asset number`, `资产编号`, `固定资产编号`, `资产号`, `资产编码` |
| `endpoint_class` | `endpoint_class`, `class`, `type`, `类别`, `终端类别`, `终端类型`, `设备类别` |
| `bastion_account` | `bastion_account`, `Bastion Account`, `bastion user`, `堡垒机账号`, `堡垒机账户`, `运维账号` |

原因码：`MISSING_SERIAL_NO` / `MISSING_ASSET_NO` / `MISSING_ENDPOINT_CLASS` / `MISSING_BASTION_ACCOUNT` / `INVALID_ENDPOINT_CLASS` / `FIELD_TOO_LONG` / `EMPTY_ROW` / `DUPLICATE_ENDPOINT_ID` / `DB_ERROR`。
报告格式见 `reports/import_report.csv`（`line_no,status,reason_code,serial_no,endpoint_id,detail`）。

## 6. 编码与本地方案的边界

- CSV 逐文件探测：UTF-8（含 BOM、纯 ASCII）直通；非 UTF-8 按 GBK 解码。GBK 行请单独放 `examples/asset_ledger_gbk.sample.csv`，因为单文件混编无法可靠区分两种字节流。
- GBK 解码使用离线生成表（`internal/importer/gbk_table.go`，GB2312 一级汉字 + 符号 4437 项）。未收录的 GBK 码位输出 `U+FFFD`，不会吞掉相邻单元格；全 GB18030 字集不在本任务范围。
- XLSX 仅解析 OOXML 的第一个 worksheet 及 sharedStrings；公式取缓存值，日期按数值原样读取。多 sheet 需先导出为单 sheet 台账。
