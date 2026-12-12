# 终端配置接入管家

> 信息科把院内自助/查体/打印/IoT 终端登记成一份**带版本约束的台账**：改配置留下「谁、何时、改前改后」的可回滚链，终端离线 30 分钟自动切 `checking` 并推告警，**第二天被自动复原也能 30 秒反查原因**。

## 适用场景 / 目标岗位

本工具以**面板操作为主**，CLI 只作运维备选。下表不写接口字段与协议。

| 岗位 | 什么时候用 | 得到什么 |
|---|---|---|
| 信息科终端运维 | 新终端接入院网 | 填表后 5 段流水线跑完，弹一次性守则，列表出现 `connected` 卡片 |
| 信息科终端运维 | 改堡垒机策略（摄像头/外设/医保前置机白名单） | 详情页编辑 → 待审批覆盖 → 二次确认，改前改后 diff 落库并推送 |
| 信息科终端运维 | 发现某终端「被自动复原」 | 详情页配置历史倒序，30 秒定位谁在何时因为什么回滚 |
| 信息科终端运维 | 心跳 30 分钟 / 2 小时没来 | 面板实时告警、状态自动切换、必要时派生工单 |
| 院领导 / 审计 | 飞检 / 等保三级追溯配置变更 | 每次变更 grep 日志一行可串出完整链路，事件链只增不改 |
| 设备科（兼职） | 核对终端外发 IP 白名单 | 终端卡片显示当前白名单，编辑时校验缺项与非法值 |

## 能力要点

- **5 段接入流水线**：指纹采集 → 解析 manifest → 分类 → 适配策略 → 写注册；每段状态推 SSE。
- **双层版本约束**：写入校验 `requires_v` + 启动校验 `MIN_CONFIG_VERSION`，旧版面板强制升级不可绕过。
- **4 态状态机**：`pending / connected / checking / disconnected` + 终态 `disabled`；非法跃迁拒绝并审计。
- **只增不改的审计链**：`endpoint_config_event` 由触发器禁止 `UPDATE`，回滚是追加新事件而非改写历史。
- **心跳分级超时**：30 分钟切 `checking`（写 unreachable 心跳 + 告警），2 小时切 `disconnected`（写事件 + 派生 ITSM 工单）。
- **一次性接入守则 ack**：首次接入弹规则确认（人脸/患者信息不外发），`ack_at` 入库，不自动跳过。
- **真实外发 + 凭据红线**：堡垒机、MDM、ITSM、ModelGateway 全部从环境变量读凭据，不硬编码、不入库、不写进样例连真实生产。
- **模型不可达降级**：自然语言解释走纯模板回退，不降低业务精度、不静默改数据。

## 快速开始

### 依赖

- Go 1.22+（构建与运行）
- SQLite：纯 Go 驱动 `modernc.org/sqlite`，无需本地 CGo
- 生产需能访问堡垒机 / MDM / ITSM 内网地址；本地测试可用 `scripts/mock_outbound.py` 替身
- 可选内网 OpenAI-compatible 网关；不配也能跑（自动走模板）

### 安装

```bash
git clone <repo-url> hospital-endpoint-enroll
cd hospital-endpoint-enroll
cp .env.example .env        # 按内网实际填写，.env 已被 .gitignore 排除
go mod tidy
```

### 配置

把 `.env.example` 复制为 `.env` 并填真实值。必填项：`DB_PATH`、`MIN_CONFIG_VERSION`、`BAMBOO_BASE_URL`/`BAMBOO_TOKEN`、`MDM_BASE_URL`/`MDM_TOKEN`、`HEARTBEAT_TOKEN`；可选项：ITSM 三项、LLM 三项、`LISTEN_ADDR`、`LOG_LEVEL`。完整键与说明见下表。

### 构建与验证

```bash
make build         # → bin/agent
make test          # → go test ./...
make seed          # → 注入脱敏样例台账（4 条有效记录）与首条 config_event
make run           # → go run ./cmd/agent serve（默认 127.0.0.1:8080）
make clean         # → 清理 bin/ data/*.db logs/ 运行时产物
```

启动后浏览器访问 `http://127.0.0.1:8080`，先是空列表；`make seed` 后出现样例终端。

### 主命令速查

```bash
hospital-endpoint-enroll serve                                        # 常驻服务：面板 + SSE
hospital-endpoint-enroll enroll --serial <SN> --asset-no <ZC> \
    --bastion-account <账号> --class self_service [--resume] [--replay-itsm]   # 跑 5 段接入
hospital-endpoint-enroll rollback <endpoint_id> --to <requires_v> --reason "变更单号" # 回滚（原因必填）
hospital-endpoint-enroll doctor [--db path]                            # 自检清单（退出码反映不通过项）
```

> 面板三屏见 `internal/panel/templates/`：`list.html`（列表）、`detail.html`（详情）、`onboarding.html` / `upgrade.html`（守则 / 升级）。

## 命令 / 配置说明

### 关键配置项

| 变量 | 必填 | 说明 |
|---|---|---|
| `DB_PATH` | 是 | SQLite 文件位置；不存在自动建，必须可写 |
| `MIN_CONFIG_VERSION` | 是 | 面板升级闸门；未设置时服务拒绝启动（fail-fast） |
| `BAMBOO_BASE_URL` / `BAMBOO_TOKEN` | 是 | 堡垒机写注册与拉状态；缺则 doctor 报不通过、外发降级 |
| `MDM_BASE_URL` / `MDM_TOKEN` | 是 | 策略 PATCH 与周期对账 |
| `HEARTBEAT_TOKEN` | 是 | 心跳入站鉴权，不匹配返回 401 |
| `ITSM_BASE_URL` / `ITSM_CLIENT_ID` / `ITSM_CLIENT_SECRET` | 否 | OAuth2 派生工单；缺则事件 park 待重放 |
| `LLM_BASE_URL` / `LLM_API_KEY` | 否 | OpenAI-compatible 人向解释；缺则走模板 |
| `LISTEN_ADDR` / `LOG_LEVEL` / `OPERATOR` | 否 | 监听地址 / 日志级别 / 回滚归因兜底 |

### 接口端点

| 端点 | 方法 | 用途 |
|---|---|---|
| `GET /` | GET | 终端列表页（五状态分组） |
| `GET /api/v1/endpoints` | GET | 列注册表（按状态分组） |
| `POST /api/v1/endpoints` | POST | 触发接入（5 段流水线 + SSE 推流） |
| `GET /api/v1/endpoints/{id}` | GET | 单终端详情 |
| `GET /api/v1/endpoints/{id}/history.yaml` | GET | 倒序事件 YAML 流，可 `diff`/`grep` |
| `POST /api/v1/endpoints/{id}/config` | POST | 改配置第一步（写 `applied_at=NULL` 的 pending 事件，返回 202） |
| `POST /api/v1/endpoints/{id}/config/confirm` | POST | 改配置第二步（确认覆盖） |
| `POST /api/v1/endpoints/{id}/heartbeat` | POST | 心跳入站 |
| `GET /api/v1/events` | GET | SSE `text/event-stream` 推流 |
| `GET /api/v1/summary` | GET | 最近 24h 运行摘要（接入/超时/事件/告警计数） |
| `GET /api/v1/alerts/export.csv` | GET | 告警台账 CSV 导出 |
| `GET /api/v1/endpoint-registry/settings` | GET | 前端拉取升级闸门 |

### 错误与降级

| 失败模式 | 表现 | 降级策略 |
|---|---|---|
| 堡垒机 401/403 | 接入失败，标红告警 | 立即报错，不无限重试 |
| 心跳 30 分钟 / 2 小时超时 | 切 `checking` / `disconnected` | 写告警或事件，推 SSE，必要时派生工单 |
| LLM 不可达 | 解释文案不自然 | 纯模板回退，不改业务精度 |
| SQLite 写失败 | 落盘报错 | 快速失败，systemd 重启 + 告警 |
| ITSM 工单失败 | 回写失败 | 写 `pending_itsm_audit`，事件不丢，后续幂等重放 |
| `MIN_CONFIG_VERSION` 错配 | 旧版面板访问 | 路由切到「需要升级」页 |

### 对接现有系统

凭据一律从环境变量读；详细字段与样例报文见 `docs/contracts/` 与 `reports/outbound_capture/`。

| 集成对象 | 方向 | 凭据位 |
|---|---|---|
| 堡垒机 | 出（HTTPS REST） | `BAMBOO_*` |
| 终端管理平台 MDM | 出（HTTPS REST） | `MDM_*` |
| 终端心跳 | 入（HTTP POST） | `HEARTBEAT_TOKEN` |
| ITSM 工单系统 | 出（HTTPS + OAuth2） | `ITSM_*` |
| ModelGateway | 出（OpenAI-compatible） | `LLM_*` |

## 典型场景

### 信息科接入一台新自助机

面板「接入终端」填 serial_no / asset_no / 堡垒机账号 / 类别 → 开始接入 → SSE 逐段显示「已读到指纹 / 已解析 manifest / 已分类 / 已连通堡垒机 / 已写注册」→ 弹守则确认后切 `connected`。等价 CLI：`hospital-endpoint-enroll enroll --serial SN-SAMPLE-01 --asset-no ZC-SAMPLE-01 --bastion-account ops-sample --class self_service`。

### 信息科改医保前置机白名单

终端详情页编辑 manifest 白名单 → 「待审批覆盖」→ 二次确认 → `applied_at` 写回、状态变更、推送堡垒机。通过条件：堡垒机侧配置与 `next_yaml` 一致（curl 拉取并 diff）。

### 第二天发现终端被自动复原，30 秒反查

详情页「配置历史」倒序列出所有事件（每条含 operator / requires_v / applied_at），点开看 `prev_yaml / next_yaml` 完整 diff。等价 CLI：`curl .../history.yaml | less`。

### 心跳 30 分钟没来

watcher 检测超时 → 切 `checking` + 写 unreachable 心跳 + SSE 告警；2 小时仍无 → 切 `disconnected` + 写事件 + 派生工单。通过条件：面板 5 秒内显示告警。

### 信息科回滚一台终端到旧版本

详情页配置历史点「回滚到此版本」→ 弹确认框，须键入完整 endpoint_id → 追加一条新事件（原因写进审计链）。等价 CLI：`rollback <id> --to 1.0.0 --reason "变更单 CHG-1234"`。

### 设备科核对终端外发 IP

列表页按科室/类别/告警筛选 → 打开终端卡片看当前白名单与 MDM 配置引用 → 编辑时 JSON Schema 校验缺项与非法值。

### 审计员导出告警台账

面板「运行摘要」看 24h 计数 → 导出告警 CSV（告警时间 / 终端编号 / 类型 / 当前状态），交院内台账归档。等价 CLI：`curl .../alerts/export.csv -o alerts.csv`。

### 信息科升级旧版面板

旧版终端访问时自动切「需要升级」页，列出受影响终端与 `current / required` 版本，按指引升级服务端后恢复。

## 输出样例

脱敏终端片段（`GET /api/v1/endpoints` 列表中的一行）：

```json
{"endpoint_id":"a1b2…","serial_no":"SN-CAM0001","endpoint_class":"self_service","current_state":"connected","config_version":3,"requires_v":"1.4.0","department":"影像科"}
```

`history.yaml` 片段（倒序，相邻事件以 `---` 分隔）：

```yaml
---
event_id: 3
operator: ops.zhang
requires_v: 1.4.0
applied_at: 2026-10-15T08:30:00Z
state_after: connected
next_yaml: |
  camera_enabled: false
---
event_id: 2
operator: system:auto_enroll
requires_v: 1.0.0
applied_at: 2026-10-15T08:10:00Z
state_after: pending
```

对账报告片段（`reports/baseline_compare.md`，朴素基线 vs 本产品）：

```text
| 用例 | 朴素实现 | 本产品 | 判定差异 |
| 版本低于 MIN | 放行 | 拒绝 | 是（高风险误放行） |
| 非法状态跳变 | 放行 | 拒绝 | 是（高风险误放行） |
```

## 概念 / 实测对照

`docs/concepts/visual-target.md` 是结构化视觉目标卡（设计意图），`docs/screenshots/` 是真实运行截图（实测证据），两者**不混用、不声称完全一致**。

| 实测截图 | 画面 |
|---|---|
| `docs/screenshots/01-endpoint-list.png` | 终端列表（50 台、五状态分组、筛选、告警） |
| `docs/screenshots/02-endpoint-detail.png` | 详情（配置历史倒序 + 相邻版本 diff 高亮） |
| `docs/screenshots/03-onboarding-policy.png` | 一次性接入守则弹窗 |
| `docs/screenshots/04-upgrade-required.png` | `MIN_CONFIG_VERSION` 升级页 |
| `docs/screenshots/05-rollback-confirm.png` | 回滚二次确认 + 键入校验 |
| `docs/screenshots/06-cli-doctor.png` | CLI `doctor` 自检清单实测输出 |

采集方式与数据一致性说明见 `docs/screenshots/README.md`。

## 架构与数据流

```text
                 信息科浏览器 (Alpine.js + EventSource)
                          │ HTTP / SSE
                          ▼
        ┌───────────────────────────────────────────┐
        │ serve (Go)                                │
        │  chi 路由 → 5 段流水线 → 4 态状态机       │
        │       ↓           ↓            ↓          │
        │  SQLite(WAL, conn=1): 注册表 / 事件 / 心跳 │
        │       ↓           ↓            ↓          │
        │  堡垒机       MDM/ITSM      ModelGateway  │
        └───────────────────────────────────────────┘
                          ▲ POST /heartbeat
                   院内终端（自助/查体/打印）
```

### 关键不变量

- **幂等键**：重复提交/重复导入返回首次结果，不重复写注册表。
- **事件链不可改写**：`endpoint_config_event` 仅 `INSERT`；回滚追加新事件。
- **状态校验**：非法跃迁（如 `disabled → connected`）被拒绝并写审计。
- **失败不静默改数据**：外发认证失败保留原状态 + 标红告警，不静默切 `connected`。
- **凭据从 env**：所有外发密钥从环境变量读，日志不记 API key 字面值。

## 安全与合规边界

- **不碰患者数据**：主路径是配置、心跳、审计，不采集/存储/外发任何可识别患者信息。
- **凭据红线**：环境变量读取，不硬编码、不入库（只存哈希前缀）、不写样例连真实生产。
- **审计可追溯**：事件链顺序追加不可改写，满足等保三级「配置变更可追溯」。
- **能力边界**：不做终端使用行为分析、不做 HIS/EMR/医保业务字段对账、不做主动扫描。

## 验收与自检

| 验收项 | 命令 / 操作 | 期望 |
|---|---|---|
| 全量回归 | `go test ./... -count=1` | 21 包全绿、0 failed |
| 5 段接入 | `go test ./internal/pipeline/...` | 通过，5 段无暂缓 |
| 状态机 | `go test ./internal/state/...` | 通过，非法跃迁拒绝 |
| 真实外发 | `go test ./internal/gateway/...` | 401/403 显式报错，不静默 |
| CLI 自检 | `doctor` | 16 项三态输出，缺凭据时退出码非 0 |
| 截图实测 | `docs/screenshots/` | 6 张非空真实渲染 PNG |
| 报告证据 | `reports/acceptance_stories.md` | 四条故事 + 三条外发报文 |

## 项目结构

```text
hospital-endpoint-enroll/
├── cmd/agent/            # CLI：serve / enroll / rollback / doctor
├── internal/
│   ├── pipeline/         # 5 段流水线、分类规则、基线对照
│   ├── state/            # 4 态状态机、跃迁守卫、事件回放
│   ├── configversion/    # requires_v 约束求解、升级重定向
│   ├── configevent/      # 事件链、回滚、history.yaml 导出、乐观锁
│   ├── heartbeat/        # 心跳入站与 30min/2h 超时分级
│   ├── gateway/          # 堡垒机 / MDM / ITSM 外发客户端
│   ├── integrations/     # 退避重试 / 对账 / token 刷新 深化客户端
│   ├── modelgateway/     # OpenAI-compatible 结构化归因 + 降级
│   ├── policy/           # 院规守卫规则 DSL
│   ├── importer/         # CSV/XLSX/GBK 资产台账导入
│   ├── invariants/       # 跨模块不变量检查
│   ├── bench/            # 规模回放基准
│   ├── api/              # chi 路由、SSE、summary、告警导出
│   ├── panel/            # 面板三屏 HTML/CSS/JS（令牌先行）
│   ├── logutil/          # 组件化 slog、LOG_LEVEL
│   ├── ack/              # 一次性接入守则
│   └── storage/          # SQLite schema、迁移、WAL
├── rules/                # endpoint_classify.yaml / hospital_policy.yaml
├── examples/             # 脱敏样例台账与设备清单
├── docs/contracts/       # 外发字段规范与 REST 契约
├── docs/screenshots/     # 6 张真实运行截图
├── deploy/               # systemd unit 样例
├── scripts/              # mock / 导入 / 截图采集脚本
├── reports/              # 验收报告与外发报文证据
├── Makefile / .env.example / go.mod / go.sum
└── README.md / LICENSE / qrcode.jpg
```

## License

MIT — 信息科内部使用与社区复用均可。

## 关注我们

欢迎扫码关注公众号，获取项目更新与交流加群：

![关注我们](qrcode.jpg)

---

## 关注我们

欢迎扫码关注公众号，获取项目更新与交流加群：

![关注我们](qrcode.jpg)