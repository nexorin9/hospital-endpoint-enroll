# 视觉目标卡（结构化版 · 无图像）

> 运行环境无图像生成能力，**不**伪造图片、不放占位图；
> Phase 1 视觉目标以结构化文字卡形式落到本文件，作为 Phase 4 收尾
> `docs/screenshots/` 实测截图的对照靶子。

---

## 三个状态

### 起始态（pending 列表）

- 画面：浏览器打开 `http://127.0.0.1:8080`，顶部 logo「终端配置接入管家 / 信息科」，右上角 4 个 4 态计数徽章（pending=10 / connected=0 / checking=0 / disconnected=0 / disabled=0）。
- 主区：10 个 `pending` 灰底卡片，每张显示「serial_no / asset_no / endpoint_class / 上次心跳 --」+ 接入耗时倒计时（15:00 → 00:00）。
- 底部：「开始接入」主按钮置灰（无选中项），右侧「导入 manifest YAML」次按钮可点。
- 信息层级：pending 计数徽章最高（橙色），其他灰。

### 首个可用瞬间（4 态卡片显式）

- 画面：1 台终端完成 5 段接入后：
  - 顶栏徽章更新：`connected=1`。
  - 主区该卡片从 `pending` 切到 `connected`（绿底）。
  - 一次性接入守则弹窗（半透明遮罩 + 中央卡片）显示三条守则（人脸数据未脱敏不上传、查体终端不外发可识别患者信息、配置变更必走审批）。
  - 弹窗有「我已阅读并确认」+ 取消（强制选确认才能进面板）。
- 右侧抽屉显示「最近事件」流（SSE 推流：fingerprint_read / manifest_parsed / classified / connected / ack_required / ack_confirmed）。
- 颜色：connected 卡片绿、告警黄、disabled 灰；信息层级 connected 卡片高度最高。

### 成形态（history.yaml diff）

- 画面：终端详情页内嵌「配置历史」面板，按时间倒序显示 `EndpointConfigEvent` 列表。
- 表格列：`#` `applied_at` `operator` `requires_v` `diffstat (+/-)` `action`。
- 点开任一行：弹出「改前改后」双栏 diff（左旧 `prev_yaml` / 右新 `next_yaml`，5–10 行变更高亮）。
- 右下「一键回滚到 requires_v=v1.4.2」按钮（带二次确认弹窗）。
- 顶部时间线小图：过去 7 天每天的「配置变更条数」柱状图。
- 信息层级：diff 区域最大（占卡片 60% 高度），时间线次之（30%），其他操作 10%。

---

## 画面类型

- **类型**：浏览器界面（server-rendered HTML + Alpine.js + Tailwind CDN），端口默认 `127.0.0.1:8080`。
- **匹配交付形态**：GITHUB_SEED.md 锁定「常驻服务 + 实时界面」，**不**是 CLI 表格、**不**是终端会话。
- **必须可达**：所有元素都是 HTML/CSS/JS 真能做出来的（无 WebGL、无 canvas 3D、无图片占位）；SSE 推流用浏览器原生 `EventSource`。

---

## 视觉语言

- **配色**：
  - 主色 `#1F4E79`（深蓝，信息科院感）
  - 状态色：`#28A745` connected / `#FFC107` checking / `#DC3545` disconnected / `#6C757D` disabled / `#FFA000` pending
  - 背景 `#F8F9FA`，卡片 `#FFFFFF`，分隔线 `#E9ECEF`
  - 告警 toast `#DC3545` 背景 + 白字
- **字体族**：
  - 标题 `'PingFang SC', 'Microsoft YaHei', sans-serif`（中文优先）
  - 等宽 `JetBrains Mono, Consolas, monospace`（`prev_yaml / next_yaml / history.yaml`）
- **信息层级**：
  - 顶栏徽章（最高）
  - 主区 4 态卡片
  - 详情页 diff 区域
  - 时间线 / 操作按钮（最低）
- **留白密度**：卡片间距 16px / 卡片内 padding 24px / 表格行高 32px / 字段间距 8px；整体留白偏疏（信息科办公场景，非高密度监控大屏）。

---

## 诚实标注

- 本卡描述**设计意图**；`docs/screenshots/` 是真实运行产物。
- 两者**不可声称完全一致**——实现可能与设计存在差距（特别是首次跑通时面板可能只显示 connected=1，其他状态需要 mock 触发）。
- README「概念 / 实测对照」小节必须诚实说明哪一侧是目标、哪一侧是实测。

---

## 不画的东西

- **不**画 WebGL/3D 拓扑图（不在本项目范围）。
- **不**画医院大屏监控墙效果（本产品是信息科工作台，**不是**院长驾驶舱）。
- **不**画患者头像、医生头像、终端实拍图（无图像能力 + 脱敏纪律）。
- **不**画「AI 大脑」/「神经网络」/「齿轮」隐喻插画（与产品无关）。
