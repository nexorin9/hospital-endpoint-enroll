# 实测证据截图（T38）

本目录的 6 张 PNG 全部来自**真实运行渲染**，不是设计稿或概念图。采集方式：用真实仓库内的面板 HTML/CSS/JS（`internal/panel/templates/` 与 `static/`）+ 无头 Chrome（CDP）渲染，服务端喂入 T27 规模的 50 台终端种子数据（`scripts/serve_panel_for_screenshots.py`），等待页面真实数据出现后再截图（`scripts/cdp_screenshot.js` 以 `SN-CAM` 等文案为就绪标记）。

> 唯一的环境适配：模板把 Alpine.js 从 `unpkg.com` CDN 换成本地同版本副本（`alpinejs@3.13.5`），因为院内网/CDN 在本环境不可达；HTML/CSS/JS 组件本身一字未改。采集脚本保留在 `scripts/` 可复现。

## 截图清单

| 文件 | 内容 | 可核对数据 |
| --- | --- | --- |
| `01-endpoint-list.png` | 终端列表页：五状态分组、科室/类别/状态/告警筛选、编号搜索、排序 | 右上「共 50 台」；待确认分组 8 台；`SN-CAM0001`…`SN-CAM0008`；科室「影像科/内科病房/信息科」；状态标签「待确认」 |
| `02-endpoint-detail.png` | 终端详情页：当前接入信息 + 配置历史（倒序）+ 相邻版本字段级 diff | 配置历史 2 条（#3 `ops.zhang` 1.4.0 connected、#2 `system:auto_enroll` 1.0.0 pending）；diff 高亮 `camera_enabled true→false`、`medical_preauth false→true` |
| `03-onboarding-policy.png` | 一次性接入守则弹窗（原生 dialog） | 从 `rules/hospital_policy.yaml` 渲染的「摄像头：院规要求关闭且不得留存人像图像」；「规则版本：院规补充 1 条」；「我已阅读并确认」按钮 |
| `04-upgrade-required.png` | MIN_CONFIG_VERSION 升级页 | `current=1.0.0` / `required=1.4.0`；受影响终端列表来自 `/api/v1/endpoints` |
| `05-rollback-confirm.png` | 回滚二次确认 dialog | 目标版本 1.4.0、事件编号 #3；「请键入终端编号以确认」；提交按钮在未键入时禁用 |
| `06-cli-doctor.png` | CLI `doctor` 自检清单真实终端输出 | 16 项检查全部「通过」；`schema version=1`；规则文件字节数与 `rules/` 实际一致；token 值未出现在输出 |

## 数据一致性

截图中的终端编号 `SN-CAMxxxx`、状态名（待确认/已接入/校验中/已失联/已撤除）与 `scripts/serve_panel_for_screenshots.py` 中的种子数据一一对应；该种子与 T27 规模回放（50 台、五状态分布）同源。配置历史的 operator / requires_v / applied_at 与 `internal/configevent` 事件结构字段一致。

## 概念 / 实测对照

- **概念侧目标**：见 `docs/concepts/`（UI 基线说明与设计意图）。
- **实测侧证据**：本目录 6 张 PNG。本目录**不含**任何来自 `docs/concepts/` 的图片；两者不混用。
