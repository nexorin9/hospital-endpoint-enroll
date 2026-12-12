# 院内安装与部署说明

本文件说明谁装、装哪、怎么自检、怎么开机自启、怎么升级回退。面向院内 IT 运维，不涉及产品概念。

## 谁装 / 装哪

- **谁装**：院内终端运维管理员（有服务器 sudo 权限、能申请外发凭据）。
- **装哪**：一台内网服务器（建议专用虚机），程序放 `/opt/hospital-endpoint-enroll`，数据库放 `/var/lib/hospital-endpoint-enroll`，日志放 `/var/log/hospital-endpoint-enroll`，配置文件放 `/etc/hospital-endpoint-enroll.env`。
- **运行账号**：专用系统账号 `heo`，禁止用 root 直接跑常驻服务。

## 前置条件

- Go 1.22+（仅构建时需要；运行只需要编译好的二进制）。
- 网络：能访问堡垒机 / 终端管理平台 / ITSM / ModelGateway 的内网地址。
- 外发凭据齐备且非空（见下方环境变量表）。

## 安装步骤

```bash
# 1. 创建账号与目录
sudo useradd --system --home /opt/hospital-endpoint-enroll --shell /usr/sbin/nologin heo
sudo mkdir -p /opt/hospital-endpoint-enroll/bin /var/lib/hospital-endpoint-enroll /var/log/hospital-endpoint-enroll
sudo chown -R heo:heo /opt/hospital-endpoint-enroll /var/lib/hospital-endpoint-enroll /var/log/hospital-endpoint-enroll

# 2. 构建并安装二进制
cd /path/to/hospital-endpoint-enroll
go build -o hospital-endpoint-enroll ./cmd/agent
sudo install -m 0755 hospital-endpoint-enroll /opt/hospital-endpoint-enroll/bin/hospital-endpoint-enroll
sudo cp -r rules examples /opt/hospital-endpoint-enroll/

# 3. 写配置文件（含真实凭据，权限 0600，绝不入库）
sudo tee /etc/hospital-endpoint-enroll.env >/dev/null <<'EOF'
DB_PATH=/var/lib/hospital-endpoint-enroll/endpoint-registry.db
MIN_CONFIG_VERSION=1.0.0
LISTEN_ADDR=127.0.0.1:8080
BAMBOO_BASE_URL=https://bastion.internal/api
BAMBOO_TOKEN=<堡垒机令牌>
MDM_BASE_URL=https://mdm.internal/api
MDM_TOKEN=<MDM 令牌>
ITSM_BASE_URL=https://itsm.internal
ITSM_CLIENT_ID=<OAuth2 客户端 ID>
ITSM_CLIENT_SECRET=<OAuth2 客户端密钥>
LLM_BASE_URL=https://gateway.internal/v1
LLM_API_KEY=<网关密钥>
EOF
sudo chmod 0600 /etc/hospital-endpoint-enroll.env

# 4. 安装 systemd unit
sudo cp deploy/hospital-endpoint-enroll.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now hospital-endpoint-enroll.service
```

## 自检（doctor）

```bash
# 用与 service 相同的配置文件跑自检
set -a; . /etc/hospital-endpoint-enroll.env; set +a
/opt/hospital-endpoint-enroll/bin/hospital-endpoint-enroll doctor
```

`doctor` 逐项输出「通过 / 不通过 / 跳过」，每项不通过都带修复提示；只要有不通过项，退出码非 0。检查项覆盖：数据库路径与可写性、schema 版本、MIN_CONFIG_VERSION、监听端口占用、规则文件、外发凭据齐备且非空、数据规模与不变量。CI / 部署脚本可直接据此 gate。

## 关键配置项

| 变量 | 用途 | 缺失后果 |
| --- | --- | --- |
| `DB_PATH` | SQLite 数据库文件位置 | 服务与 CLI 均拒绝启动 |
| `MIN_CONFIG_VERSION` | 面板升级闸门阈值 | 服务拒绝启动（fail-fast） |
| `LISTEN_ADDR` | 面板监听地址 | 默认 `127.0.0.1:8080` |
| `BAMBOO_TOKEN` / `BAMBOO_BASE_URL` | 堡垒机注册与状态 | doctor 报不通过；外发降级 |
| `MDM_TOKEN` / `MDM_BASE_URL` | 策略 PATCH 与周期对账 | doctor 报不通过 |
| `ITSM_CLIENT_ID` / `ITSM_CLIENT_SECRET` / `ITSM_BASE_URL` | 工单回写 | doctor 报不通过；事件 park 待重放 |
| `LLM_API_KEY` / `LLM_BASE_URL` | ModelGateway 归因 | doctor 报不通过；走纯规则降级 |

## 升级与回退

```bash
# 升级：替换二进制后平滑重启
sudo install -m 0755 new-binary /opt/hospital-endpoint-enroll/bin/hospital-endpoint-enroll
sudo systemctl restart hospital-endpoint-enroll.service

# 回退二进制
sudo cp /opt/hospital-endpoint-enroll/bin/hospital-endpoint-enroll{.bak,}
sudo systemctl restart hospital-endpoint-enroll.service

# 配置回滚（追加一条新 config_event，必须给 --reason）
hospital-endpoint-enroll rollback <endpoint_id> --to <requires_v> --reason "变更单号 CHG-1234 回退"
```

数据库由 `storage.Migrate` 向前兼容升级；不要手工改 `endpoint_config_event`（append-only 事件链，改了会触发不变量告警）。

## 开机自启与日志

- `systemctl enable --now hospital-endpoint-enroll.service` 完成开机自启。
- 运行日志走 slog JSON（stdout/stderr），由 systemd journald 收集：`journalctl -u hospital-endpoint-enroll -f`。
- panic 另落 `logs/panic.log`；审计链路可用 `component` 字段 grep。
