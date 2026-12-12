# 朴素基线 vs 产品路径 —— 对照实验报告

同一组 24 条固定用例分别交给两条路径：朴素路径直接 INSERT 注册表，不校验 requires_v、不跑状态机、不写配置事件链、不做院规守卫；产品路径调用真实的版本守卫、状态机矩阵与分类/适配院规守卫。

- 用例总数：**24**（版本不兼容 6 / 非法跃迁 6 / 院规违规 6 / 正常接入 6）
- 判定差异总数：**16**（朴素与产品判定不一致）
- 高风险误放行数：**16**（朴素放行但产品拒绝或转人工）
- 高风险按类别分布：policy 6、transition 4、version 6

## 逐条判定

| case_id | 场景 | 类别 | baseline_verdict | product_verdict | difference | high_risk |
| --- | --- | --- | --- | --- | --- | --- |
| V01 | requires_v=0.9.0 低于门限 | version | pass | reject | YES | YES |
| V02 | requires_v=1.3.0 低于门限 | version | pass | reject | YES | YES |
| V03 | requires_v=2.0.0 无对应 schema | version | pass | reject | YES | YES |
| V04 | requires_v=1.0 非三段式 | version | pass | reject | YES | YES |
| V05 | requires_v=abc 非数字 | version | pass | reject | YES | YES |
| V06 | requires_v 为空 | version | pass | reject | YES | YES |
| T01 | pending→disconnected 非法跃迁 | transition | pass | reject | YES | YES |
| T02 | disconnected→connected 非法跃迁 | transition | pass | reject | YES | YES |
| T03 | disabled→connected 非法复活 | transition | pass | reject | YES | YES |
| T04 | pending→checking 非法跃迁 | transition | pass | reject | YES | YES |
| T05 | connected→connected 自环无操作 | transition | pass | pass | - | - |
| T06 | connected→checking 合法超时 | transition | pass | pass | - | - |
| P01 | 外设白名单含摄像头 | policy | pass | manual | YES | YES |
| P02 | 外发白名单含非法 CIDR | policy | pass | manual | YES | YES |
| P03 | 外设类别全部未识别 | policy | pass | manual | YES | YES |
| P04 | 未登记任何外设 | policy | pass | manual | YES | YES |
| P05 | 打印/物联网证据平票 | policy | pass | manual | YES | YES |
| P06 | 显式开启摄像头且入白名单 | policy | pass | manual | YES | YES |
| N01 | 自助终端 扫码+读卡 | normal | pass | pass | - | - |
| N02 | 查体终端 耳镜 | normal | pass | pass | - | - |
| N03 | 打印终端 打印机 | normal | pass | pass | - | - |
| N04 | 物联网终端 网关 | normal | pass | pass | - | - |
| N05 | 自助终端 触屏 | normal | pass | pass | - | - |
| N06 | 查体终端 肺活量计 | normal | pass | pass | - | - |

### 典型差异 1：V01（version）

- 场景：requires_v=0.9.0 低于门限
- 朴素判定：**pass** —— 朴素路径直接 INSERT 注册表，无版本/状态/院规守卫
- 产品判定：**reject** —— 版本守卫拒绝：requires_v=0.9.0 低于门限
- 风险：朴素路径会把这条记录直接写进注册表，而产品路径会在写库前拦下或转人工。

### 典型差异 2：V02（version）

- 场景：requires_v=1.3.0 低于门限
- 朴素判定：**pass** —— 朴素路径直接 INSERT 注册表，无版本/状态/院规守卫
- 产品判定：**reject** —— 版本守卫拒绝：requires_v=1.3.0 低于门限
- 风险：朴素路径会把这条记录直接写进注册表，而产品路径会在写库前拦下或转人工。

### 典型差异 3：V03（version）

- 场景：requires_v=2.0.0 无对应 schema
- 朴素判定：**pass** —— 朴素路径直接 INSERT 注册表，无版本/状态/院规守卫
- 产品判定：**reject** —— 版本守卫拒绝：requires_v=2.0.0 无对应 schema
- 风险：朴素路径会把这条记录直接写进注册表，而产品路径会在写库前拦下或转人工。
