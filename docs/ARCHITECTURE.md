# 架构说明

一次推理任务从三个问题开始：要运行哪个模型，当前能用哪些资源，怎样判断服务达到了目标。Pilot 主控通过 Harness 会话理解需求；领域服务保存可审阅的方案，核对授权，跟踪执行和验收。

```mermaid
flowchart TD
    Chat[会话 · 选择对话模型] --> Scope{本轮需求}
    Scope -->|问候或离题| Local[本地简短回复]
    Scope -->|业务咨询或任务| Lead[主控 · 按需使用工具和专家]
    Lead --> Advice[按目标、负载与登记资源比较方案]
    UI[Web 工作台 / CLI] --> Advice
    Facts[节点观测 · 授权范围 · 已核验资产] --> Advice
    Advice -->|条件不足| Check[列出缺少的核验或测量]
    Check -.取得新证据后重新比较.-> Advice
    Advice -->|请求执行| Review[冻结方案 · 审批资源与期限]
    Review --> Run[受管容器 · 部署、测试或算子实验]
    Run --> Verify[核验候选、实际请求或算子结果]
    Run --> Cleanup[按运行身份恢复资源]
    Verify --> Record[任务记录 · 验收结果与恢复状态]
    Cleanup --> Record
    Record -->|同环境、同负载的证据| Advice
```

## 主要边界

| 层次 | 职责 | 代码 |
| --- | --- | --- |
| 入口 | 会话、任务面板、配置和用户操作 | `src/pilot_host`、`harness/runtime/plugins` |
| 领域 | 资源登记、权限、任务、预算、候选和证据 | `src/pilot_infra`、`src/pilot_core` |
| 执行 | 按已批准的配方使用节点、容器和任务目录 | `src/pilot_infra` 的 Worker 与执行后端 |
| 验收 | 核对当前服务、候选和测试结果 | `src/pilot_infra`、`src/pilot_eval` |
| 兼容业务 | 模型交付、应用、项目管理与独立实验入口 | `src/pilot_delivery`、`src/pilot_apps`、`src/pilot_projects`、`src/repopilot`、`src/infra_pilot` |

业务任务与 Harness 会话分别保存。领域服务按任务核对资源登记、访问核验、操作授权和独立验收记录。各项目标的证据和缺口见[目标验收计划](PLAN.md)，组件与代码入口见[架构图册](PILOT_ARCHITECTURE_MAP.md)。

主控先核对本轮问题。明确的无关话题在本地结束该轮，业务追问则沿用会话目标。业务咨询使用会话选定的模型，涉及操作时再根据意图、任务状态和授权开放工具。模型设置保存供应商目录，推理任务单独绑定目标权重、镜像和设备。

工作区用固定镜像与独立检查运行冻结源码。热点采集优先读取设备内核 trace；若没有内核事件，会在当前流上用设备事件分别测量 PyTorch 操作。性能结论使用另外的基线比较和数值检查。跨机草稿的准备检查只读取已登记事实，正式交付还需独立采集同一请求的两端执行证据。
