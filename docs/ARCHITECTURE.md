# 架构说明

Pilot 在 DeepSeek Harness 的 Session、Loop、工具、审批和子会话机制之上组织推理交付。项目自身负责业务状态、资源边界、任务执行和独立验收，不替代上游执行循环。

```mermaid
flowchart TD
    Chat[会话与模型选择] --> Scope{本轮需求}
    Scope -->|问候或明确无关| Local[本地简短回复]
    Scope -->|业务咨询或操作| Lead[主控 · 本轮上下文与工具]
    Scope -->|目标不清| Clarify[询问业务目标]
    Config[本地供应商与默认模型] --> Chat
    Lead <--> Experts[Infra / Repo 专家]
    Lead --> Domain[领域服务 · 方案与操作记录]
    Web[Web 任务与审批] <--> Domain
    Domain --> Registry[节点权限 · 设备观测 · 模型与镜像]
    Goal[上下文 · 并发 · 资源或性能目标] --> Advice
    Registry --> Advice[比较单卡、单机 TP 与 PD 候选]
    Advice -->|证据不足| Refresh[核验模型、镜像、容量或运行依赖]
    Refresh --> Registry
    Advice -->|绑定资产与观测 · 复核权限| Plan[已审阅的节点与候选]
    Plan --> Serve[单机推理容器]
    Plan --> Build[源码与算子容器]
    Plan --> PD[跨机 PD 逐角色准备检查]
    Prior[单卡镜像核验回执] --> PD
    Serve --> Request[真实请求与服务身份]
    Request --> Measured[普通部署的启动、质量和计时原件]
    Measured -->|按会话权限、设备、环境和负载匹配| Advice
    Build --> Samples[数值检查 · 配对计时 · 冻结候选复测]
    PD --> Staging[冻结运行材料 · 核对两端镜像与权限]
    Staging --> Trial[双机隔离容器 · 核对 rank 与实际 GPU]
    Staging -->|预置中断| Reclaim[按运行身份清理 · 核对原服务快照]
    Trial --> Link[逐连接审阅 · 首请求前后分别采集双端字节]
    Link --> KV[同一请求的 KV · 额外状态与辅助数据 · Decode 提交]
    Trial --> Reclaim
    Reclaim --> Record
    KV --> Record
    KV --> Warm[同一组输入预热和实测 · 首 token 与完整耗时]
    Warm --> Trace[逐 rank 混合状态计时 · 核对批宽与引擎源码]
    Trace --> Retest
    Record --> History[受管双机响应 · 逐 rank 传输与提交 · 恢复状态]
    History -->|匹配节点、权重、基础镜像和传输| Plan
    PD --> Review[Web 或 CLI 审阅并批准当前方案]
    Review --> Host[Host 记录基线、启动意图和运行编号]
    Host -->|已登记的 SSH 与控制套接字| Control[站点控制服务 · 容器与租约]
    Host -->|独立身份| Observer[站点观察服务 · 基线、原请求与封存结果]
    Control --> Carrier[任务专用网络命名空间 · CPU 通道已实测]
    Carrier -.模型数据端口待接通.-> KV
    Control --> Reclaim
    Observer --> Record
    Request --> AB[匹配实际输入 · TTFT 与输出吞吐差值]
    Serve --> Launch[启动时的权重目录快照]
    Launch --> Weights[复核原节点全文件内容 · 同组共用一次读取]
    Weights --> AB
    AB --> Retest[按优化目标选择复测设置]
    Retest --> Plan
    AB --> Record
    Request --> Record[证据与清理记录]
    Samples --> Record
    Record --> Web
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
