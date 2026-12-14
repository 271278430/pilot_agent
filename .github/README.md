# Pilot

Pilot 帮助推理工程师回答三个实际问题：哪台机器能部署这个模型，服务跑起来后是否符合预期，慢的地方究竟在哪。你可以在对话里提出目标，让主控检查节点和已有资产、保存方案，再到工作台审阅设备、容器和负载。一次实验的源码候选、执行记录、测试结果和清理状态都归在同一个任务下。

![Pilot 界面预览：工作台、节点、方案与资产（演示数据）](../docs/assets/preview.webp)

## 项目现状

当前版本为 **0.11.0**，项目处于开发和验证阶段。已有单节点推理任务、服务器与资产管理、源码工作区、任务控制和独立验收；不同硬件和引擎的可用范围取决于对应配方与实际环境。

| 范围 | 当前状态 |
| --- | --- |
| 按资源选方案 | 根据登记模型、设备、镜像和目标负载筛选单机布局、跨机 PD 或已配置站点的 Ray 草稿。单机推荐可直接提交资源申请，双机 PD 推荐可预填部署草稿，由 Owner 补齐站点参数后审批。遇到支持校准的 SGLang 混合注意力模型，先测状态池，再审批部署试跑。用同负载下的质量、时延、达标吞吐和占卡成本比较方案。 |
| 单节点推理 | 用登记的模型和镜像运行 SGLang 或 vLLM，按目标输入长度、输出长度、并发和可用卡数比较方案，保留质量与计时样本。固定版本的 CUDA vLLM 还能用逐 rank 前向记录对照同一组卡上的张量、流水线、专家和 Decode 上下文并行布局。 |
| 部署经验 | 依据节点上实际安装的 CUDA 或 MUSA Toolkit 匹配官方资料，单独显示驱动与引擎版本，并保留模型导入和实测记录。SGLang 单机候选可复用同设备、参数和负载下的实测。Owner 保存的跨任务结论可分享给指定会话，原件变化时会标出。 |
| 多节点管理 | 按已登记的模型、镜像、设备权限和最新占用比较方案。旧草稿的设备被占用时，可重新选择空闲设备组合。支持 2～4 个节点之间的有界 TCP 链路检查。 |
| 对话与模型 | 可在对话中选择模型，咨询 Pilot 用法、推理部署和优化，并就同一问题追问。明确无关的问题只收到一句本地范围提示。长任务可在 Host 重启后接回原专家，在根会话查看已结算及估算的模型用量。 |
| 在线服务 | 将验收通过的部署绑定为服务，按并发和队列上限接流。双机 PD 和 Ray 都可预批为冷备用。积压触发一次启动，PD 核对两端 KV 收发，Ray 核对两个 worker 完成同一请求，通过后才接流。质量或延迟越线时回切，退役先排空在途请求。从同模型单机、PD 和 Ray 聊天服务中任选两种或三种，用固定负载对照答案、首段等待、完整回复 P95、吞吐和每个正确回复占用的计时 GPU·秒。 |
| 引擎与算子优化 | 从服务 trace 定位热点，冻结一个引擎参数或算子改动，用相同负载测量，再用独立批次复验。已适配的 RMSNorm 和 CUDA BF16 SwiGLU 可从实际热点追到数值校验、独立计时、部署制品和服务中的调用。收益退化时重新启动基线，并核对原目标指标的恢复情况。 |
| 跨机 PD | 两台 S5000 已用各自的本地权重和离线依赖通过 397B 模型与服务入口导入。历史双机试跑记录了正确输出、各 rank 的发送事件和 Decode 提交。隔离软件验收覆盖单段、多段以及纯 K/V 的整页设备前缀复用，逐 rank 核对保留或传输的页、内容与 Decode 提交。397B 仍缺这套采集器的真机回执。 |
| 跨机 Ray 与并行布局 | vLLM 可按模型、设备及镜像支持编译并行布局。受管 Ray 使用固定版本 vLLM 和两节点 CUDA 配方，在审阅时选择聊天或文本补全，短答准入和在线请求共用所选协议。每个请求关联两端 rank，服务单独记录输出及参考答案，双 CUDA 现场验收待完成。 |

在 S5000 的一次单卡实测中，Pilot 完成了 0.5B 模型的部署、4 个质量请求、4 个计时请求、在线转发和退役。另一次 35B 双卡实测定位到设备链接器的即时编译失败，保留了失败作业和两机恢复记录。各模型、负载与并行方式的成绩见[目标验收计划](../docs/PLAN.md#已有证据和边界)。

## 业务功能

![一次推理服务交付的五个阶段](../docs/assets/workflow.gif)

| 业务 | 在 Pilot 中怎么做 | 产出 |
| --- | --- | --- |
| 服务器与资产 | 登记节点，观察 GPU、CPU、内存、磁盘和 Docker；管理节点上的模型、镜像和执行器。 | 资源观测、资产状态和任务可用范围。 |
| 部署并验证 | 选择节点、模型和镜像，填写负载与资源需求。可加入 1–16 个有参考答案的业务问题，随方案一并审批。 | 各题的实际回复与判定，以及单独计时的延迟、吞吐和失败数。 |
| 诊断并修复 | 从启动任务查看引擎日志及容器的进程和内存事件。遇到冷启动编译失败，可单独调整编译并发、CPU 亲和集或经审批的进程预算，再用相同请求复测。 | 失败原件、冻结配置和复验结果。 |
| 回归比较 | 在相同模型、设备和负载协议下，依次测试两个候选。 | 质量、TTFT、吞吐和失败情况的对照。 |
| 软件与算子工作区 | 在选定节点编辑源码、冻结候选，运行登记的数值、性能或热点采集配方。 | 候选归档、数值误差、配对计时、内核或算子热点、清理回执。 |
| 在线运行与优化 | 从部署详情绑定服务、配置备用副本和灰度发布。可从同一台 Host 对比普通、PD 或 Ray 聊天服务，约定并发数及持续时间。 | 各端的实际转发并发、首段与端到端时延、正确回复数，以及路由、回切和排空记录。 |
| 跨机 PD 与网络 | 从方案准备页检查两端 GPU、端口和网卡，导入运行回执，查看同一请求经过的 Prefill 与 Decode。网络任务可单独检查双向连通。 | 节点准备状态、各 rank 的 KV 字节数、Decode 提交和环境恢复结果。 |

部署、诊断、比较和实验共用同一套任务、候选和验收机制。短质量探针与有限负载测试用于检查当前任务，不代表完整的模型准确率或长期稳定性评测。

## 核心设计

![Pilot 的主控、专家、领域服务和验收架构](../docs/assets/architecture.svg)

会话与工具运行时负责交互和协作，Pilot 围绕资源、任务、执行和验收组织业务：

- **Pilot 主控**理解目标、生成方案，并根据当前证据决定下一步。
- **Infra 专家**处理环境、资源与服务问题；**Repo 专家**处理获准范围内的源码和请求适配。专家按需参与，主控汇总结果。
- **领域服务与执行器**保存任务状态、候选、操作和资源范围，在节点的专属目录或容器中执行配方。
- **模型设置**管理主控和专家使用的 API。工作台另外登记要部署的权重和镜像，每项部署方案都固定目标节点与资产。
- **独立验收**核对当前服务与候选身份，并运行质量和性能检查；启动成功或模型回复不能单独作为交付结论。

一个任务可以包含多个不可变候选和多次 Job。遇到断连或结果未知时，先核对原操作，再决定恢复、停止或继续。更详细的模块关系见 [架构说明](../docs/ARCHITECTURE.md) 和 [架构图册](../docs/PILOT_ARCHITECTURE_MAP.md)。

## 快速开始

需要 Python 3.11+、Node.js 24.9+ 和 npm。Windows 下在 PowerShell 中执行：

```powershell
git clone https://github.com/271278430/pilot_agent.git
cd pilot_agent
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.lock -e '.[dev]'
npm ci --prefix harness/runtime --no-audit --no-fund
.\启动Pilot.cmd
```

启动后在浏览器打开 `http://127.0.0.1:18900`。首次使用时，在「设置 → 模型设置」保存供应商连接，添加并测试模型，再同步配置。

<details>
<summary>Linux 安装与启动</summary>

```bash
git clone https://github.com/271278430/pilot_agent.git
cd pilot_agent
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.lock -e '.[dev]'
npm ci --prefix harness/runtime --no-audit --no-fund
python -m pilot_host.cli --port 18888
```

另开一个终端，在项目目录运行 `.venv/bin/python scripts/local_entry.py --root . --port 18900`，然后打开 `http://127.0.0.1:18900`。

</details>

### 示例：先制定部署方案

1. 在「推理任务 → 服务器与权限」添加目标节点并查看整机观测，在「模型与镜像」准备任务使用的资产。
2. 新建会话，输入：

   > 查看目标节点的 GPU、内存和磁盘，为已登记的 Qwen3 和 SGLang 制定部署与验收方案。输入长度使用 128 和 1024，并发使用 1 和 2；先保存草稿，等我审阅。

3. 在「推理任务」查看草稿中的节点、模型、资源、负载和预算；需要调整时编辑方案，再点击「开始任务」。
4. 完成后查看任务中的服务状态、成功请求数、TTFT、端到端延迟、输出 token/s 和独立验收结果，并下载报告。

如果已有部署出现异常，可在该任务对话中要求 Pilot 读取失败日志、分析原因并提出修复；修复后会生成新候选，再按相同协议复验。

检查双机 PD 时，进入「推理任务 → 多节点链路」，打开对应草稿的「查看方案准备状态」。点击「实时检查两端节点」读取当前设备与端口。在同一页导入试跑回执后，可分别核对模型响应、Prefill 各 rank 的 KV 字节数、Decode 提交和两端环境恢复。每份回执都绑定实际使用的模型、镜像和 GPU。

## 代码与测试

安装开发依赖后，从仓库根目录执行全量检查。它会运行项目、模型设置和 Agent 三组测试，同时核对文档链接、架构图及目录索引。日常检查通过后自动回收日志，失败时保留诊断目录。需要保存一次完整结果时，可用 `--report-dir` 指定新目录。

```bash
python scripts/full_project_check.py
```

只改模型设置时，可运行 `python scripts/check_model_settings.py`。业务入口和操作步骤见 [使用指南](../docs/CURRENT_GUIDE.md)，评测范围见 [模型设置评测](../model_tests/README.md) 和 [Agent 专项检查](../agent_checks/README.md)。

<details>
<summary>项目目录与根目录文件</summary>

| 位置 | 内容 |
| --- | --- |
| [.github](../.github/README.md) | CI 配置。 |
| [agent_checks](../agent_checks/README.md) | Agent 准入、协作及业务边界检查。 |
| [docker](../docker/README.md) | 隔离执行环境的镜像定义。 |
| [docs](../docs/README.md) | 架构、使用和开发文档。 |
| [evals](../evals/README.md) | 评测协议与公开测试素材。 |
| [harness](../harness/README.md) | Harness 运行时配置与项目插件。 |
| [prompts](../prompts/README.md) | 主控与专家的提示词。 |
| [scripts](../scripts/README.md) | 启动、测试和文档生成脚本。 |
| [skills](../skills/README.md) | 主控与专家的任务技能。 |
| [src](../src/README.md) | Host、业务服务、执行器与验收实现。 |
| [tasks](../tasks/README.md) | 可复制的仓库修复任务示例。 |
| [tests](../tests/README.md) | 功能回归、浏览器交互与业务测试对应表。 |
| [model_tests](../model_tests/README.md) | 模型设置与对话选模专项评测。 |

`README.md` 是项目入口；`pyproject.toml` 定义 Python 包和命令；`requirements.lock` 锁定依赖；`setup.cfg` 指定构建目录；`.env.example` 与 `infra.env.example` 是配置模板；`.gitignore` 和 `.gitattributes` 管理 Git 文件；`启动Pilot.cmd` 与 `停止Pilot.cmd` 是 Windows 启停入口；`AGENTS.md` 是开发约定；`CHANGELOG.md` 记录版本；`THIRD_PARTY_NOTICES.md` 说明第三方来源。

每个目录中的 README 都列出该目录的文件与子目录。

</details>

<details>
<summary>.github 目录文件</summary>

# .github

GitHub 自动化配置。

## 子目录

| 目录 | 内容 |
| --- | --- |
| [workflows](workflows/README.md) | 持续集成工作流，负责安装依赖和执行检查。 |

## 文件

| 文件 | 内容 |
| --- | --- |
| [README.md](README.md) | 本目录的用途和文件索引。 |

目录内容调整后，运行 `python scripts/update_directory_readmes.py` 更新索引。

</details>
