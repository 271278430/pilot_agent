"""Maintain a concise inventory for each source directory."""
from __future__ import annotations

import argparse
import ast
import os
import re
import subprocess
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
TOP = (".github", "docker", "docs", "evals", "harness", "prompts", "scripts", "skills", "src", "tasks", "tests")
SKIP = {".git", ".venv", ".local", ".cache", "__pycache__", "node_modules", ".pytest_cache", ".ruff_cache"}
DIRECTORIES = {
    ".github": "GitHub 自动化配置。",
    ".github/workflows": "持续集成工作流，负责安装依赖和执行检查。",
    "docker": "受限执行环境使用的镜像定义。",
    "docs": "项目架构、使用方法、开发约定和能力边界。",
    "docs/architecture": "根据架构目录生成的模块图，修改源目录后重新生成。",
    "docs/assets": "README 使用的界面预览、架构图和流程动画。",
    "evals": "固定评测协议与测试材料。",
    "evals/external": "外部代码修复评测使用的公开素材及其来源信息。",
    "evals/infra": "环境与推理交付的冻结基准协议。",
    "harness": "官方 Harness 的项目侧配置和扩展。",
    "harness/plugin": "角色、权限、预算和上下文相关的通用插件模块。",
    "harness/runtime": "固定版本的 Harness 运行时依赖及工作区适配。",
    "harness/runtime/plugins": "Pilot 的业务工具、策略和界面插件。",
    "prompts": "主控及各专家角色使用的提示词。",
    "scripts": "启动、测试、文档生成及受限环境操作脚本。旧环境专用脚本需先按目标环境核对。",
    "skills": "主控与专家按角色加载的任务技能。",
    "src": "Python 包源码：Host、业务服务、节点执行、验收和兼容入口。",
    "src/infra_pilot": "独立的训练与推理环境实验入口，使用受限配方。",
    "src/pilot_apps": "模型应用计划、工作区、生命周期和验收。",
    "src/pilot_collab": "协作状态、历史记录与保留的实验协议。",
    "src/pilot_core": "配置、模型协议、执行隔离与公共存储。",
    "src/pilot_delivery": "模型引擎、预览和交付协议。",
    "src/pilot_eval": "领域评测、预算准入、评分和报告。",
    "src/pilot_host": "官方 Host 装配、业务桥接和命令行入口。",
    "src/pilot_infra": "服务器、资产、任务、节点执行、源码构建与推理验收。",
    "src/pilot_projects": "项目登记、资源预检、源码快照和模型接入。",
    "src/repopilot": "仓库修复实验、检索、工具和验收入口。",
    "tasks": "可复制的仓库修复任务示例。",
    "tests": "Python 和 Node 回归测试、夹具与业务覆盖索引。",
}
PLUGIN = {
    "brand": "产品外观、标识和界面样式",
    "context": "会话上下文适配",
    "delivery": "模型交付工具和状态",
    "delivery-ui": "模型交付界面及预览通信",
    "execution-sandbox": "执行沙箱策略",
    "history": "会话历史隔离",
    "host-settings": "主控配置、密钥读取和设置界面",
    "infra-domain": "推理任务领域接口与工作台",
    "infra-tools": "基础设施领域工具",
    "intent-router": "业务意图识别与路由",
    "model-assets": "模型资产工具",
    "policy": "权限与执行策略",
    "repo-tools": "仓库和源码操作工具",
    "tool-system": "工具与 MCP 服务配置",
    "workspace": "工作区登记、选择和目录管理",
}
WORDS = {
    "acceptance": "验收", "admission": "准入", "agent": "智能体", "analysis": "分析",
    "api": "API", "app": "应用", "apps": "应用", "architecture": "架构", "asset": "资产",
    "assets": "资产", "atomic": "原子写入", "authority": "授权", "backend": "后端",
    "benchmark": "基准测试", "brand": "界面标识", "budget": "预算", "build": "构建",
    "business": "业务", "catalog": "目录", "check": "检查", "cleanup": "清理", "cli": "命令行",
    "client": "客户端", "collaboration": "协作", "compaction": "上下文压缩", "compat": "兼容性",
    "compatibility": "兼容性", "config": "配置", "container": "容器", "context": "上下文",
    "contract": "协议", "contracts": "协议", "control": "控制", "cpu": "CPU", "delivery": "交付",
    "deployment": "部署", "diagram": "图示", "distributed": "跨节点", "docker": "Docker",
    "engine": "引擎", "evaluation": "评测", "eval": "评测", "execution": "执行", "expert": "专家",
    "fixture": "测试夹具", "fixtures": "测试夹具", "fleet": "远端节点", "full": "完整", "gpu": "GPU",
    "history": "历史记录", "host": "主控", "http": "HTTP", "inference": "推理", "infra": "基础设施",
    "intent": "意图", "lifecycle": "生命周期", "local": "本地", "mcp": "MCP", "metrics": "指标",
    "model": "模型", "native": "原生", "network": "网络", "node": "节点", "occupancy": "占用",
    "official": "官方", "operator": "算子", "paths": "路径", "plan": "方案", "policy": "策略",
    "preview": "预览", "probe": "探测", "process": "进程", "project": "项目", "projects": "项目",
    "protocol": "协议", "python": "Python", "ray": "Ray", "recovery": "恢复", "registry": "登记",
    "relay": "中继", "remote": "远端", "repo": "仓库", "request": "请求", "resource": "资源",
    "resources": "资源", "result": "结果", "routing": "路由", "runtime": "运行时", "sandbox": "沙箱",
    "scope": "范围", "service": "服务", "settings": "设置", "snapshot": "快照", "source": "源码",
    "storage": "存储", "store": "持久化", "system": "系统", "task": "任务", "test": "测试",
    "tool": "工具", "tools": "工具", "transport": "传输", "ui": "界面", "usage": "使用说明",
    "validation": "校验", "vllm": "vLLM", "worker": "执行器", "workbench": "工作台", "workspace": "工作区",
    "approval": "审批", "reservations": "预留", "domain": "领域", "isolation": "隔离", "interaction": "交互",
    "environment": "环境", "harness": "Harness", "controls": "控制", "guide": "指南", "folders": "文件夹",
    "version": "版本", "authorization": "权限", "completion": "完成", "memory": "记忆", "composition": "组合",
    "default": "默认值", "terminal": "终端", "planning": "规划", "failed": "失败", "logs": "日志",
    "git": "Git", "goal": "目标", "applications": "应用", "integration": "集成", "download": "下载",
    "device": "设备", "devices": "设备", "musa": "MUSA",
    "knowledge": "知识", "live": "实时", "multimodal": "多模态", "management": "管理", "registration": "登记",
    "pilot": "Pilot", "revision": "修订", "stream": "流式输出", "retrieval": "检索", "image": "镜像",
    "owner": "所有者", "start": "启动", "picker": "选择器", "stub": "替身",
    "analyze": "分析", "application": "应用", "candidate": "候选", "coordinate": "协调", "deploy": "部署",
    "lead": "主控", "owned": "自有", "recover": "恢复", "repair": "修复", "supervisor": "主控",
    "single": "单角色", "ml": "机器学习", "issue": "问题",
}
FILES = {
    "start_local.ps1": "启动本机 Web 入口和 Host，保存两者的进程身份。",
    "stop_local.ps1": "从本机启动记录核对 Host、Web 入口及其子进程，停止可确认归属的进程。",
    "rmsnorm_bf16_check.py": "在已分配的 CUDA 或 MUSA 设备上核验 BF16 RMSNorm 的误差与独立计时。",
    "swiglu_bf16_check.py": "在原生支持 BF16 的 CUDA 卡上，将 SwiGLU 候选及 SGLang 原算子对照 FP64 参考，再对二者交替计时。",
    "pd_site_registration.py": "按 SSH 连接登记控制、观察服务及站点分配的 RDMA 命名空间，核对版本及在途运行后更新。",
    "inference_optimization.py": "冻结单因素推理实验，核对独立复测、成本和回滚作业。",
    "operator_experiment.py": "把服务热点、工作台算子和冻结制品关联到同负载验收。",
    "test_operator_experiment.py": "验证服务热点、算子候选、独立复测与回滚，覆盖 BF16 RMSNorm 的无权重接口、设备调用归属和远端只读制品。",
    "reviewed_baseline.py": "在原根会话冻结已审批的普通部署基线，登记启动作业并核对回收。",
    "test_reviewed_baseline.py": "验证已审批普通部署的所有者启动、幂等、权限、回收和独立验收。",
    "remote_operator.py": "按登记节点、镜像和依赖锁定 SGLang 算子模块，核对任务制品与原模块。",
    "rdma_site.py": "按站点登记核验 RDMA 命名空间、VF、端口、设备和路由，封存两端观察原件。",
    "pd_site_rdma_holder.py": "从站点运行包只读核对持有已登记 RDMA 命名空间的容器、进程代次和每张 VF 的字符设备。",
    "pd_site_rdma_model.py": "在专属 VF 的命名空间中按审批启动模型、固定模型进程与制品，并按原运行回收。",
    "pd_rdma_peer_candidate.py": "为固定 Mooncake 源码生成接收队列观测，核对同一请求实际使用的对端。",
    "pd_rdma_events.py": "按原请求检查发送端原生写入、发送队列及完成事件。",
    "pd_rdma_targets.py": "对照请求的写入范围和 Decode 注册内存代次。",
    "pd_site_rdma_runtime.py": "在有界的站点资格容器中核对已登记 VF、已加载传输库和回收结果。",
    "pd_site_model_elf.py": "从原模型进程的文件映射核对 RDMA 传输库、进程代次和登记摘要。",
    "test_pd_site_model_elf.py": "验证正式模型的 RDMA 传输库取证、代次匹配和缺证据时的结果。",
    "pd_rdma_candidate.py": "核对固定源码并导出原生 RDMA 诊断补丁，检查重编库的 ABI 和探针。",
    "test_pd_rdma_candidate.py": "验证 RDMA 候选的诊断事件、导出边界及原生制品核对。",
    "test_pd_site_rdma_holder.py": "从导出的运行包检查管理员登记的 RDMA 容器，覆盖设备错配、并用、实例替换和缺项。",
    "node_source.py": "按顶层名称提取节点程序，核对源码与 Host 已加载的函数。",
    "speculative_decoding.py": "核对固定 SGLang 版本的 NGRAM 参数与逐请求草稿计数。",
    "service_profile.py": "在受管服务上采集独立请求的算子 trace，核对来源和实际执行模块。",
    "stream_trace.py": "分块读取受限的大型服务 trace，按设备事件时长统计热点。",
    "service_exit.py": "核对普通作业的服务容器代次，归档和读回 Docker 终止状态。",
    "parallel_layout.py": "按模型和镜像能力编译并核对 rank、设备和层分段。",
    "parallel_measurement.py": "复核同请求的 rank 和层测量，用层耗时与参数显存预算计算连续分段。",
    "vllm_prefill_worker.py": "在固定 CUDA vLLM 前向中记录实际输入分块、分配器峰值和 TP 集合操作的输入字节。",
    "vllm_pcp_worker.py": "在固定 FlashMLA 前向中读取两张卡的查询位置、集合通信、缓存内容和引擎容量。",
    "vllm_pcp_measurement.py": "按原请求、两张卡和冻结容量核对上下文并行探针，并返回已测范围。",
    "test_vllm_pcp_worker.py": "回放固定 vLLM 的上下文分片和缓存写入，验证请求、采样与双卡原件。",
    "test_vllm_pcp_measurement.py": "通过本机流式请求验证双卡采集、归档复算和错卡、错 token 反例。",
    "test_mla_pcp_capacity.py": "验证 FlashMLA 逐卡预算、设备算力、清单身份和部署审批。",
    "vllm_layout_worker.py": "在固定版本的 vLLM worker 上记录前向、层、上下文及专家事件。",
    "ray_site.py": "协调两个 Ray 节点的受管启动、请求核验和恢复。",
    "ray_online.py": "在已审阅的 Ray 容器中派发一次文本补全并保存有界流式回执。",
    "serving_ray.py": "关联在线文本请求的租约、模型和两个 CUDA rank，按原尝试核查结果和退役。",
    "serving_pd_standby.py": "在冻结的两端审批和服务限额内按需启动 PD 或 Ray 备用拓扑，核对验收和恢复。",
    "test_pd_standby.py": "核对 PD 冷备用的服务准入、一次启动、验收接流、撤回及失败恢复。",
    "ray_node.py": "执行已批准的节点侧 Ray 容器及网络操作。",
    "ray_bootstrap.py": "在已分配的容器中启动指定 Ray 角色。",
    "ray_worker_probe.py": "从固定 vLLM worker 记录请求和实际前向执行。",
    "serving_control.py": "管理在线服务的路由版本、扩缩、灰度、回切和退役。",
    "serving_comparison.py": "在同一 Host 对照普通、PD 与受管 Ray 服务的聊天请求，保存预热、计时及每次尝试的原始依据。",
    "test_serving_comparison.py": "核对两种或三种服务的同负载对照、范围变化、失败与断线回读。",
    "serving_replicas.py": "核对服务副本的租约、实例身份、启动和排空回执。",
    "serving_requests.py": "按原尝试冻结路由去向，记录流式检点、取消和断线，并按窗口汇总请求告警。",
    "serving_transport.py": "向已核验的服务实例转发推理流并记录响应。",
    "inference_stream.py": "核对一次流式推理的响应身份、输出分支、终止原因和 token 用量。",
    "serving_pd.py": "将获批的活跃双机 PD 运行绑定为服务副本，并核对资源、请求与双端恢复。",
    "pd_online_client.py": "核对两端服务代次，通过原站点提交一次请求并读取同一次流式输出。",
    "pd_site_serving.py": "在原路由命名空间执行在线推理，按请求限制并发、访问时间和结果保留。",
    "test_pd_site_serving.py": "用实际环回 HTTP 流与双端站点状态核对在线生成、取消、丢失回执与重复派发保护。",
    "calibration_evidence.py": "从节点原件核验固定负载输出、各阶段显存、逐 rank 状态池及回收结果。",
    "test_capacity_calibration.py": "验证从资源审批、唯一作业到回收及按原件回填推荐的完整校准流程。",
    "owner_rpc.py": "CLI 通过当前本机 Host 的 Owner 会话提交业务或设置操作。",
    "pd_site_adapter.py": "核对站点身份与冻结配方，协调双机 PD 的启动、独立请求验收和回收。",
    "pd_site_protocol.py": "定义双端站点操作、期限以及 Linux 套接字和对端 UID 的核验规则。",
    "pd_site_server.py": "在 Linux 上以独立账户提供控制或观察套接字，限制请求大小、时间和并发连接数。",
    "pd_site_services.py": "导出站点的 systemd 服务配置，核对目录、状态库和交接给 Owner 的双端身份。",
    "pd_site_control.py": "记录本地准入、启动意图和提交结果，隔离迟到的启动，并在租约到期后继续核对回收。",
    "pd_site_docker.py": "按本站冻结的模型、MUSA 设备和专属中继创建隔离容器，核验容器归属并回收该运行。",
    "pd_site_lane.py": "在原中继容器内收发固定 CPU 探测包，核对进程、端口、阶段顺序和原报文摘要。",
    "pd_site_lane_host.py": "由 Owner 通过两条已登记 SSH 连接转发探测包，核对两端字节摘要并归档结果。",
    "pd_site_probe.py": "在原运行的路由网络命名空间内发出一次固定请求并核验模型短答。",
    "pd_site_check.py": "从已登记节点只读检查控制与观察套接字、SSH 身份与服务 UID。",
    "pd_site_runtime.py": "使用 Linux 进程代次、网络命名空间和已接受的 TCP 连接核对实际容器与进程归属。",
    "pd_site_observer_store.py": "分别保存两端启动前基线、原路由登记、一次性 HTTP 探针及退役记录。",
    "pd_site_observer.py": "读取独立采集的节点材料，核验就绪进程、一次性短答、Decode 捕获和恢复记录。",
    "pd_slice_segments.py": "核对异宽 Prefill 发送段与同一传输会话的源页、目标位置和实际完成字节。",
    "test_pd_slice_segments.py": "复放冻结连接器的多段写入，核对两端读回、错段拒绝和旧审批的兼容性。",
    "pd_site_decode.py": "生成固定 SGLang 的 Decode 观察候选，核对请求目标写入、实际提交与进程身份。",
    "pd_site_content.py": "按请求核对直接 KV 和 Mamba 张量的登记布局、字节范围与内容摘要。",
    "pd_site_capture.py": "在独立 Linux 观察进程中限定 Decode 采集窗口，按进程序号、发送计数与代次封存结果。",
    "pd_site_prefill.py": "在调度阶段冻结请求应传的页和状态，核对 Mooncake 实际提交的缓冲区、末块和返回。",
    "pd_site_prefill_capture.py": "由独立观察进程采集 Prefill 各 rank 对同一请求的逐块传输，封存现场诊断和未确认项。",
    "pd_site_dp_sources.py": "核验站点已审批用途、角色清单与原中继，从容器导出固定源码供审阅。",
    "pd_attention_dp_sources.py": "保存双组 Attention DP 发行版本、原件和诊断配方的固定摘要。",
    "pd_attention_dp.py": "为两个角色生成请求路由、KV 读写与 Decode 提交的诊断补丁。",
    "pd_site_mtml.py": "通过 MTML 2.4.0 核对 PCI 设备的硬件 UUID，供站点复核实际参与和空闲的卡。",
    "pd_attention_dp_native.py": "核验原生传输初始化、进程代次以及实际监听套接字。",
    "pd_attention_dp_runtime.py": "独立采集双组请求窗口，对照物理设备、监听端点、发送和提交。",
    "test_pd_attention_dp_runtime.py": "验证双组采集、空闲组归属以及进程或监听套接字发生变化时的拒绝。",
    "test_pd_attention_dp_native.py": "核对原生传输的 RPC 和数据监听，覆盖错进程、错端口和代次变化。",
    "pd_source_reference.py": "在 Owner 原始数据库的同一只读快照中复核和导出角色源码清单。",
    "test_pd_site_dp_sources.py": "验证跨组路由、传输协议与主存缓存的独立读取授权、容器代次和有界导出。",
    "test_pd_source_reference.py": "验证角色清单导出、只读事务及并发更新时的快照一致性。",
    "test_pd_official_dp_routing.py": "用公开 SGLang 源码回放双组路由、端点登记与接收确认。",
    "test_pd_hicache_source_replay.py": "回放 Decode 主存前缀恢复，区分实际复制、设备完成与单纯就绪。",
    "pd_hicache_export.py": "校验五份 Decode 源码并导出单请求主存缓存诊断包。",
    "pd_hicache_capture.py": "从 Decode 原始派发、完成事件和请求页表读取有界的逐层 K/V 复制证据。",
    "pd_site_candidates.py": "分别导出站点服务运行包与固定 SGLang 源码的角色观测候选，提供文件和包的 SHA-256。",
    "pd_site_bundle.py": "核对候选归档、清单与固定源码，按摘要原子安装，并复核容器使用的只读文件。",
    "pd_site_packages.py": "冻结镜像的离线依赖来源和预算，从原审批恢复缓存并验证任务的只读挂载。",
    "pd_site_overlay.py": "在冻结镜像中定位和核验各角色的上游原件，确定只读候选文件的挂载位置。",
    "pd_site_gateway_enrollment.py": "登记双组固定网关的本地代理，按进程代次、网络命名空间与监听套接字核对角色审批。",
    "pd_gateway_host.py": "按原任务双端登记转发一次 PD 请求，并核验各端控制与独立观察的回执。",
    "pd_site_gateway.py": "逐笔记录网关连接的传输字节、目标写入和对端确认。",
    "pd_site_gateway_control.py": "在原任务的网络载体内启动网关，按序转发，封存与回收连接。",
    "pd_site_gateway_guest.py": "在已登记的容器内转发已审阅的模型连接，并与独立观察账户通信。",
    "pd_site_gateway_observer.py": "以独立站点身份核验实际进程、连接和传输内容，保存网关回执。",
    "pd_site_gateway_receipt.py": "复算两个站点的实际连接、写入范围和请求观测是否对应。",
    "test_pd_gateway_host.py": "覆盖两端网关登记、审批、原请求验收、断线和恢复。",
    "test_pd_site_gateway.py": "核对网关进程拥有的实际 TCP 连接和写入帧。",
    "test_pd_site_gateway_linux.py": "在 Linux 上核对网关观察账户、进程代次和本机套接字。",
    "test_pd_site_gateway_receipt.py": "检验双端流、原生目标范围与独立观察的正反例。",
    "test_pd_site_gateway_ssh.py": "通过两个实际 SSH 会话验证网关转发、回执和中断回收。",
    "test_pd_site_gateway_enrollment.py": "核对双组原件、只读挂载和启动守卫，覆盖固定代理登记、变更以及过期回执。",
    "pd_site_collection.py": "按同一请求、角色、rank 和缓冲区逐项匹配发送与实际写入，分别保存已采集和待核实的结果。",
    "test_pd_site_server.py": "验证站点连接的 UID、帧与期限，覆盖重连、占用和套接字被替换。",
    "test_pd_site_control.py": "验证并发、未知提交、进程退出、租约到期及原控制回执的恢复。",
    "test_pd_site_docker.py": "验证冻结配方与设备、Docker 容器身份、实际沙箱限制和原运行的故障回收。",
    "test_pd_site_lane.py": "验证双端 CPU 收发摘要、原 Prefill 会话和确认阶段，拦截外来报文和被替换的收据。",
    "test_pd_site_observer.py": "验证独立观测的范围、时效、运行代次、一次性探针、逐 rank 捕获和恢复状态。",
    "test_pd_site_prefill.py": "验证逐块 KV、额外状态与辅助发送各自的结果，以及丢包和未观测的路径。",
    "test_pd_site_candidates.py": "验证候选导出、原件校验、文件路径及并发导出的完整性。",
    "test_pd_site_bundle.py": "验证候选归档、只读权限、失联后重试和并发发布，拒绝源码或文件身份被替换。",
    "test_pd_site_packages.py": "验证离线依赖审批、来源、磁盘与时间额度、缓存复用和内容变化的回执。",
    "test_pd_site_check.py": "检查节点诊断的只读权限、套接字身份与登记变更处理。",
    "test_pd_site_observer_store.py": "验证原始基线、并发探针、进程重启、退役及未知回执的持久保存。",
    "test_pd_site_decode.py": "验证 Decode 事件的内核发送者、进程代次、设备映射、提交与中止状态。",
    "test_pd_site_content.py": "用可独立改写的模拟张量核验 Prefill 和 Decode 的范围、位置及逐片段内容。",
    "test_pd_host_lifecycle.py": "从 Owner 入口验证双端审阅、一次性批准、原任务恢复和证据查询。",
    "test_pd_site_adapter.py": "验证站点身份、冷启动等待、独立引擎证据和恢复前后对账。",
    "test_pd_site_probe.py": "用本机 HTTP 服务验证单次模型请求、超时、返回内容和探针作用域。",
    "__init__.py": "Python 包入口。",
    "README.md": "本目录的用途和文件索引。",
    "SKILL.md": "该角色技能的职责、使用条件和操作约定。",
    "package.json": "Node 包信息、入口或依赖声明。",
    "package-lock.json": "Node 依赖的精确版本与完整性信息。",
    "index.mjs": "插件或模块的注册入口。",
    "client.js": "对应功能的浏览器界面和交互。",
    "en.json": "项目界面、使用说明和架构图的英文文案；中文为源码原文。",
    "localization.py": "本地化项目自有目录，不改写用户配置与业务数据。",
    "pilot_lead.txt": "Web 主控的通用对话、上下文与证据约定。",
    "gpu_profile_check.py": "在任务容器中采集候选的内核事件或当前流的算子计时。",
    "distributed_preparation.py": "整理跨机方案中每个角色的资源、资产与命令检查。",
    "distributed_readiness_browser.mjs": "在真实浏览器核对两种屏宽下的当前准备项、历史镜像证据与授权缺口。",
    "current_service_browser.mjs": "从真实浏览器为暂停任务提交当前服务的验收，核对原任务详情。",
    "calibration_browser.mjs": "在真实浏览器中验收容量校准、普通部署试跑、布局比较及归档操作。",
    "pd_participants.py": "根据已审阅布局核对当前请求实际参与的 DP 设备。",
    "pd_baseline_history.py": "按物理节点、模型内容与镜像匹配已成功的单机生成，给新方案返回带来源的历史实测。",
    "pd_baseline_report.py": "重建两次单机冻结配方，核对权重、运行材料和测量条件，给出单项调优的实测差异。",
    "pd_model_verification.py": "按登记的文件清单核验模型权重，把内容摘要和读取条件关联到同一模型的两次运行。",
    "pd_model_transport_ports.py": "通过容器身份、物理设备、进程和套接字记录，核对模型每个 rank 实际监听的传输端口。",
    "pd_model_peer_admission.py": "依据两个节点的最新容器与传输端口观测，核准已审阅模型的数据连接。",
    "pd_model_rank_residency.py": "根据各 rank 的实际显存占用确定主要物理 GPU，并保存节点与 Owner 时钟之间的观测区间。",
    "pd_pair_retest.py": "核对双机历史请求及两端冻结配方，用新的运行编号、请求编号和租约生成复测设置。",
    "pd_batch_comparison.py": "重建传输批宽变更涉及的引擎源码，逐角色核对实际文件、冻结环境、权重与受管请求。",
    "test_pd_batch_comparison.py": "验证批宽归因需要完整引擎树和真实冻结条件，覆盖文件漂移、缺失回执与抽样不符。",
    "pd_engine_inventory.py": "从已授权的角色容器只读采集完整引擎文件清单，前后核查同一容器代次与文件身份。",
    "test_pd_engine_inventory.py": "验证节点独立采集器的清单编码，并覆盖文件替换、代次变化、别名与预算限制。",
    "pd_workload_timing.py": "将热态请求与同一个 bootstrap room 的 Prefill rank 记录匹配，保存混合状态传输耗时及证据覆盖率。",
    "pd_staging_recovery.py": "按运行标识、文件摘要和目录身份核查容器创建前留下的暂存文件。",
    "node_argv.py": "在启动节点进程前校验 Linux 单参数字节数和 Windows 完整命令行长度。",
    "pd_node_submission.py": "将节点程序已冻结的附件随标准输入提交，按原摘要校验后写入任务工作区。",
    "test_pd_node_submission.py": "验证节点提交的参数限制、附件完整性、原程序行为和启动前拒绝。",
    "test_pd_model_rank_residency.py": "验证多卡显存矩阵、设备归属、时钟区间和证据不足时的拒绝。",
    "test_pd_model_transport_ports.py": "验证模型传输端口与对应进程、设备及容器的归属，覆盖重绑和观测不完整的情形。",
    "pd_peer_data.py": "在已授权的两端流之间传递数据帧，核对通道身份、序号、截止时间和可用窗口。",
    "test_pd_peer_data.py": "验证两端数据帧的授权、顺序、流量限制、到期关闭及冻结配方。",
    "pd_peer_report.py": "配对核查两端的发送与接收字节、流关闭状态和审阅身份，归档每轮结果。",
    "test_pd_peer_report.py": "验证两端计数的一致性、回执身份校验和未完成测量的保留。",
    "test_pd_model_verification.py": "验证两轮运行能共用一次权重核查，并覆盖额度、内容不符和权限撤回等情形。",
    "wheel_cache.py": "按明确版本、Python ABI 和平台从 PyPI 获取 wheel，核对字节数和摘要，保留来源回执。",
    "wheel_abi.py": "静态读取缓存 wheel 中指定 ELF 的依赖，按目标镜像已观测到的动态库名称逐项比对。",
    "native_build.py": "Owner 审阅登记节点、固定源码、镜像与配额，通过冻结的原生依赖配方运行、导出和恢复。",
    "native_build_worker.py": "在节点核对构建材料、执行根和权限，管理任务专属 CPU 容器、产物与回收。",
    "native_build_guest.py": "在断网的非 root 容器中按固定 CMake 配方构建 Mooncake 传输组件并核对输出。",
    "native_build_sources.py": "登记可离线构建的源码仓库、确切提交、归档大小和内容摘要。",
    "resource_transport.py": "按登记的主机指纹连接 SSH 跳板和节点，在原时限内重试瞬时握手故障。",
    "resource_pid.py": "核对历史校准容器、宿主机和 cgroup 祖先，计算当次可用的 PID 余量。",
    "test_resource_pid_headroom.py": "复核 PID 余量、内核计数、父组变化和观测不完整时的处理。",
    "test_ssh_setup_recovery.py": "验证 SSH 跳板恢复、主机指纹、认证和总时限，确保已提交命令不会重放。",
    "test_native_build.py": "验证原生依赖的源码校验、离线容器、TCP 头布局、产物导出和任务回收。",
    "pd_container.py": "在任务专属禁网容器中使用冻结配方启动 SGLang 服务、路由并发送一次关联请求。",
    "pd_rehearsal.py": "冻结单机对照或双机 PD 配方，核对引擎与占卡，通过直连或路由提交有标识的生成请求。",
    "pd_transfer_probe.py": "在专属 CPU 或 MUSA 缓冲间验证一次定长写入，核对发送结果、原生状态和目的端内容。",
    "pd_transport_benchmark.py": "按 rank 核对跨机 MUSA 批量写入的字节数、内容摘要、耗时和两端退出状态。",
    "pd_state_batch_material.py": "导出批量写入程序、两份固定依赖和校验清单，供已登记的容器使用。",
    "pd_state_batch_worker.py": "在单个获准的 MUSA rank 上执行十二块定长缓冲的传输并生成回执。",
    "test_pd_state_batch_material.py": "验证批量写入程序的导出内容、依赖摘要和运行回执。",
    "pd_transfer_material.py": "按运行归档双机冻结配方，核对两端的配方摘要、传输参数与源码及原生库身份。",
    "test_pd_transport_benchmark.py": "以固定缓冲验证批量写入回执对设备归属、内容、字节数和时序的要求。",
    "pd_fixture_channel.py": "通过受管通道依次调度两个传输探针，由现场适配器核对容器设备和已批准的监听端口。",
    "pd_trial.py": "绑定试跑、模型、镜像与设备，诊断请求级传输证据并保存脱敏回执和恢复状态。",
    "pd_owned_run.py": "核验预置容器、通道与物理 GPU 归属，驱动双机 PD 或单机推理基线，并结算对应资源。",
    "pd_workspace.py": "绑定运行目录与模型文件系统身份，审阅宿主实验残留、引用和归档证据。",
    "pd_workload_probe.py": "在路由容器内向固定的本机端口发送少量流式请求，记录输入输出摘要、用时与 token 使用量。",
    "pd_workload.py": "绑定冻结配置与逐请求测量，保存预热和热态样本，为单机或双机的候选对照提供核查入口。",
    "pd_capacity.py": "按角色计算模型、完整 KV 与混合注意力状态的容量边界，列出仍需采集的数据。",
    "pd_cpu_affinity.py": "按实际引擎绑核算法与节点可用 CPU 分配各 TP rank 的核，并核对已预置的容器。",
    "deployment_advice.py": "按模型、目标负载、设备容量及权限比较单卡、单机 TP 与 PD 候选，生成资源申请参数。",
    "deployment_comparison.py": "从两次普通部署的正式作业、启动与请求原件复核同节点 TP 对照。",
    "deployment_decision.py": "按相同负载的独立作业选择单机布局，保存原件引用并管理任务会话的分享。",
    "deployment_history.py": "按当前访问权限为单机候选核对历史部署条件，从匹配作业的原件还原测量结果。",
    "registration_retirement.py": "退役临时登记前，核对引用它的任务、原始审批、运行记录和租约。",
    "test_registration_retirement.py": "复核跨会话实验登记的全部消费任务、租约、并发变动和退役回执。",
    "deployment_knowledge.py": "按平台、物理节点、模型与镜像查询资料和已结算的导入探测，标出失效条件。",
    "test_deployment_knowledge.py": "覆盖平台隔离、环境变化、反例取代旧证据及未知平台的通用验证流程。",
    "test_deployment_advice.py": "验证登记资源选型、单机资源申请、不同引擎的显存参数与证据不足时的处理。",
    "test_operator_experiment.py": "验证服务热点、算子候选、独立复测与回滚，覆盖 BF16 RMSNorm 的无权重接口、设备调用归属和远端只读制品。",
    "pd_recommend.py": "核对登记模型、节点身份、镜像和观测，汇总部署建议与已有 PD 实验证据。",
    "pd_sandbox.py": "从节点登记确定容器挂载、写入额度和专属目录，核对远程实际文件系统。",
    "read-pool.mjs": "有界领域读取进程池；操作白名单、取消、超时与异常处理。",
    "diagnostics.mjs": "主控阶段耗时的有限内存统计，不保存会话内容。",
    "native-history.mjs": "通过原生 JSONL 存储读写会话，将损坏历史的原始诊断保留在 Host 日志。",
    "native-delegation.mjs": "复用原生专家工具，并按当前请求限制工具展示与准入。",
    "gated-tools.mjs": "将当前意图准入应用到原生工具注册与提示。",
    "native-compaction.mjs": "本地固定回复延后自动历史压缩，业务轮沿用原生压缩。",
    "native-controls.mjs": "按当前请求准入原生子智能体控制工具。",
    "native-skill.mjs": "按当前请求准入原生技能加载工具。",
    "cli.mjs": "对应功能的 Node 命令行入口。",
    "ci.yml": "安装依赖并运行完整回归的 CI 工作流。",
    "Dockerfile": "定义隔离执行环境的容器镜像。",
    "architecture.json": "系统组件、关系与模块图的同源数据。",
    "usage_guide.json": "业务入口、步骤和权限说明的同源目录。",
    "intent_catalog.json": "业务意图及动作分类目录。",
    "workflow.gif": "主页展示的五阶段推理交付流程动画。",
    "preview.webp": "使用演示数据截取的 Pilot 界面预览动画。",
    "architecture.svg": "主页展示的系统分层图。",
    "real-task.example.json": "仓库修复任务的可编辑示例。",
    "conftest.py": "为 pytest 提供共享配置和测试夹具。",
    "ARCHITECTURE.md": "系统分层、数据流和代码边界。",
    "CURRENT_GUIDE.md": "从业务目录生成的使用指南。",
    "DEVELOPMENT.md": "开发流程、回归命令和文档维护方法。",
    "PILOT_ARCHITECTURE_MAP.md": "从架构目录生成的组件和模块图册。",
    "PLAN.md": "各项能力的验证进展、适用范围和下一步验收条件。",
    "BUSINESS_TEST_MATRIX.md": "业务功能与相关测试脚本的映射。",
    "FULL_TEST_CATALOG.md": "自动发现的 Python、Node 测试及辅助脚本目录。",
    "business_test_map.json": "业务功能到测试文件的机器可读映射。",
    "render_workflow.py": "生成主页流程动画，需安装 Pillow 和中文字体。",
    "render_preview.py": "将演示界面截图合成为主页预览动画。",
    "update_directory_readmes.py": "生成或检查各目录的 README 索引。",
    "session-repair.mjs": "完整验证原生会话，识别并修复旧版范围过滤造成的记录时序错误。",
    "session-repair-store.mjs": "检查本地历史，在持有会话锁和备份后写入已验证的修复。",
    "session_repair.test.mjs": "验证历史修复的事件范围、多帧完整性和未知损坏处理。",
    "session_repair_store.test.mjs": "验证历史修复的文件锁、备份和重复执行行为。",
    "chat_history_browser.mjs": "从原生 Web 侧栏重开历史会话并核对对话内容。",
    "cpu_ray_gateway.py": "隔离 CPU Ray 实验使用的受限网络中继原型。",
}


def topic(name: str) -> str:
    parts = re.split(r"[-_.]+", name.lower())
    return " ".join(WORDS.get(word, word) for word in parts if word and word not in {"test", "tests", "py", "js", "mjs"}) or "目录"


def describe_directory(path: Path) -> str:
    relative = path.relative_to(ROOT).as_posix()
    if relative in DIRECTORIES:
        return DIRECTORIES[relative]
    if relative.startswith("harness/runtime/plugins/") and path.name in PLUGIN:
        return PLUGIN[path.name] + "插件。"
    if relative.startswith("skills/"):
        return topic(path.name) + "角色技能。"
    return topic(path.name) + "相关文件。"


def describe_file(path: Path) -> str:
    if path.name in FILES:
        return FILES[path.name]
    name = path.name
    if path.suffix == ".py":
        if "fixture" in path.stem:
            return "为" + topic(path.stem.replace("fixture", "")) + "测试提供夹具。"
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
            doc = (ast.get_docstring(tree) or "").splitlines()
        except (OSError, SyntaxError, UnicodeError):
            doc = []
        if path.parent.name == "tests" or name.startswith("test_"):
            return "验证" + topic(path.stem) + "相关行为与边界。"
        if doc and len(doc[0]) <= 140:
            return doc[0].strip().replace("|", "\\|")
        return topic(path.stem) + "相关实现。"
    if name.endswith((".test.mjs", ".test.js", ".test.cjs")):
        return "验证" + topic(name) + "的交互或插件行为。"
    if path.suffix == ".md":
        try:
            first = next((s.strip("# ").strip() for s in path.read_text(encoding="utf-8").splitlines() if s.startswith("# ")), "")
        except (OSError, UnicodeError):
            first = ""
        return (first or topic(path.stem)) + "。"
    if path.suffix == ".svg":
        return topic(path.stem) + "架构图。"
    if path.suffix == ".json":
        return topic(path.stem) + "的结构化配置或数据。"
    if path.suffix in {".mjs", ".js"}:
        return topic(path.stem) + "相关的 Node 模块。"
    if path.suffix in {".sh", ".ps1", ".cmd"}:
        return topic(path.stem) + "操作脚本。"
    if path.suffix == ".txt":
        return topic(path.stem) + "角色提示词。"
    if name.endswith(".tar.gz"):
        return "固定来源的公开评测源码归档。"
    return topic(path.stem) + "相关文件。"


def link(name: str, directory: bool = False) -> str:
    suffix = "/README.md" if directory else ""
    return f"[{name}]({quote(name)}{suffix})"


def public_entries() -> set[Path] | None:
    if not (ROOT / ".git").exists():
        return None
    output = subprocess.check_output(["git", "ls-files", "-coz", "--exclude-standard", "--", *TOP], cwd=ROOT)
    paths = {ROOT / os.fsdecode(name) for name in output.split(b"\0") if name}
    return paths | {ROOT / parent for path in paths for parent in path.relative_to(ROOT).parents}


def render(path: Path, entries: set[Path] | None = None) -> str:
    items = [x for x in path.iterdir() if (entries is None or x in entries) and not x.is_symlink()]
    children = sorted((x for x in items if x.is_dir() and x.name not in SKIP and not x.name.endswith(".egg-info")), key=lambda p: p.name.casefold())
    files = sorted((x for x in items if x.is_file() and x.name != "README.md" and x.suffix not in {".pyc", ".pyo"}), key=lambda p: p.name.casefold())
    lines = [f"# {path.name}", "", describe_directory(path), ""]
    if children:
        lines.extend(["## 子目录", "", "| 目录 | 内容 |", "| --- | --- |"])
        lines.extend(f"| {link(child.name, True)} | {describe_directory(child)} |" for child in children)
        lines.append("")
    lines.extend(["## 文件", "", "| 文件 | 内容 |", "| --- | --- |", "| [README.md](README.md) | 本目录的用途和文件索引。 |"])
    lines.extend(f"| {link(file.name)} | {describe_file(file).replace(chr(10), ' ')} |" for file in files)
    lines.extend(["", "目录内容调整后，运行 `python scripts/update_directory_readmes.py` 更新索引。", ""])
    directory_index = "\n".join(lines)
    if path == ROOT / ".github":
        # GitHub displays .github/README.md ahead of the root README. Mirror the
        # project introduction there, while keeping the directory index available.
        project = (ROOT / "README.md").read_text(encoding="utf-8")

        def from_github(match: re.Match) -> str:
            target = match.group(2)
            if target.startswith(("#", "/", "http://", "https://", "mailto:")):
                return match.group(0)
            return match.group(1) + "../" + target + match.group(3)

        project = re.sub(r"(\]\()([^\s)]+)(\))", from_github, project)
        return project.rstrip() + "\n\n<details>\n<summary>.github 目录文件</summary>\n\n" + directory_index + "\n</details>\n"
    return directory_index


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    entries = public_entries()
    directories = []
    for top in TOP:
        base = ROOT / top
        if not base.is_dir():
            continue
        for current, subdirs, _ in os.walk(base):
            subdirs[:] = [name for name in subdirs if name not in SKIP and not name.endswith(".egg-info")
                          and (entries is None or Path(current, name) in entries) and not Path(current, name).is_symlink()]
            directories.append(Path(current))
    stale = []
    for directory in sorted(directories):
        target = directory / "README.md"
        expected = render(directory, entries)
        if not target.exists() or target.read_text(encoding="utf-8") != expected:
            if args.check:
                stale.append(target.relative_to(ROOT).as_posix())
            else:
                target.write_text(expected, encoding="utf-8")
    if stale:
        print("Stale or missing directory indexes:", *stale, sep="\n")
        return 1
    print(f"Directory indexes {'checked' if args.check else 'updated'}: {len(directories)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
