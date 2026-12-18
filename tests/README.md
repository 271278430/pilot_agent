# tests

Python 和 Node 回归测试、夹具与业务覆盖索引。

## 文件

| 文件 | 内容 |
| --- | --- |
| [README.md](README.md) | 本目录的用途和文件索引。 |
| [brand_version.test.mjs](brand_version.test.mjs) | 验证界面标识 版本的交互或插件行为。 |
| [budget_reservations.test.mjs](budget_reservations.test.mjs) | 验证预算 预留的交互或插件行为。 |
| [build_context.test.mjs](build_context.test.mjs) | 验证构建 上下文的交互或插件行为。 |
| [business_intent.test.mjs](business_intent.test.mjs) | 验证业务 意图的交互或插件行为。 |
| [business_test_map.json](business_test_map.json) | 业务功能到测试文件的机器可读映射。 |
| [BUSINESS_TEST_MATRIX.md](BUSINESS_TEST_MATRIX.md) | 业务功能与相关测试脚本的映射。 |
| [calibration_browser.mjs](calibration_browser.mjs) | 在真实浏览器中验收容量校准、普通部署试跑、布局比较及归档操作。 |
| [chat_history_browser.mjs](chat_history_browser.mjs) | 从原生 Web 侧栏重开历史会话并核对对话内容。 |
| [conftest.py](conftest.py) | 为 pytest 提供共享配置和测试夹具。 |
| [current_service_browser.mjs](current_service_browser.mjs) | 从真实浏览器为暂停任务提交当前服务的验收，核对原任务详情。 |
| [distributed_readiness_browser.mjs](distributed_readiness_browser.mjs) | 在真实浏览器核对两种屏宽下的当前准备项、历史镜像证据与授权缺口。 |
| [domain_authorization.test.mjs](domain_authorization.test.mjs) | 验证领域 权限的交互或插件行为。 |
| [execution_sandbox.test.mjs](execution_sandbox.test.mjs) | 验证执行 沙箱的交互或插件行为。 |
| [expert_admission.test.mjs](expert_admission.test.mjs) | 验证专家 准入的交互或插件行为。 |
| [fleet_assets_ui.test.mjs](fleet_assets_ui.test.mjs) | 验证远端节点 资产 界面的交互或插件行为。 |
| [FULL_TEST_CATALOG.md](FULL_TEST_CATALOG.md) | 自动发现的 Python、Node 测试及辅助脚本目录。 |
| [history_isolation.test.mjs](history_isolation.test.mjs) | 验证历史记录 隔离的交互或插件行为。 |
| [host_settings.test.mjs](host_settings.test.mjs) | 验证主控 设置的交互或插件行为。 |
| [host_settings_ui.test.mjs](host_settings_ui.test.mjs) | 验证主控 设置 界面的交互或插件行为。 |
| [infra_interaction.test.mjs](infra_interaction.test.mjs) | 验证基础设施 交互的交互或插件行为。 |
| [intent_fixture.py](intent_fixture.py) | 为意图测试提供夹具。 |
| [mcp_fixture.py](mcp_fixture.py) | 为MCP测试提供夹具。 |
| [native_multimodal_probe.mjs](native_multimodal_probe.mjs) | 原生 多模态 探测相关的 Node 模块。 |
| [node_business_ui.test.mjs](node_business_ui.test.mjs) | 验证节点 业务 界面的交互或插件行为。 |
| [pd_prefill_cpu_scenario.py](pd_prefill_cpu_scenario.py) | 验证pd prefill CPU scenario相关行为与边界。 |
| [plan_result_ui.test.mjs](plan_result_ui.test.mjs) | 验证方案 结果 界面的交互或插件行为。 |
| [preview_transport.test.mjs](preview_transport.test.mjs) | 验证预览 传输的交互或插件行为。 |
| [request_intent.test.mjs](request_intent.test.mjs) | 验证请求 意图的交互或插件行为。 |
| [sandbox_mcp_fixture.py](sandbox_mcp_fixture.py) | 为沙箱 MCP测试提供夹具。 |
| [sandbox_stub.mjs](sandbox_stub.mjs) | 沙箱 替身相关的 Node 模块。 |
| [session_repair.test.mjs](session_repair.test.mjs) | 验证历史修复的事件范围、多帧完整性和未知损坏处理。 |
| [session_repair_store.test.mjs](session_repair_store.test.mjs) | 验证历史修复的文件锁、备份和重复执行行为。 |
| [test_acceptance.py](test_acceptance.py) | 验证验收相关行为与边界。 |
| [test_app_completion.py](test_app_completion.py) | 验证应用 完成相关行为与边界。 |
| [test_app_memory.py](test_app_memory.py) | 验证应用 记忆相关行为与边界。 |
| [test_architecture.py](test_architecture.py) | 验证架构相关行为与边界。 |
| [test_asset_official_approval.py](test_asset_official_approval.py) | 验证资产 官方 审批相关行为与边界。 |
| [test_atomic_json.py](test_atomic_json.py) | 验证原子写入 json相关行为与边界。 |
| [test_budget_reservations.py](test_budget_reservations.py) | 验证预算 预留相关行为与边界。 |
| [test_build_validation.py](test_build_validation.py) | 验证构建 校验相关行为与边界。 |
| [test_build_workbench.py](test_build_workbench.py) | 验证构建 工作台相关行为与边界。 |
| [test_business_intent.py](test_business_intent.py) | 验证业务 意图相关行为与边界。 |
| [test_capacity_calibration.py](test_capacity_calibration.py) | 验证从资源审批、唯一作业到回收及按原件回填推荐的完整校准流程。 |
| [test_cli.py](test_cli.py) | 验证命令行相关行为与边界。 |
| [test_compaction_policy.py](test_compaction_policy.py) | 验证上下文压缩 策略相关行为与边界。 |
| [test_composition_settings_scope.py](test_composition_settings_scope.py) | 验证组合 设置 范围相关行为与边界。 |
| [test_container_acceptance_default.py](test_container_acceptance_default.py) | 验证容器 验收 默认值相关行为与边界。 |
| [test_container_build_recovery.py](test_container_build_recovery.py) | 验证容器 构建 恢复相关行为与边界。 |
| [test_container_runtime.py](test_container_runtime.py) | 验证容器 运行时相关行为与边界。 |
| [test_dedicated_image_store.py](test_dedicated_image_store.py) | 验证dedicated 镜像 持久化相关行为与边界。 |
| [test_delivery_analysis.py](test_delivery_analysis.py) | 验证交付 分析相关行为与边界。 |
| [test_delivery_engine_assets.py](test_delivery_engine_assets.py) | 验证交付 引擎 资产相关行为与边界。 |
| [test_delivery_terminal.py](test_delivery_terminal.py) | 验证交付 终端相关行为与边界。 |
| [test_deployment_advice.py](test_deployment_advice.py) | 验证登记资源选型、单机资源申请、不同引擎的显存参数与证据不足时的处理。 |
| [test_deployment_knowledge.py](test_deployment_knowledge.py) | 覆盖平台隔离、环境变化、反例取代旧证据及未知平台的通用验证流程。 |
| [test_deployment_scope.py](test_deployment_scope.py) | 验证部署 范围相关行为与边界。 |
| [test_directory_readmes.py](test_directory_readmes.py) | 验证directory readmes相关行为与边界。 |
| [test_distributed_cpu_relay.py](test_distributed_cpu_relay.py) | 验证跨节点 CPU 中继相关行为与边界。 |
| [test_distributed_executor_epoch.py](test_distributed_executor_epoch.py) | 验证跨节点 executor epoch相关行为与边界。 |
| [test_distributed_fencing.py](test_distributed_fencing.py) | 验证跨节点 fencing相关行为与边界。 |
| [test_distributed_planning.py](test_distributed_planning.py) | 验证跨节点 规划相关行为与边界。 |
| [test_distributed_recovery.py](test_distributed_recovery.py) | 验证跨节点 恢复相关行为与边界。 |
| [test_domain_evaluation.py](test_domain_evaluation.py) | 验证领域 评测相关行为与边界。 |
| [test_engine_lifecycle.py](test_engine_lifecycle.py) | 验证引擎 生命周期相关行为与边界。 |
| [test_engine_official_approval.py](test_engine_official_approval.py) | 验证引擎 官方 审批相关行为与边界。 |
| [test_engine_source.py](test_engine_source.py) | 验证引擎 源码相关行为与边界。 |
| [test_environment.py](test_environment.py) | 验证环境相关行为与边界。 |
| [test_execution_sandbox.py](test_execution_sandbox.py) | 验证执行 沙箱相关行为与边界。 |
| [test_expert_routing.py](test_expert_routing.py) | 验证专家 路由相关行为与边界。 |
| [test_failed_engine_logs.py](test_failed_engine_logs.py) | 验证失败 引擎 日志相关行为与边界。 |
| [test_fleet_assets.py](test_fleet_assets.py) | 验证远端节点 资产相关行为与边界。 |
| [test_fleet_worker.py](test_fleet_worker.py) | 验证远端节点 执行器相关行为与边界。 |
| [test_full_project_check.py](test_full_project_check.py) | 验证完整 项目 检查相关行为与边界。 |
| [test_git_environment.py](test_git_environment.py) | 验证Git 环境相关行为与边界。 |
| [test_goal_applications.py](test_goal_applications.py) | 验证目标 应用相关行为与边界。 |
| [test_gpu_occupancy.py](test_gpu_occupancy.py) | 验证GPU 占用相关行为与边界。 |
| [test_harness_host.py](test_harness_host.py) | 验证Harness 主控相关行为与边界。 |
| [test_harness_integration.py](test_harness_integration.py) | 验证Harness 集成相关行为与边界。 |
| [test_host_settings.py](test_host_settings.py) | 验证主控 设置相关行为与边界。 |
| [test_host_settings_contract.py](test_host_settings_contract.py) | 验证主控 设置 协议相关行为与边界。 |
| [test_inference_controls.py](test_inference_controls.py) | 验证推理 控制相关行为与边界。 |
| [test_inference_metrics.py](test_inference_metrics.py) | 验证推理 指标相关行为与边界。 |
| [test_inference_optimization.py](test_inference_optimization.py) | 验证推理 optimization相关行为与边界。 |
| [test_inference_rollout_scenario.py](test_inference_rollout_scenario.py) | 验证推理 rollout scenario相关行为与边界。 |
| [test_infra.py](test_infra.py) | 验证基础设施相关行为与边界。 |
| [test_infra_benchmark.py](test_infra_benchmark.py) | 验证基础设施 基准测试相关行为与边界。 |
| [test_infra_download.py](test_infra_download.py) | 验证基础设施 下载相关行为与边界。 |
| [test_infra_interaction.py](test_infra_interaction.py) | 验证基础设施 交互相关行为与边界。 |
| [test_infra_official_host.py](test_infra_official_host.py) | 验证基础设施 官方 主控相关行为与边界。 |
| [test_infra_transport.py](test_infra_transport.py) | 验证基础设施 传输相关行为与边界。 |
| [test_intent_scope_host.py](test_intent_scope_host.py) | 验证意图 范围 主控相关行为与边界。 |
| [test_knowledge.py](test_knowledge.py) | 验证知识相关行为与边界。 |
| [test_live_app_acceptance.py](test_live_app_acceptance.py) | 验证实时 应用 验收相关行为与边界。 |
| [test_mcp_http.py](test_mcp_http.py) | 验证MCP HTTP相关行为与边界。 |
| [test_mcp_official_host.py](test_mcp_official_host.py) | 验证MCP 官方 主控相关行为与边界。 |
| [test_mla_pcp_capacity.py](test_mla_pcp_capacity.py) | 验证 FlashMLA 逐卡预算、设备算力、清单身份和部署审批。 |
| [test_model_protocol.py](test_model_protocol.py) | 验证模型 协议相关行为与边界。 |
| [test_multimodal_host.py](test_multimodal_host.py) | 验证多模态 主控相关行为与边界。 |
| [test_musa_devices.py](test_musa_devices.py) | 验证MUSA 设备相关行为与边界。 |
| [test_native_build.py](test_native_build.py) | 验证原生依赖的源码校验、离线容器、TCP 头布局、产物导出和任务回收。 |
| [test_native_history_isolation.py](test_native_history_isolation.py) | 验证原生 历史记录 隔离相关行为与边界。 |
| [test_node_business_management.py](test_node_business_management.py) | 验证节点 业务 管理相关行为与边界。 |
| [test_node_registration.py](test_node_registration.py) | 验证节点 登记相关行为与边界。 |
| [test_operator_experiment.py](test_operator_experiment.py) | 验证服务热点、算子候选、独立复测与回滚，覆盖 BF16 RMSNorm 的无权重接口、设备调用归属和远端只读制品。 |
| [test_parallel_layout.py](test_parallel_layout.py) | 验证parallel layout相关行为与边界。 |
| [test_pd_attention_dp_native.py](test_pd_attention_dp_native.py) | 核对原生传输的 RPC 和数据监听，覆盖错进程、错端口和代次变化。 |
| [test_pd_attention_dp_runtime.py](test_pd_attention_dp_runtime.py) | 验证双组采集、空闲组归属以及进程或监听套接字发生变化时的拒绝。 |
| [test_pd_baseline_report.py](test_pd_baseline_report.py) | 验证pd baseline report相关行为与边界。 |
| [test_pd_batch_comparison.py](test_pd_batch_comparison.py) | 验证批宽归因需要完整引擎树和真实冻结条件，覆盖文件漂移、缺失回执与抽样不符。 |
| [test_pd_container.py](test_pd_container.py) | 验证pd 容器相关行为与边界。 |
| [test_pd_engine_inventory.py](test_pd_engine_inventory.py) | 验证节点独立采集器的清单编码，并覆盖文件替换、代次变化、别名与预算限制。 |
| [test_pd_gateway_host.py](test_pd_gateway_host.py) | 覆盖两端网关登记、审批、原请求验收、断线和恢复。 |
| [test_pd_hicache_source_replay.py](test_pd_hicache_source_replay.py) | 回放 Decode 主存前缀恢复，区分实际复制、设备完成与单纯就绪。 |
| [test_pd_host_lifecycle.py](test_pd_host_lifecycle.py) | 从 Owner 入口验证双端审阅、一次性批准、原任务恢复和证据查询。 |
| [test_pd_model_rank_residency.py](test_pd_model_rank_residency.py) | 验证多卡显存矩阵、设备归属、时钟区间和证据不足时的拒绝。 |
| [test_pd_model_transport_ports.py](test_pd_model_transport_ports.py) | 验证模型传输端口与对应进程、设备及容器的归属，覆盖重绑和观测不完整的情形。 |
| [test_pd_model_verification.py](test_pd_model_verification.py) | 验证两轮运行能共用一次权重核查，并覆盖额度、内容不符和权限撤回等情形。 |
| [test_pd_node_submission.py](test_pd_node_submission.py) | 验证节点提交的参数限制、附件完整性、原程序行为和启动前拒绝。 |
| [test_pd_official_dp_routing.py](test_pd_official_dp_routing.py) | 用公开 SGLang 源码回放双组路由、端点登记与接收确认。 |
| [test_pd_owned_run.py](test_pd_owned_run.py) | 验证pd 自有 run相关行为与边界。 |
| [test_pd_parallel_trace.py](test_pd_parallel_trace.py) | 验证pd parallel trace相关行为与边界。 |
| [test_pd_peer_data.py](test_pd_peer_data.py) | 验证两端数据帧的授权、顺序、流量限制、到期关闭及冻结配方。 |
| [test_pd_peer_report.py](test_pd_peer_report.py) | 验证两端计数的一致性、回执身份校验和未完成测量的保留。 |
| [test_pd_rdma_candidate.py](test_pd_rdma_candidate.py) | 验证 RDMA 候选的诊断事件、导出边界及原生制品核对。 |
| [test_pd_rehearsal.py](test_pd_rehearsal.py) | 验证pd rehearsal相关行为与边界。 |
| [test_pd_relay.py](test_pd_relay.py) | 验证pd 中继相关行为与边界。 |
| [test_pd_runtime_recipe.py](test_pd_runtime_recipe.py) | 验证pd 运行时 recipe相关行为与边界。 |
| [test_pd_site_adapter.py](test_pd_site_adapter.py) | 验证站点身份、冷启动等待、独立引擎证据和恢复前后对账。 |
| [test_pd_site_aux.py](test_pd_site_aux.py) | 验证pd site aux相关行为与边界。 |
| [test_pd_site_bundle.py](test_pd_site_bundle.py) | 验证候选归档、只读权限、失联后重试和并发发布，拒绝源码或文件身份被替换。 |
| [test_pd_site_candidates.py](test_pd_site_candidates.py) | 验证候选导出、原件校验、文件路径及并发导出的完整性。 |
| [test_pd_site_check.py](test_pd_site_check.py) | 检查节点诊断的只读权限、套接字身份与登记变更处理。 |
| [test_pd_site_content.py](test_pd_site_content.py) | 用可独立改写的模拟张量核验 Prefill 和 Decode 的范围、位置及逐片段内容。 |
| [test_pd_site_control.py](test_pd_site_control.py) | 验证并发、未知提交、进程退出、租约到期及原控制回执的恢复。 |
| [test_pd_site_decode.py](test_pd_site_decode.py) | 验证 Decode 事件的内核发送者、进程代次、设备映射、提交与中止状态。 |
| [test_pd_site_docker.py](test_pd_site_docker.py) | 验证冻结配方与设备、Docker 容器身份、实际沙箱限制和原运行的故障回收。 |
| [test_pd_site_dp_sources.py](test_pd_site_dp_sources.py) | 验证跨组路由、传输协议与主存缓存的独立读取授权、容器代次和有界导出。 |
| [test_pd_site_gateway.py](test_pd_site_gateway.py) | 核对网关进程拥有的实际 TCP 连接和写入帧。 |
| [test_pd_site_gateway_enrollment.py](test_pd_site_gateway_enrollment.py) | 核对双组原件、只读挂载和启动守卫，覆盖固定代理登记、变更以及过期回执。 |
| [test_pd_site_gateway_linux.py](test_pd_site_gateway_linux.py) | 在 Linux 上核对网关观察账户、进程代次和本机套接字。 |
| [test_pd_site_gateway_receipt.py](test_pd_site_gateway_receipt.py) | 检验双端流、原生目标范围与独立观察的正反例。 |
| [test_pd_site_gateway_ssh.py](test_pd_site_gateway_ssh.py) | 通过两个实际 SSH 会话验证网关转发、回执和中断回收。 |
| [test_pd_site_lane.py](test_pd_site_lane.py) | 验证双端 CPU 收发摘要、原 Prefill 会话和确认阶段，拦截外来报文和被替换的收据。 |
| [test_pd_site_model_elf.py](test_pd_site_model_elf.py) | 验证正式模型的 RDMA 传输库取证、代次匹配和缺证据时的结果。 |
| [test_pd_site_observer.py](test_pd_site_observer.py) | 验证独立观测的范围、时效、运行代次、一次性探针、逐 rank 捕获和恢复状态。 |
| [test_pd_site_observer_store.py](test_pd_site_observer_store.py) | 验证原始基线、并发探针、进程重启、退役及未知回执的持久保存。 |
| [test_pd_site_overlay.py](test_pd_site_overlay.py) | 验证pd site overlay相关行为与边界。 |
| [test_pd_site_packages.py](test_pd_site_packages.py) | 验证离线依赖审批、来源、磁盘与时间额度、缓存复用和内容变化的回执。 |
| [test_pd_site_prefill.py](test_pd_site_prefill.py) | 验证逐块 KV、额外状态与辅助发送各自的结果，以及丢包和未观测的路径。 |
| [test_pd_site_probe.py](test_pd_site_probe.py) | 用本机 HTTP 服务验证单次模型请求、超时、返回内容和探针作用域。 |
| [test_pd_site_rdma_holder.py](test_pd_site_rdma_holder.py) | 从导出的运行包检查管理员登记的 RDMA 容器，覆盖设备错配、并用、实例替换和缺项。 |
| [test_pd_site_server.py](test_pd_site_server.py) | 验证站点连接的 UID、帧与期限，覆盖重连、占用和套接字被替换。 |
| [test_pd_site_serving.py](test_pd_site_serving.py) | 用实际环回 HTTP 流与双端站点状态核对在线生成、取消、丢失回执与重复派发保护。 |
| [test_pd_slice_segments.py](test_pd_slice_segments.py) | 复放冻结连接器的多段写入，核对两端读回、错段拒绝和旧审批的兼容性。 |
| [test_pd_source_reference.py](test_pd_source_reference.py) | 验证角色清单导出、只读事务及并发更新时的快照一致性。 |
| [test_pd_staging_recovery.py](test_pd_staging_recovery.py) | 验证pd staging 恢复相关行为与边界。 |
| [test_pd_standby.py](test_pd_standby.py) | 核对 PD 冷备用的服务准入、一次启动、验收接流、撤回及失败恢复。 |
| [test_pd_state_batch_material.py](test_pd_state_batch_material.py) | 验证批量写入程序的导出内容、依赖摘要和运行回执。 |
| [test_pd_transfer_probe.py](test_pd_transfer_probe.py) | 验证pd transfer 探测相关行为与边界。 |
| [test_pd_transport_benchmark.py](test_pd_transport_benchmark.py) | 以固定缓冲验证批量写入回执对设备归属、内容、字节数和时序的要求。 |
| [test_pd_workload.py](test_pd_workload.py) | 验证pd workload相关行为与边界。 |
| [test_pd_workspace.py](test_pd_workspace.py) | 验证pd 工作区相关行为与边界。 |
| [test_pilot_infra.py](test_pilot_infra.py) | 验证Pilot 基础设施相关行为与边界。 |
| [test_plan_result_ui.py](test_plan_result_ui.py) | 验证方案 结果 界面相关行为与边界。 |
| [test_plan_revision.py](test_plan_revision.py) | 验证方案 修订相关行为与边界。 |
| [test_preview_controls.py](test_preview_controls.py) | 验证预览 控制相关行为与边界。 |
| [test_preview_transport.py](test_preview_transport.py) | 验证预览 传输相关行为与边界。 |
| [test_process_cleanup.py](test_process_cleanup.py) | 验证进程 清理相关行为与边界。 |
| [test_project_snapshot.py](test_project_snapshot.py) | 验证项目 快照相关行为与边界。 |
| [test_projects.py](test_projects.py) | 验证项目相关行为与边界。 |
| [test_publication_check.py](test_publication_check.py) | 验证publication 检查相关行为与边界。 |
| [test_ray_site.py](test_ray_site.py) | 验证Ray site相关行为与边界。 |
| [test_rdma_topology.py](test_rdma_topology.py) | 验证rdma topology相关行为与边界。 |
| [test_recovery.py](test_recovery.py) | 验证恢复相关行为与边界。 |
| [test_registration_retirement.py](test_registration_retirement.py) | 复核跨会话实验登记的全部消费任务、租约、并发变动和退役回执。 |
| [test_remote_fleet_lifecycle.py](test_remote_fleet_lifecycle.py) | 验证远端 远端节点 生命周期相关行为与边界。 |
| [test_request_intent_host.py](test_request_intent_host.py) | 验证请求 意图 主控相关行为与边界。 |
| [test_resource_authority.py](test_resource_authority.py) | 验证资源 授权相关行为与边界。 |
| [test_resource_official_approval.py](test_resource_official_approval.py) | 验证资源 官方 审批相关行为与边界。 |
| [test_resource_paths.py](test_resource_paths.py) | 验证资源 路径相关行为与边界。 |
| [test_resource_pid_headroom.py](test_resource_pid_headroom.py) | 复核 PID 余量、内核计数、父组变化和观测不完整时的处理。 |
| [test_resource_probe_stream.py](test_resource_probe_stream.py) | 验证资源 探测 流式输出相关行为与边界。 |
| [test_retrieval.py](test_retrieval.py) | 验证检索相关行为与边界。 |
| [test_reviewed_baseline.py](test_reviewed_baseline.py) | 验证已审批普通部署的所有者启动、幂等、权限、回收和独立验收。 |
| [test_runtime_python.py](test_runtime_python.py) | 验证运行时 Python相关行为与边界。 |
| [test_serving_comparison.py](test_serving_comparison.py) | 核对两种或三种服务的同负载对照、范围变化、失败与断线回读。 |
| [test_serving_control.py](test_serving_control.py) | 验证serving 控制相关行为与边界。 |
| [test_ssh_setup_recovery.py](test_ssh_setup_recovery.py) | 验证 SSH 跳板恢复、主机指纹、认证和总时限，确保已提交命令不会重放。 |
| [test_storage.py](test_storage.py) | 验证存储相关行为与边界。 |
| [test_tools.py](test_tools.py) | 验证工具相关行为与边界。 |
| [test_usage_guide.py](test_usage_guide.py) | 验证使用说明 指南相关行为与边界。 |
| [test_vllm_image_compat.py](test_vllm_image_compat.py) | 验证vLLM 镜像 兼容性相关行为与边界。 |
| [test_vllm_pcp_measurement.py](test_vllm_pcp_measurement.py) | 通过本机流式请求验证双卡采集、归档复算和错卡、错 token 反例。 |
| [test_vllm_pcp_worker.py](test_vllm_pcp_worker.py) | 回放固定 vLLM 的上下文分片和缓存写入，验证请求、采样与双卡原件。 |
| [test_wheel_abi.py](test_wheel_abi.py) | 验证wheel abi相关行为与边界。 |
| [test_wheel_cache.py](test_wheel_cache.py) | 验证wheel cache相关行为与边界。 |
| [test_workbench_profiling.py](test_workbench_profiling.py) | 验证工作台 profiling相关行为与边界。 |
| [test_workspace_folders.py](test_workspace_folders.py) | 验证工作区 文件夹相关行为与边界。 |
| [tool_system.test.mjs](tool_system.test.mjs) | 验证工具 系统的交互或插件行为。 |
| [tool_system_ui.test.mjs](tool_system_ui.test.mjs) | 验证工具 系统 界面的交互或插件行为。 |
| [usage_guide.test.mjs](usage_guide.test.mjs) | 验证使用说明 指南的交互或插件行为。 |
| [workbench_owner_start.test.mjs](workbench_owner_start.test.mjs) | 验证工作台 所有者 启动的交互或插件行为。 |
| [workspace_folders.test.mjs](workspace_folders.test.mjs) | 验证工作区 文件夹的交互或插件行为。 |
| [workspace_picker.test.mjs](workspace_picker.test.mjs) | 验证工作区 选择器的交互或插件行为。 |

目录内容调整后，运行 `python scripts/update_directory_readmes.py` 更新索引。
