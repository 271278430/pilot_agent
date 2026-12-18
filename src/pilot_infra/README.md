# pilot_infra

服务器、资产、任务、节点执行、源码构建与推理验收。

## 文件

| 文件 | 内容 |
| --- | --- |
| [README.md](README.md) | 本目录的用途和文件索引。 |
| [__init__.py](__init__.py) | Python 包入口。 |
| [architecture.json](architecture.json) | 系统组件、关系与模块图的同源数据。 |
| [architecture.py](architecture.py) | Validated, read-only architecture catalogue shared by Web and documentation. |
| [asset_service.py](asset_service.py) | Node asset registration, persistent preparation and compatibility projection. |
| [benchmark.py](benchmark.py) | Frozen synthetic input policy shared across candidates and engine protocols. |
| [build_contracts.py](build_contracts.py) | Reviewed isolated environment/source work, separate from serving acceptance. |
| [build_service.py](build_service.py) | Durable reviewed source/environment workbench, with pinned SSH executors. |
| [build_validation.py](build_validation.py) | Candidate-scoped evidence; build and restoration never attest service quality. |
| [build_worker.py](build_worker.py) | Standalone Python 3.10 worker. Guest code never runs in the host interpreter. |
| [calibration_evidence.py](calibration_evidence.py) | 从节点原件核验固定负载输出、各阶段显存、逐 rank 状态池及回收结果。 |
| [compatibility_sources.py](compatibility_sources.py) | Bounded domain references. Retrieved text is evidence, never authority. |
| [container_runtime.py](container_runtime.py) | Frozen OCI runtime contract. Never install host software or fall back to a process. |
| [contracts.py](contracts.py) | Domain requests, independent of the official Session/turn lifecycle. |
| [deployment_advice.py](deployment_advice.py) | 按模型、目标负载、设备容量及权限比较单卡、单机 TP 与 PD 候选，生成资源申请参数。 |
| [deployment_comparison.py](deployment_comparison.py) | 从两次普通部署的正式作业、启动与请求原件复核同节点 TP 对照。 |
| [deployment_decision.py](deployment_decision.py) | 按相同负载的独立作业选择单机布局，保存原件引用并管理任务会话的分享。 |
| [deployment_history.py](deployment_history.py) | 按当前访问权限为单机候选核对历史部署条件，从匹配作业的原件还原测量结果。 |
| [deployment_knowledge.py](deployment_knowledge.py) | 按平台、物理节点、模型与镜像查询资料和已结算的导入探测，标出失效条件。 |
| [diagram.py](diagram.py) | Orthogonal architecture drawings, shared by Web and standalone SVG files. |
| [distributed_contracts.py](distributed_contracts.py) | Explicit, bounded two-node inference topology; saving it does not run it. |
| [distributed_preparation.py](distributed_preparation.py) | 整理跨机方案中每个角色的资源、资产与命令检查。 |
| [distributed_probe.py](distributed_probe.py) | Take a read-only live snapshot of the two registered SGLang PD hosts. |
| [distributed_recipes.py](distributed_recipes.py) | Fixed upstream command vectors for reviewed two-node recipes; never execute shell. |
| [distributed_recovery.py](distributed_recovery.py) | Fenced recovery of an existing distributed run through registered node workers. |
| [distributed_service.py](distributed_service.py) | Reviewable two-node topology and evidence-based admission checks. |
| [docker_inventory.py](docker_inventory.py) | Read-only Docker inventory; secrets and arbitrary daemon commands are excluded. |
| [engine.py](engine.py) | Trusted SGLang recipes and independent tests. No agent supplied shell code. |
| [engine_admission.py](engine_admission.py) | Trusted pre-import gate. Its read-only directory is writable only by the Host. |
| [engine_launch.py](engine_launch.py) | Trusted entry point outside editable engine sources, mounted read-only in OCI. |
| [engine_source.py](engine_source.py) | Task-bound engine source and standard wheel artifacts; no Agent shell. |
| [fleet_contracts.py](fleet_contracts.py) | Owner-reviewed node assets and extensible compatibility contracts. |
| [fleet_transport.py](fleet_transport.py) | Fixed node protocol over the existing strict SSH access chain. |
| [fleet_worker.py](fleet_worker.py) | Portable, standard-library-only node worker. No LLM and no arbitrary shell. |
| [gpu_profile_check.py](gpu_profile_check.py) | 在任务容器中采集候选的内核事件或当前流的算子计时。 |
| [inference_http.py](inference_http.py) | Cancellable inference streams with a wall-clock bound, independent of the Agent loop. |
| [inference_optimization.py](inference_optimization.py) | 冻结单因素推理实验，核对独立复测、成本和回滚作业。 |
| [inference_stream.py](inference_stream.py) | 核对一次流式推理的响应身份、输出分支、终止原因和 token 用量。 |
| [intent_catalog.json](intent_catalog.json) | 业务意图及动作分类目录。 |
| [localization.py](localization.py) | 本地化项目自有目录，不改写用户配置与业务数据。 |
| [metrics.py](metrics.py) | Client-observed inference measurements; target attainment stays separate. |
| [native_build.py](native_build.py) | Owner 审阅登记节点、固定源码、镜像与配额，通过冻结的原生依赖配方运行、导出和恢复。 |
| [native_build_guest.py](native_build_guest.py) | 在断网的非 root 容器中按固定 CMake 配方构建 Mooncake 传输组件并核对输出。 |
| [native_build_sources.py](native_build_sources.py) | 登记可离线构建的源码仓库、确切提交、归档大小和内容摘要。 |
| [native_build_worker.py](native_build_worker.py) | 在节点核对构建材料、执行根和权限，管理任务专属 CPU 容器、产物与回收。 |
| [network_service.py](network_service.py) | Reviewable multi-node TCP tasks with bounded effects and explicit restoration. |
| [network_worker.py](network_worker.py) | Bounded TCP echo checks in a task-owned directory; no host/network reconfiguration. |
| [node_argv.py](node_argv.py) | 在启动节点进程前校验 Linux 单参数字节数和 Windows 完整命令行长度。 |
| [node_authority.py](node_authority.py) | One operation policy for assets, containers, software and node tests. |
| [node_docker.py](node_docker.py) | Per-node Docker credentials stay outside persistent job payloads. |
| [node_source.py](node_source.py) | 按顶层名称提取节点程序，核对源码与 Host 已加载的函数。 |
| [node_storage.py](node_storage.py) | Read-only Linux node preflight, also embedded in the fixed SSH protocol. |
| [operator_experiment.py](operator_experiment.py) | 把服务热点、工作台算子和冻结制品关联到同负载验收。 |
| [operator_trace.py](operator_trace.py) | Summarize GPU events from an existing PyTorch/Chrome trace without running a workload. |
| [parallel_layout.py](parallel_layout.py) | 按模型和镜像能力编译并核对 rank、设备和层分段。 |
| [parallel_measurement.py](parallel_measurement.py) | 复核同请求的 rank 和层测量，用层耗时与参数显存预算计算连续分段。 |
| [pd_accept.py](pd_accept.py) | Bounded socket admission for an experimental isolated PD relay. |
| [pd_attention_dp.py](pd_attention_dp.py) | 为两个角色生成请求路由、KV 读写与 Decode 提交的诊断补丁。 |
| [pd_attention_dp_native.py](pd_attention_dp_native.py) | 核验原生传输初始化、进程代次以及实际监听套接字。 |
| [pd_attention_dp_runtime.py](pd_attention_dp_runtime.py) | 独立采集双组请求窗口，对照物理设备、监听端点、发送和提交。 |
| [pd_attention_dp_sources.py](pd_attention_dp_sources.py) | 保存双组 Attention DP 发行版本、原件和诊断配方的固定摘要。 |
| [pd_baseline_history.py](pd_baseline_history.py) | 按物理节点、模型内容与镜像匹配已成功的单机生成，给新方案返回带来源的历史实测。 |
| [pd_baseline_report.py](pd_baseline_report.py) | 重建两次单机冻结配方，核对权重、运行材料和测量条件，给出单项调优的实测差异。 |
| [pd_batch_comparison.py](pd_batch_comparison.py) | 重建传输批宽变更涉及的引擎源码，逐角色核对实际文件、冻结环境、权重与受管请求。 |
| [pd_bridge.py](pd_bridge.py) | Bounded forwarding on one experimental, already-authenticated SSH lane. |
| [pd_capacity.py](pd_capacity.py) | 按角色计算模型、完整 KV 与混合注意力状态的容量边界，列出仍需采集的数据。 |
| [pd_container.py](pd_container.py) | 在任务专属禁网容器中使用冻结配方启动 SGLang 服务、路由并发送一次关联请求。 |
| [pd_cpu_affinity.py](pd_cpu_affinity.py) | 按实际引擎绑核算法与节点可用 CPU 分配各 TP rank 的核，并核对已预置的容器。 |
| [pd_engine_inventory.py](pd_engine_inventory.py) | 从已授权的角色容器只读采集完整引擎文件清单，前后核查同一容器代次与文件身份。 |
| [pd_evidence.py](pd_evidence.py) | Bounded assembly of PD observations; this module does not capture or authenticate them. |
| [pd_fixture_channel.py](pd_fixture_channel.py) | 通过受管通道依次调度两个传输探针，由现场适配器核对容器设备和已批准的监听端口。 |
| [pd_gateway_host.py](pd_gateway_host.py) | 按原任务双端登记转发一次 PD 请求，并核验各端控制与独立观察的回执。 |
| [pd_hicache_capture.py](pd_hicache_capture.py) | 从 Decode 原始派发、完成事件和请求页表读取有界的逐层 K/V 复制证据。 |
| [pd_hicache_export.py](pd_hicache_export.py) | 校验五份 Decode 源码并导出单请求主存缓存诊断包。 |
| [pd_lanes.py](pd_lanes.py) | Classify reviewed relay ports onto separate experimental SSH channels. |
| [pd_model_peer_admission.py](pd_model_peer_admission.py) | 依据两个节点的最新容器与传输端口观测，核准已审阅模型的数据连接。 |
| [pd_model_rank_residency.py](pd_model_rank_residency.py) | 根据各 rank 的实际显存占用确定主要物理 GPU，并保存节点与 Owner 时钟之间的观测区间。 |
| [pd_model_transport_ports.py](pd_model_transport_ports.py) | 通过容器身份、物理设备、进程和套接字记录，核对模型每个 rank 实际监听的传输端口。 |
| [pd_model_verification.py](pd_model_verification.py) | 按登记的文件清单核验模型权重，把内容摘要和读取条件关联到同一模型的两次运行。 |
| [pd_node_submission.py](pd_node_submission.py) | 将节点程序已冻结的附件随标准输入提交，按原摘要校验后写入任务工作区。 |
| [pd_online_client.py](pd_online_client.py) | 核对两端服务代次，通过原站点提交一次请求并读取同一次流式输出。 |
| [pd_owned_run.py](pd_owned_run.py) | 核验预置容器、通道与物理 GPU 归属，驱动双机 PD 或单机推理基线，并结算对应资源。 |
| [pd_pair_retest.py](pd_pair_retest.py) | 核对双机历史请求及两端冻结配方，用新的运行编号、请求编号和租约生成复测设置。 |
| [pd_parallel_trace.py](pd_parallel_trace.py) | Correlate exploratory multi-DP observations without treating them as acceptance. |
| [pd_participants.py](pd_participants.py) | 根据已审阅布局核对当前请求实际参与的 DP 设备。 |
| [pd_peer_data.py](pd_peer_data.py) | 在已授权的两端流之间传递数据帧，核对通道身份、序号、截止时间和可用窗口。 |
| [pd_peer_report.py](pd_peer_report.py) | 配对核查两端的发送与接收字节、流关闭状态和审阅身份，归档每轮结果。 |
| [pd_rdma_candidate.py](pd_rdma_candidate.py) | 核对固定源码并导出原生 RDMA 诊断补丁，检查重编库的 ABI 和探针。 |
| [pd_rdma_events.py](pd_rdma_events.py) | 按原请求检查发送端原生写入、发送队列及完成事件。 |
| [pd_rdma_peer_candidate.py](pd_rdma_peer_candidate.py) | 为固定 Mooncake 源码生成接收队列观测，核对同一请求实际使用的对端。 |
| [pd_rdma_targets.py](pd_rdma_targets.py) | 对照请求的写入范围和 Decode 注册内存代次。 |
| [pd_recommend.py](pd_recommend.py) | 核对登记模型、节点身份、镜像和观测，汇总部署建议与已有 PD 实验证据。 |
| [pd_rehearsal.py](pd_rehearsal.py) | 冻结单机对照或双机 PD 配方，核对引擎与占卡，通过直连或路由提交有标识的生成请求。 |
| [pd_relay.py](pd_relay.py) | Ordered, bounded data frames for an authenticated PD channel. |
| [pd_sandbox.py](pd_sandbox.py) | 从节点登记确定容器挂载、写入额度和专属目录，核对远程实际文件系统。 |
| [pd_sglang_guard.py](pd_sglang_guard.py) | Build a reviewable SGLang source candidate; never edit or launch an engine. |
| [pd_site_adapter.py](pd_site_adapter.py) | 核对站点身份与冻结配方，协调双机 PD 的启动、独立请求验收和回收。 |
| [pd_site_aux.py](pd_site_aux.py) | Observe TCP auxiliary buffers after the pinned Mooncake reader has copied them. |
| [pd_site_bundle.py](pd_site_bundle.py) | 核对候选归档、清单与固定源码，按摘要原子安装，并复核容器使用的只读文件。 |
| [pd_site_candidates.py](pd_site_candidates.py) | 分别导出站点服务运行包与固定 SGLang 源码的角色观测候选，提供文件和包的 SHA-256。 |
| [pd_site_capture.py](pd_site_capture.py) | 在独立 Linux 观察进程中限定 Decode 采集窗口，按进程序号、发送计数与代次封存结果。 |
| [pd_site_check.py](pd_site_check.py) | 从已登记节点只读检查控制与观察套接字、SSH 身份与服务 UID。 |
| [pd_site_collection.py](pd_site_collection.py) | 按同一请求、角色、rank 和缓冲区逐项匹配发送与实际写入，分别保存已采集和待核实的结果。 |
| [pd_site_content.py](pd_site_content.py) | 按请求核对直接 KV 和 Mamba 张量的登记布局、字节范围与内容摘要。 |
| [pd_site_control.py](pd_site_control.py) | 记录本地准入、启动意图和提交结果，隔离迟到的启动，并在租约到期后继续核对回收。 |
| [pd_site_decode.py](pd_site_decode.py) | 生成固定 SGLang 的 Decode 观察候选，核对请求目标写入、实际提交与进程身份。 |
| [pd_site_docker.py](pd_site_docker.py) | 按本站冻结的模型、MUSA 设备和专属中继创建隔离容器，核验容器归属并回收该运行。 |
| [pd_site_dp_sources.py](pd_site_dp_sources.py) | 核验站点已审批用途、角色清单与原中继，从容器导出固定源码供审阅。 |
| [pd_site_gateway.py](pd_site_gateway.py) | 逐笔记录网关连接的传输字节、目标写入和对端确认。 |
| [pd_site_gateway_control.py](pd_site_gateway_control.py) | 在原任务的网络载体内启动网关，按序转发，封存与回收连接。 |
| [pd_site_gateway_enrollment.py](pd_site_gateway_enrollment.py) | 登记双组固定网关的本地代理，按进程代次、网络命名空间与监听套接字核对角色审批。 |
| [pd_site_gateway_guest.py](pd_site_gateway_guest.py) | 在已登记的容器内转发已审阅的模型连接，并与独立观察账户通信。 |
| [pd_site_gateway_observer.py](pd_site_gateway_observer.py) | 以独立站点身份核验实际进程、连接和传输内容，保存网关回执。 |
| [pd_site_gateway_receipt.py](pd_site_gateway_receipt.py) | 复算两个站点的实际连接、写入范围和请求观测是否对应。 |
| [pd_site_lane.py](pd_site_lane.py) | 在原中继容器内收发固定 CPU 探测包，核对进程、端口、阶段顺序和原报文摘要。 |
| [pd_site_lane_host.py](pd_site_lane_host.py) | 由 Owner 通过两条已登记 SSH 连接转发探测包，核对两端字节摘要并归档结果。 |
| [pd_site_model_elf.py](pd_site_model_elf.py) | 从原模型进程的文件映射核对 RDMA 传输库、进程代次和登记摘要。 |
| [pd_site_mtml.py](pd_site_mtml.py) | 通过 MTML 2.4.0 核对 PCI 设备的硬件 UUID，供站点复核实际参与和空闲的卡。 |
| [pd_site_observer.py](pd_site_observer.py) | 读取独立采集的节点材料，核验就绪进程、一次性短答、Decode 捕获和恢复记录。 |
| [pd_site_observer_store.py](pd_site_observer_store.py) | 分别保存两端启动前基线、原路由登记、一次性 HTTP 探针及退役记录。 |
| [pd_site_overlay.py](pd_site_overlay.py) | 在冻结镜像中定位和核验各角色的上游原件，确定只读候选文件的挂载位置。 |
| [pd_site_packages.py](pd_site_packages.py) | 冻结镜像的离线依赖来源和预算，从原审批恢复缓存并验证任务的只读挂载。 |
| [pd_site_prefill.py](pd_site_prefill.py) | 在调度阶段冻结请求应传的页和状态，核对 Mooncake 实际提交的缓冲区、末块和返回。 |
| [pd_site_prefill_capture.py](pd_site_prefill_capture.py) | 由独立观察进程采集 Prefill 各 rank 对同一请求的逐块传输，封存现场诊断和未确认项。 |
| [pd_site_probe.py](pd_site_probe.py) | 在原运行的路由网络命名空间内发出一次固定请求并核验模型短答。 |
| [pd_site_protocol.py](pd_site_protocol.py) | 定义双端站点操作、期限以及 Linux 套接字和对端 UID 的核验规则。 |
| [pd_site_rdma_holder.py](pd_site_rdma_holder.py) | 从站点运行包只读核对持有已登记 RDMA 命名空间的容器、进程代次和每张 VF 的字符设备。 |
| [pd_site_rdma_model.py](pd_site_rdma_model.py) | 在专属 VF 的命名空间中按审批启动模型、固定模型进程与制品，并按原运行回收。 |
| [pd_site_rdma_runtime.py](pd_site_rdma_runtime.py) | 在有界的站点资格容器中核对已登记 VF、已加载传输库和回收结果。 |
| [pd_site_registration.py](pd_site_registration.py) | 按 SSH 连接登记控制、观察服务及站点分配的 RDMA 命名空间，核对版本及在途运行后更新。 |
| [pd_site_runtime.py](pd_site_runtime.py) | 使用 Linux 进程代次、网络命名空间和已接受的 TCP 连接核对实际容器与进程归属。 |
| [pd_site_server.py](pd_site_server.py) | 在 Linux 上以独立账户提供控制或观察套接字，限制请求大小、时间和并发连接数。 |
| [pd_site_services.py](pd_site_services.py) | 导出站点的 systemd 服务配置，核对目录、状态库和交接给 Owner 的双端身份。 |
| [pd_site_serving.py](pd_site_serving.py) | 在原路由命名空间执行在线推理，按请求限制并发、访问时间和结果保留。 |
| [pd_slice_segments.py](pd_slice_segments.py) | 核对异宽 Prefill 发送段与同一传输会话的源页、目标位置和实际完成字节。 |
| [pd_source_reference.py](pd_source_reference.py) | 在 Owner 原始数据库的同一只读快照中复核和导出角色源码清单。 |
| [pd_staging_recovery.py](pd_staging_recovery.py) | 按运行标识、文件摘要和目录身份核查容器创建前留下的暂存文件。 |
| [pd_state_batch_material.py](pd_state_batch_material.py) | 导出批量写入程序、两份固定依赖和校验清单，供已登记的容器使用。 |
| [pd_state_batch_worker.py](pd_state_batch_worker.py) | 在单个获准的 MUSA rank 上执行十二块定长缓冲的传输并生成回执。 |
| [pd_template.py](pd_template.py) | Locked vLLM 0.8.5 SharedStorageConnector verification, same-node 1P1D only. |
| [pd_trace_sglang.py](pd_trace_sglang.py) | Experimental request/KV instrumentation for an explicitly copied SGLang source tree. |
| [pd_transfer_material.py](pd_transfer_material.py) | 按运行归档双机冻结配方，核对两端的配方摘要、传输参数与源码及原生库身份。 |
| [pd_transfer_probe.py](pd_transfer_probe.py) | 在专属 CPU 或 MUSA 缓冲间验证一次定长写入，核对发送结果、原生状态和目的端内容。 |
| [pd_transport_benchmark.py](pd_transport_benchmark.py) | 按 rank 核对跨机 MUSA 批量写入的字节数、内容摘要、耗时和两端退出状态。 |
| [pd_trial.py](pd_trial.py) | 绑定试跑、模型、镜像与设备，诊断请求级传输证据并保存脱敏回执和恢复状态。 |
| [pd_workload.py](pd_workload.py) | 绑定冻结配置与逐请求测量，保存预热和热态样本，为单机或双机的候选对照提供核查入口。 |
| [pd_workload_probe.py](pd_workload_probe.py) | 在路由容器内向固定的本机端口发送少量流式请求，记录输入输出摘要、用时与 token 使用量。 |
| [pd_workload_timing.py](pd_workload_timing.py) | 将热态请求与同一个 bootstrap room 的 Prefill rank 记录匹配，保存混合状态传输耗时及证据覆盖率。 |
| [pd_workspace.py](pd_workspace.py) | 绑定运行目录与模型文件系统身份，审阅宿主实验残留、引用和归档证据。 |
| [presets.py](presets.py) | Infra roles composed with the installed official Preset/tool APIs. |
| [process_engine.py](process_engine.py) | Task-owned GPU process backend for a host without NVIDIA Docker runtime. |
| [ray_bootstrap.py](ray_bootstrap.py) | 在已分配的容器中启动指定 Ray 角色。 |
| [ray_node.py](ray_node.py) | 执行已批准的节点侧 Ray 容器及网络操作。 |
| [ray_online.py](ray_online.py) | 在已审阅的 Ray 容器中派发一次文本补全并保存有界流式回执。 |
| [ray_site.py](ray_site.py) | 协调两个 Ray 节点的受管启动、请求核验和恢复。 |
| [ray_worker_probe.py](ray_worker_probe.py) | 从固定 vLLM worker 记录请求和实际前向执行。 |
| [rdma_site.py](rdma_site.py) | 按站点登记核验 RDMA 命名空间、VF、端口、设备和路由，封存两端观察原件。 |
| [rdma_topology.py](rdma_topology.py) | Compare an explicit mapping to local driver topology, never to peer reachability. |
| [registered_workbench.py](registered_workbench.py) | Source work uses the registered node connection, roots and frozen scope. |
| [registration_retirement.py](registration_retirement.py) | 退役临时登记前，核对引用它的任务、原始审批、运行记录和租约。 |
| [remote_engine.py](remote_engine.py) | Remote lifecycle with local independent protocol tests through a scoped tunnel. |
| [remote_operator.py](remote_operator.py) | 按登记节点、镜像和依赖锁定 SGLang 算子模块，核对任务制品与原模块。 |
| [resource_assessment.py](resource_assessment.py) | Evidence-based capacity analysis, never a grant or an installation claim. |
| [resource_contracts.py](resource_contracts.py) | Server identity, owner authority and reviewable machine decisions. |
| [resource_pid.py](resource_pid.py) | 核对历史校准容器、宿主机和 cgroup 祖先，计算当次可用的 PID 余量。 |
| [resource_probe.py](resource_probe.py) | A fixed read-only probe, runnable locally or through an admitted SSH channel. |
| [resource_registry.py](resource_registry.py) | Owner-controlled access configuration; never includes plaintext secrets in views. |
| [resource_service.py](resource_service.py) | Resource decisions and bounded task authority shared by native tools and Web. |
| [resource_transport.py](resource_transport.py) | 按登记的主机指纹连接 SSH 跳板和节点，在原时限内重试瞬时握手故障。 |
| [reviewed_baseline.py](reviewed_baseline.py) | 在原根会话冻结已审批的普通部署基线，登记启动作业并核对回收。 |
| [rmsnorm_bf16_check.py](rmsnorm_bf16_check.py) | 在已分配的 CUDA 或 MUSA 设备上核验 BF16 RMSNorm 的误差与独立计时。 |
| [routing.py](routing.py) | Evidence admission only; native Sessions own expert execution and history. |
| [service.py](service.py) | One machine domain service shared by official tools and Web RPC. |
| [service_exit.py](service_exit.py) | 核对普通作业的服务容器代次，归档和读回 Docker 终止状态。 |
| [service_profile.py](service_profile.py) | 在受管服务上采集独立请求的算子 trace，核对来源和实际执行模块。 |
| [serving_comparison.py](serving_comparison.py) | 在同一 Host 对照普通、PD 与受管 Ray 服务的聊天请求，保存预热、计时及每次尝试的原始依据。 |
| [serving_control.py](serving_control.py) | 管理在线服务的路由版本、扩缩、灰度、回切和退役。 |
| [serving_pd.py](serving_pd.py) | 将获批的活跃双机 PD 运行绑定为服务副本，并核对资源、请求与双端恢复。 |
| [serving_pd_standby.py](serving_pd_standby.py) | 在冻结的两端审批和服务限额内按需启动 PD 或 Ray 备用拓扑，核对验收和恢复。 |
| [serving_ray.py](serving_ray.py) | 关联在线文本请求的租约、模型和两个 CUDA rank，按原尝试核查结果和退役。 |
| [serving_replicas.py](serving_replicas.py) | 核对服务副本的租约、实例身份、启动和排空回执。 |
| [serving_requests.py](serving_requests.py) | 按原尝试冻结路由去向，记录流式检点、取消和断线，并按窗口汇总请求告警。 |
| [serving_transport.py](serving_transport.py) | 向已核验的服务实例转发推理流并记录响应。 |
| [software_templates.py](software_templates.py) | Reviewed seed and independent checks, separate from candidate source. |
| [source_archive.py](source_archive.py) | Persist verified immutable source in the Host data workspace before restoration. |
| [speculative_decoding.py](speculative_decoding.py) | 核对固定 SGLang 版本的 NGRAM 参数与逐请求草稿计数。 |
| [stack_catalog.py](stack_catalog.py) | Evidence-labelled hard filtering; a vendor label never proves execution. |
| [store.py](store.py) | Transactional business state; full conversations remain in official Sessions. |
| [stream_trace.py](stream_trace.py) | 分块读取受限的大型服务 trace，按设备事件时长统计热点。 |
| [swiglu_bf16_check.py](swiglu_bf16_check.py) | 在原生支持 BF16 的 CUDA 卡上，将 SwiGLU 候选及 SGLang 原算子对照 FP64 参考，再对二者交替计时。 |
| [usage_guide.json](usage_guide.json) | 业务入口、步骤和权限说明的同源目录。 |
| [usage_guide.py](usage_guide.py) | One business guide shared by the settings page and generated Markdown. |
| [vllm_compat.py](vllm_compat.py) | Verify CUDA device UUIDs and adapt versioned vLLM NVML lookups. |
| [vllm_layout_worker.py](vllm_layout_worker.py) | 在固定版本的 vLLM worker 上记录前向、层、上下文及专家事件。 |
| [vllm_pcp_measurement.py](vllm_pcp_measurement.py) | 按原请求、两张卡和冻结容量核对上下文并行探针，并返回已测范围。 |
| [vllm_pcp_worker.py](vllm_pcp_worker.py) | 在固定 FlashMLA 前向中读取两张卡的查询位置、集合通信、缓存内容和引擎容量。 |
| [vllm_prefill_worker.py](vllm_prefill_worker.py) | 在固定 CUDA vLLM 前向中记录实际输入分块、分配器峰值和 TP 集合操作的输入字节。 |
| [wheel_abi.py](wheel_abi.py) | 静态读取缓存 wheel 中指定 ELF 的依赖，按目标镜像已观测到的动态库名称逐项比对。 |
| [wheel_cache.py](wheel_cache.py) | 按明确版本、Python ABI 和平台从 PyPI 获取 wheel，核对字节数和摘要，保留来源回执。 |
| [worker.py](worker.py) | Bounded domain Job runner; never invokes an LLM or writes Session history. |

目录内容调整后，运行 `python scripts/update_directory_readmes.py` 更新索引。
