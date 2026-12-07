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
| [compatibility_sources.py](compatibility_sources.py) | Bounded domain references. Retrieved text is evidence, never authority. |
| [container_runtime.py](container_runtime.py) | Frozen OCI runtime contract. Never install host software or fall back to a process. |
| [contracts.py](contracts.py) | Domain requests, independent of the official Session/turn lifecycle. |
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
| [node_storage.py](node_storage.py) | Read-only Linux node preflight, also embedded in the fixed SSH protocol. |
| [operator_trace.py](operator_trace.py) | Summarize GPU events from an existing PyTorch/Chrome trace without running a workload. |
| [pd_accept.py](pd_accept.py) | Bounded socket admission for an experimental isolated PD relay. |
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
| [pd_lanes.py](pd_lanes.py) | Classify reviewed relay ports onto separate experimental SSH channels. |
| [pd_model_peer_admission.py](pd_model_peer_admission.py) | 依据两个节点的最新容器与传输端口观测，核准已审阅模型的数据连接。 |
| [pd_model_rank_residency.py](pd_model_rank_residency.py) | 根据各 rank 的实际显存占用确定主要物理 GPU，并保存节点与 Owner 时钟之间的观测区间。 |
| [pd_model_transport_ports.py](pd_model_transport_ports.py) | 通过容器身份、物理设备、进程和套接字记录，核对模型每个 rank 实际监听的传输端口。 |
| [pd_model_verification.py](pd_model_verification.py) | 按登记的文件清单核验模型权重，把内容摘要和读取条件关联到同一模型的两次运行。 |
| [pd_node_submission.py](pd_node_submission.py) | 将节点程序已冻结的附件随标准输入提交，按原摘要校验后写入任务工作区。 |
| [pd_owned_run.py](pd_owned_run.py) | 核验预置容器、通道与物理 GPU 归属，驱动双机 PD 或单机推理基线，并结算对应资源。 |
| [pd_pair_retest.py](pd_pair_retest.py) | 核对双机历史请求及两端冻结配方，用新的运行编号、请求编号和租约生成复测设置。 |
| [pd_parallel_trace.py](pd_parallel_trace.py) | Correlate exploratory multi-DP observations without treating them as acceptance. |
| [pd_participants.py](pd_participants.py) | 根据已审阅布局核对当前请求实际参与的 DP 设备。 |
| [pd_peer_data.py](pd_peer_data.py) | 在已授权的两端流之间传递数据帧，核对通道身份、序号、截止时间和可用窗口。 |
| [pd_peer_report.py](pd_peer_report.py) | 配对核查两端的发送与接收字节、流关闭状态和审阅身份，归档每轮结果。 |
| [pd_recommend.py](pd_recommend.py) | 按已登记模型清单、节点环境和资源需求比较双机草稿与可用组合。 |
| [pd_rehearsal.py](pd_rehearsal.py) | 冻结单机对照或双机 PD 配方，核对引擎与占卡，通过直连或路由提交有标识的生成请求。 |
| [pd_relay.py](pd_relay.py) | Ordered, bounded data frames for an authenticated PD channel. |
| [pd_sandbox.py](pd_sandbox.py) | 从节点登记确定容器挂载、写入额度和专属目录，核对远程实际文件系统。 |
| [pd_sglang_guard.py](pd_sglang_guard.py) | Build a reviewable SGLang source candidate; never edit or launch an engine. |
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
| [rdma_topology.py](rdma_topology.py) | Compare an explicit mapping to local driver topology, never to peer reachability. |
| [registered_workbench.py](registered_workbench.py) | Source work uses the registered node connection, roots and frozen scope. |
| [remote_engine.py](remote_engine.py) | Remote lifecycle with local independent protocol tests through a scoped tunnel. |
| [resource_assessment.py](resource_assessment.py) | Evidence-based capacity analysis, never a grant or an installation claim. |
| [resource_contracts.py](resource_contracts.py) | Server identity, owner authority and reviewable machine decisions. |
| [resource_probe.py](resource_probe.py) | A fixed read-only probe, runnable locally or through an admitted SSH channel. |
| [resource_registry.py](resource_registry.py) | Owner-controlled access configuration; never includes plaintext secrets in views. |
| [resource_service.py](resource_service.py) | Resource decisions and bounded task authority shared by native tools and Web. |
| [resource_transport.py](resource_transport.py) | 按登记的主机指纹连接 SSH 跳板和节点，在原时限内重试瞬时握手故障。 |
| [routing.py](routing.py) | Evidence admission only; native Sessions own expert execution and history. |
| [service.py](service.py) | One machine domain service shared by official tools and Web RPC. |
| [software_templates.py](software_templates.py) | Reviewed seed and independent checks, separate from candidate source. |
| [source_archive.py](source_archive.py) | Persist verified immutable source in the Host data workspace before restoration. |
| [stack_catalog.py](stack_catalog.py) | Evidence-labelled hard filtering; a vendor label never proves execution. |
| [store.py](store.py) | Transactional business state; full conversations remain in official Sessions. |
| [usage_guide.json](usage_guide.json) | 业务入口、步骤和权限说明的同源目录。 |
| [usage_guide.py](usage_guide.py) | One business guide shared by the settings page and generated Markdown. |
| [vllm_compat.py](vllm_compat.py) | Owner image-build compatibility for vLLM 0.8.5's numeric-only NVML helper. |
| [wheel_abi.py](wheel_abi.py) | 静态读取缓存 wheel 中指定 ELF 的依赖，按目标镜像已观测到的动态库名称逐项比对。 |
| [wheel_cache.py](wheel_cache.py) | 按明确版本、Python ABI 和平台从 PyPI 获取 wheel，核对字节数和摘要，保留来源回执。 |
| [worker.py](worker.py) | Bounded domain Job runner; never invokes an LLM or writes Session history. |

目录内容调整后，运行 `python scripts/update_directory_readmes.py` 更新索引。
