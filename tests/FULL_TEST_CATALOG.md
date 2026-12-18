# Pilot 全量测试脚本目录

此目录由 `python scripts/full_project_check.py --update-catalog` 从现有测试脚本生成。
执行 `python scripts/full_project_check.py` 自动发现并运行全部 Python 和 Node 测试，
同时检查 Ruff、插件语法、使用说明与架构；用 `--check-catalog` 检查目录是否过期。
业务功能与相关脚本的映射见 [业务测试对应表](BUSINESS_TEST_MATRIX.md)。

直接运行的脚本按现有文件自动发现，辅助脚本供它们调用，不单独当成测试运行。
下方 Python 数字是静态定义数量，参数化后的实际用例数以 pytest 结果为准。
自动化测试中的模拟和条件跳过不等于真实模型、GPU 或远端业务验收。

Python 测试脚本：166；Node 测试脚本：24；辅助脚本：11。

## Python 功能与业务回归

- [test_acceptance.py](test_acceptance.py)：4 个测试定义
- [test_app_completion.py](test_app_completion.py)：6 个测试定义
- [test_app_memory.py](test_app_memory.py)：3 个测试定义
- [test_architecture.py](test_architecture.py)：6 个测试定义；Architecture reads must preserve state, guard Owner access and stay current.
- [test_asset_official_approval.py](test_asset_official_approval.py)：1 个测试定义；Installed native Harness approvals, scripted model, no node/GPU workload.
- [test_atomic_json.py](test_atomic_json.py)：4 个测试定义
- [test_budget_reservations.py](test_budget_reservations.py)：2 个测试定义
- [test_build_validation.py](test_build_validation.py)：9 个测试定义；False success, candidate changes and cleanup have separate outcome semantics.
- [test_build_workbench.py](test_build_workbench.py)：29 个测试定义；Safety and recovery behavior; real S5000 builds have separate evidence.
- [test_business_intent.py](test_business_intent.py)：1 个测试定义；Read-only capability hints shared with the semantic route; no secret paths.
- [test_capacity_calibration.py](test_capacity_calibration.py)：24 个测试定义；Exercise approved fixed calibration Jobs from planning through cleanup and scoped reuse.
- [test_cli.py](test_cli.py)：2 个测试定义
- [test_compaction_policy.py](test_compaction_policy.py)：1 个测试定义；Small models retain headroom; long-history summaries cannot use a fixed 1K cap.
- [test_composition_settings_scope.py](test_composition_settings_scope.py)：2 个测试定义；Native scripted fixtures must not consume the user's live model catalogue.
- [test_container_acceptance_default.py](test_container_acceptance_default.py)：8 个测试定义
- [test_container_build_recovery.py](test_container_build_recovery.py)：1 个测试定义
- [test_container_runtime.py](test_container_runtime.py)：9 个测试定义；Container safety failures; these fixtures do not claim GPU runtime validation.
- [test_dedicated_image_store.py](test_dedicated_image_store.py)：4 个测试定义
- [test_delivery_analysis.py](test_delivery_analysis.py)：2 个测试定义；Ensure the evidence report cannot hide failures or overstate certainty.
- [test_delivery_engine_assets.py](test_delivery_engine_assets.py)：2 个测试定义；Model version evidence covers the tokenizer assets actually used by inference.
- [test_delivery_terminal.py](test_delivery_terminal.py)：2 个测试定义
- [test_deployment_advice.py](test_deployment_advice.py)：57 个测试定义；Exercise the normal fleet selection entry point and its hand-off to resource review.
- [test_deployment_knowledge.py](test_deployment_knowledge.py)：17 个测试定义
- [test_deployment_scope.py](test_deployment_scope.py)：10 个测试定义；Release manifests must reject user/model/private paths before SSH access.
- [test_directory_readmes.py](test_directory_readmes.py)：4 个测试定义；Directory inventories and Git exclusions must follow the published tree.
- [test_distributed_cpu_relay.py](test_distributed_cpu_relay.py)：3 个测试定义；Failure boundaries for the isolated experimental two-host CPU relay.
- [test_distributed_executor_epoch.py](test_distributed_executor_epoch.py)：6 个测试定义；Executor epoch persistence prototype; no GPU or Docker effects.
- [test_distributed_fencing.py](test_distributed_fencing.py)：20 个测试定义；Experimental node-fence invariants; no Docker or GPU side effects.
- [test_distributed_planning.py](test_distributed_planning.py)：81 个测试定义；Two-node topology and authorization preflight must fail closed.
- [test_distributed_recovery.py](test_distributed_recovery.py)：10 个测试定义
- [test_domain_evaluation.py](test_domain_evaluation.py)：10 个测试定义；Independent scoring, immutable admissions and public evidence boundaries.
- [test_engine_lifecycle.py](test_engine_lifecycle.py)：5 个测试定义；Real Linux CPU process/sandbox lifecycle; these are not GPU accuracy tests.
- [test_engine_official_approval.py](test_engine_official_approval.py)：1 个测试定义；Locked Harness native approval outcomes with scripted model; no GPU build/run.
- [test_engine_source.py](test_engine_source.py)：17 个测试定义；Contract behavior fixtures; real sandbox/GPU evidence is recorded separately.
- [test_environment.py](test_environment.py)：3 个测试定义
- [test_execution_sandbox.py](test_execution_sandbox.py)：11 个测试定义；Broker contracts and filesystem attacks; real Docker evidence is separate.
- [test_expert_routing.py](test_expert_routing.py)：7 个测试定义；Routing and model projections; these are mechanism checks, not model scores.
- [test_failed_engine_logs.py](test_failed_engine_logs.py)：10 个测试定义
- [test_fleet_assets.py](test_fleet_assets.py)：48 个测试定义；Registration never implies execution; node operations retain exact ownership.
- [test_fleet_worker.py](test_fleet_worker.py)：37 个测试定义；Portable journal/manifest behavior, no actual GPU claims.
- [test_full_project_check.py](test_full_project_check.py)：18 个测试定义；The complete test entry discovers new scripts and detects a stale catalogue.
- [test_git_environment.py](test_git_environment.py)：1 个测试定义；Inherited Git config must remain valid after MCP secret filtering.
- [test_goal_applications.py](test_goal_applications.py)：8 个测试定义
- [test_gpu_occupancy.py](test_gpu_occupancy.py)：9 个测试定义；GPU query failures never masquerade as an empty device.
- [test_harness_host.py](test_harness_host.py)：14 个测试定义；Domain and real official Web behavior; scripted LLM is not a quality eval.
- [test_harness_integration.py](test_harness_integration.py)：6 个测试定义
- [test_host_settings.py](test_host_settings.py)：2 个测试定义；Actual installed Host registry, blank Sessions, CLI and cold restoration.
- [test_host_settings_contract.py](test_host_settings_contract.py)：10 个测试定义；Applied settings bridge, native profile layering and Owner preflight.
- [test_inference_controls.py](test_inference_controls.py)：15 个测试定义
- [test_inference_metrics.py](test_inference_metrics.py)：20 个测试定义
- [test_inference_optimization.py](test_inference_optimization.py)：17 个测试定义
- [test_inference_rollout_scenario.py](test_inference_rollout_scenario.py)：2 个测试定义
- [test_infra.py](test_infra.py)：10 个测试定义
- [test_infra_benchmark.py](test_infra_benchmark.py)：2 个测试定义
- [test_infra_download.py](test_infra_download.py)：6 个测试定义
- [test_infra_interaction.py](test_infra_interaction.py)：1 个测试定义；Check Infra RPC concurrency and retained native chat result presentation.
- [test_infra_official_host.py](test_infra_official_host.py)：1 个测试定义；Installed official Preset/Subagent/Web integration with a scripted model.
- [test_infra_transport.py](test_infra_transport.py)：2 个测试定义
- [test_intent_scope_host.py](test_intent_scope_host.py)：1 个测试定义；Verify scoped replies and provider traffic through the native conversation loop.
- [test_knowledge.py](test_knowledge.py)：2 个测试定义
- [test_live_app_acceptance.py](test_live_app_acceptance.py)：8 个测试定义
- [test_mcp_http.py](test_mcp_http.py)：1 个测试定义；Real Streamable HTTP discovery through the same official CLI client.
- [test_mcp_official_host.py](test_mcp_official_host.py)：1 个测试定义；Scripted model, genuine native Host/MCP/approvals; no GPU or paid model.
- [test_mla_pcp_capacity.py](test_mla_pcp_capacity.py)：8 个测试定义
- [test_model_protocol.py](test_model_protocol.py)：3 个测试定义；Validate actual serialized semantic requests after changing model generation.
- [test_multimodal_host.py](test_multimodal_host.py)：1 个测试定义；Installed native Host: actual image bytes on the wire, isolation and restore.
- [test_musa_devices.py](test_musa_devices.py)：5 个测试定义；MUSA node access must match the selected GPU and its DRM render node.
- [test_native_build.py](test_native_build.py)：26 个测试定义；Native dependency source, authority, sandbox, artifact and original-operation contracts.
- [test_native_history_isolation.py](test_native_history_isolation.py)：1 个测试定义；Actual native Web, persisted events and compaction; a scripted model only.
- [test_node_business_management.py](test_node_business_management.py)：13 个测试定义；Permission, frozen checks and recovery failures cannot become business success.
- [test_node_registration.py](test_node_registration.py)：15 个测试定义；Node storage and remote adapter boundaries, without GPU or real Docker.
- [test_operator_experiment.py](test_operator_experiment.py)：21 个测试定义
- [test_parallel_layout.py](test_parallel_layout.py)：32 个测试定义
- [test_pd_attention_dp_native.py](test_pd_attention_dp_native.py)：2 个测试定义
- [test_pd_attention_dp_runtime.py](test_pd_attention_dp_runtime.py)：7 个测试定义
- [test_pd_baseline_report.py](test_pd_baseline_report.py)：11 个测试定义；Authenticated single-node A/B reports, draft ownership, launch timing and weight continuity.
- [test_pd_batch_comparison.py](test_pd_batch_comparison.py)：6 个测试定义
- [test_pd_container.py](test_pd_container.py)：22 个测试定义；Exercise the real subprocess and HTTP boundary using CPU fixture packages in place of SGLang.
- [test_pd_engine_inventory.py](test_pd_engine_inventory.py)：4 个测试定义
- [test_pd_gateway_host.py](test_pd_gateway_host.py)：4 个测试定义
- [test_pd_hicache_source_replay.py](test_pd_hicache_source_replay.py)：3 个测试定义
- [test_pd_host_lifecycle.py](test_pd_host_lifecycle.py)：38 个测试定义；Owner Host review, admission and restart with two simulated PD site endpoints.
- [test_pd_model_rank_residency.py](test_pd_model_rank_residency.py)：6 个测试定义
- [test_pd_model_transport_ports.py](test_pd_model_transport_ports.py)：11 个测试定义
- [test_pd_model_verification.py](test_pd_model_verification.py)：4 个测试定义；Owner weight verification reads the registered model once for a pair of runs.
- [test_pd_node_submission.py](test_pd_node_submission.py)：9 个测试定义
- [test_pd_official_dp_routing.py](test_pd_official_dp_routing.py)：4 个测试定义；Replay DP2 routing and Mooncake frames from the published SGLang 0.5.17 wheel.
- [test_pd_owned_run.py](test_pd_owned_run.py)：13 个测试定义；Contract checks for pre-provisioned, trial-only container driving and resource settlement.
- [test_pd_parallel_trace.py](test_pd_parallel_trace.py)：8 个测试定义
- [test_pd_peer_data.py](test_pd_peer_data.py)：9 个测试定义
- [test_pd_peer_report.py](test_pd_peer_report.py)：5 个测试定义；Exercise paired byte accounting, review identity and retention after incomplete transport measurements.
- [test_pd_rdma_candidate.py](test_pd_rdma_candidate.py)：15 个测试定义
- [test_pd_rehearsal.py](test_pd_rehearsal.py)：27 个测试定义
- [test_pd_relay.py](test_pd_relay.py)：11 个测试定义；Socket-level checks for bounded PD stream flow control, without GPUs or SSH.
- [test_pd_runtime_recipe.py](test_pd_runtime_recipe.py)：37 个测试定义
- [test_pd_site_adapter.py](test_pd_site_adapter.py)：22 个测试定义；Contract tests for the registered SSH to site-service boundary.
- [test_pd_site_aux.py](test_pd_site_aux.py)：2 个测试定义；Destination copies and request-bound receipts for Mooncake TCP auxiliary data.
- [test_pd_site_bundle.py](test_pd_site_bundle.py)：8 个测试定义；Check the installed site archive against the original and candidate bytes pinned in the runtime.
- [test_pd_site_candidates.py](test_pd_site_candidates.py)：13 个测试定义；Check the Owner's offline export, including the exact archived SGLang originals when present.
- [test_pd_site_check.py](test_pd_site_check.py)：5 个测试定义；Owner PD site diagnostics, fixed filesystem checks, peer identity and redacted responses.
- [test_pd_site_content.py](test_pd_site_content.py)：4 个测试定义；Exercise the request buffer hooks on distinct byte-addressable source and destination pools.
- [test_pd_site_control.py](test_pd_site_control.py)：16 个测试定义；Durable node control, partial submissions, expiry and the real Host wire contract.
- [test_pd_site_decode.py](test_pd_site_decode.py)：16 个测试定义；CPU coverage for the dedicated Decode capture and host process-generation binding.
- [test_pd_site_docker.py](test_pd_site_docker.py)：27 个测试定义；Exercise the PD Docker lifecycle against daemon-shaped responses without taking a GPU.
- [test_pd_site_dp_sources.py](test_pd_site_dp_sources.py)：11 个测试定义
- [test_pd_site_gateway.py](test_pd_site_gateway.py)：2 个测试定义
- [test_pd_site_gateway_enrollment.py](test_pd_site_gateway_enrollment.py)：7 个测试定义；Verify fixed DP gateway enrollment, role source installation and engine startup guards.
- [test_pd_site_gateway_linux.py](test_pd_site_gateway_linux.py)：1 个测试定义
- [test_pd_site_gateway_receipt.py](test_pd_site_gateway_receipt.py)：1 个测试定义
- [test_pd_site_gateway_ssh.py](test_pd_site_gateway_ssh.py)：1 个测试定义
- [test_pd_site_lane.py](test_pd_site_lane.py)：4 个测试定义；Bind the CPU echo to a reviewed task, two original carriers and both byte directions.
- [test_pd_site_model_elf.py](test_pd_site_model_elf.py)：7 个测试定义
- [test_pd_site_observer.py](test_pd_site_observer.py)：12 个测试定义；Exercise the observer RPC against local enrollments and its original capture.
- [test_pd_site_observer_store.py](test_pd_site_observer_store.py)：21 个测试定义；Local SQLite enrollment, real loopback HTTP and recovery of site observer evidence.
- [test_pd_site_overlay.py](test_pd_site_overlay.py)：2 个测试定义；Run the same candidate source guard as the engine against real Python import resolution.
- [test_pd_site_packages.py](test_pd_site_packages.py)：3 个测试定义；Freeze the per-node package source and budget, and exercise the site's offline cache.
- [test_pd_site_prefill.py](test_pd_site_prefill.py)：27 个测试定义；KV connector diagnostics, loss handling and offline replay of the pinned Prefill source.
- [test_pd_site_probe.py](test_pd_site_probe.py)：8 个测试定义；Run the observer probe against a real loopback HTTP server with a fixture ownership record.
- [test_pd_site_rdma_holder.py](test_pd_site_rdma_holder.py)：15 个测试定义
- [test_pd_site_server.py](test_pd_site_server.py)：8 个测试定义；Exercise the node daemon's authenticated single-frame protocol and socket ownership.
- [test_pd_site_serving.py](test_pd_site_serving.py)：18 个测试定义
- [test_pd_slice_segments.py](test_pd_slice_segments.py)：6 个测试定义
- [test_pd_source_reference.py](test_pd_source_reference.py)：3 个测试定义
- [test_pd_staging_recovery.py](test_pd_staging_recovery.py)：2 个测试定义
- [test_pd_standby.py](test_pd_standby.py)：7 个测试定义
- [test_pd_state_batch_material.py](test_pd_state_batch_material.py)：5 个测试定义
- [test_pd_transfer_probe.py](test_pd_transfer_probe.py)：8 个测试定义
- [test_pd_transport_benchmark.py](test_pd_transport_benchmark.py)：4 个测试定义；Receipt contracts for 12 native 512-KiB writes per rank, using deterministic local buffers.
- [test_pd_workload.py](test_pd_workload.py)：12 个测试定义
- [test_pd_workspace.py](test_pd_workspace.py)：7 个测试定义；Owner audit of run-scoped container tmpfs and shared staging, including failure recovery.
- [test_pilot_infra.py](test_pilot_infra.py)：42 个测试定义；Business behavior fixtures; these are not actual SGLang/GPU evaluations.
- [test_plan_result_ui.py](test_plan_result_ui.py)：1 个测试定义；Run the thin UI plugin's history and delivery-action lifecycle checks.
- [test_plan_revision.py](test_plan_revision.py)：9 个测试定义；Plan changes use the same domain operation from chat and Web, with no execution.
- [test_preview_controls.py](test_preview_controls.py)：2 个测试定义
- [test_preview_transport.py](test_preview_transport.py)：3 个测试定义
- [test_process_cleanup.py](test_process_cleanup.py)：3 个测试定义
- [test_project_snapshot.py](test_project_snapshot.py)：4 个测试定义
- [test_projects.py](test_projects.py)：14 个测试定义；Project admission, persistent identity and actual model-selection boundaries.
- [test_publication_check.py](test_publication_check.py)：8 个测试定义；The publication guard detects private paths and credential patterns.
- [test_ray_site.py](test_ray_site.py)：15 个测试定义
- [test_rdma_topology.py](test_rdma_topology.py)：8 个测试定义
- [test_recovery.py](test_recovery.py)：5 个测试定义
- [test_registration_retirement.py](test_registration_retirement.py)：11 个测试定义
- [test_remote_fleet_lifecycle.py](test_remote_fleet_lifecycle.py)：53 个测试定义；Lifecycle effects are owned, bounded and recoverable; scripted GPU reads.
- [test_request_intent_host.py](test_request_intent_host.py)：3 个测试定义；Adversarial scripted model over the installed native tool admission pipeline.
- [test_resource_authority.py](test_resource_authority.py)：47 个测试定义；Behavioral authorization and machine decisions, without real GPU effects.
- [test_resource_official_approval.py](test_resource_official_approval.py)：1 个测试定义；Real installed Harness turn/approval/preset integration; scripted model, no GPU.
- [test_resource_paths.py](test_resource_paths.py)：2 个测试定义
- [test_resource_pid_headroom.py](test_resource_pid_headroom.py)：6 个测试定义
- [test_resource_probe_stream.py](test_resource_probe_stream.py)：1 个测试定义；A remote exit status is not a promise that stdout has reached EOF.
- [test_retrieval.py](test_retrieval.py)：4 个测试定义
- [test_reviewed_baseline.py](test_reviewed_baseline.py)：10 个测试定义
- [test_runtime_python.py](test_runtime_python.py)：2 个测试定义
- [test_serving_comparison.py](test_serving_comparison.py)：23 个测试定义
- [test_serving_control.py](test_serving_control.py)：24 个测试定义
- [test_ssh_setup_recovery.py](test_ssh_setup_recovery.py)：9 个测试定义；Retry only a transient failure before yielding the registered SSH connection.
- [test_storage.py](test_storage.py)：5 个测试定义
- [test_tools.py](test_tools.py)：8 个测试定义
- [test_usage_guide.py](test_usage_guide.py)：9 个测试定义；Guide availability is a read projection, not execution or a grant.
- [test_vllm_image_compat.py](test_vllm_image_compat.py)：6 个测试定义
- [test_vllm_pcp_measurement.py](test_vllm_pcp_measurement.py)：3 个测试定义
- [test_vllm_pcp_worker.py](test_vllm_pcp_worker.py)：2 个测试定义
- [test_wheel_abi.py](test_wheel_abi.py)：5 个测试定义；Static wheel requirements compared with the Owner's recorded target-image inventory.
- [test_wheel_cache.py](test_wheel_cache.py)：8 个测试定义；Owner wheel acquisition verifies the exact release, local content and private receipt.
- [test_workbench_profiling.py](test_workbench_profiling.py)：6 个测试定义；GPU profile admission, candidate binding and device event interpretation.
- [test_workspace_folders.py](test_workspace_folders.py)：2 个测试定义；Actual installed Host registry, blank Sessions, CLI and cold restoration.

## Node 交互与插件回归

- [brand_version.test.mjs](brand_version.test.mjs)
- [budget_reservations.test.mjs](budget_reservations.test.mjs)
- [build_context.test.mjs](build_context.test.mjs)
- [business_intent.test.mjs](business_intent.test.mjs)
- [domain_authorization.test.mjs](domain_authorization.test.mjs)
- [execution_sandbox.test.mjs](execution_sandbox.test.mjs)
- [expert_admission.test.mjs](expert_admission.test.mjs)
- [fleet_assets_ui.test.mjs](fleet_assets_ui.test.mjs)
- [history_isolation.test.mjs](history_isolation.test.mjs)
- [host_settings.test.mjs](host_settings.test.mjs)
- [host_settings_ui.test.mjs](host_settings_ui.test.mjs)
- [infra_interaction.test.mjs](infra_interaction.test.mjs)
- [node_business_ui.test.mjs](node_business_ui.test.mjs)
- [plan_result_ui.test.mjs](plan_result_ui.test.mjs)
- [preview_transport.test.mjs](preview_transport.test.mjs)
- [request_intent.test.mjs](request_intent.test.mjs)
- [session_repair.test.mjs](session_repair.test.mjs)
- [session_repair_store.test.mjs](session_repair_store.test.mjs)
- [tool_system.test.mjs](tool_system.test.mjs)
- [tool_system_ui.test.mjs](tool_system_ui.test.mjs)
- [usage_guide.test.mjs](usage_guide.test.mjs)
- [workbench_owner_start.test.mjs](workbench_owner_start.test.mjs)
- [workspace_folders.test.mjs](workspace_folders.test.mjs)
- [workspace_picker.test.mjs](workspace_picker.test.mjs)

## 测试辅助脚本

- [calibration_browser.mjs](calibration_browser.mjs)
- [chat_history_browser.mjs](chat_history_browser.mjs)
- [conftest.py](conftest.py)
- [current_service_browser.mjs](current_service_browser.mjs)
- [distributed_readiness_browser.mjs](distributed_readiness_browser.mjs)
- [intent_fixture.py](intent_fixture.py)
- [mcp_fixture.py](mcp_fixture.py)
- [native_multimodal_probe.mjs](native_multimodal_probe.mjs)
- [pd_prefill_cpu_scenario.py](pd_prefill_cpu_scenario.py)
- [sandbox_mcp_fixture.py](sandbox_mcp_fixture.py)
- [sandbox_stub.mjs](sandbox_stub.mjs)

## agent_checks 专项检查

- [test_business_boundaries.py](../agent_checks/test_business_boundaries.py)：2 个测试定义；Exercise business admission without contacting any machine or GPU.
- [test_expert_settlement.py](../agent_checks/test_expert_settlement.py)：1 个测试定义；Check native expert completion and domain settlement without real devices.
- [test_localization.py](../agent_checks/test_localization.py)：2 个测试定义；Product translations cover maintained catalogues without translating user data.
- [test_operator_trace.py](../agent_checks/test_operator_trace.py)：10 个测试定义；GPU trace aggregation is bounded and does not equate duration with wall time.
- [test_operator_validation.py](../agent_checks/test_operator_validation.py)：17 个测试定义；Built-in operator verdicts require bound checks and consistent measurements.
- [test_pd_accept.py](../agent_checks/test_pd_accept.py)：2 个测试定义；Real sockets exercise listener overload and recovery without remote hosts.
- [test_pd_bridge.py](../agent_checks/test_pd_bridge.py)：9 个测试定义；Frame routing and control-channel isolation using real socket pairs.
- [test_pd_evidence.py](../agent_checks/test_pd_evidence.py)：8 个测试定义；PD acceptance needs per-rank device evidence, not just a successful reply.
- [test_pd_lanes.py](../agent_checks/test_pd_lanes.py)：2 个测试定义；Control and data channels may only expose reviewed, distinct ports.
- [test_pd_sglang_guard.py](../agent_checks/test_pd_sglang_guard.py)：7 个测试定义；A failed hybrid-state transfer must not be voted successful.
- [test_pd_trace_sglang.py](../agent_checks/test_pd_trace_sglang.py)：8 个测试定义；Experimental instrumentation rejects unfamiliar source layouts.
- [test_read_worker.py](../agent_checks/test_read_worker.py)：1 个测试定义；A reused domain interpreter still observes fresh state and rejects writes.
- [test_real_agent.py](../agent_checks/test_real_agent.py)：1 个测试定义；Read-only, isolated native Host evaluation using explicitly supplied model credentials.
- [test_turn_latency.py](../agent_checks/test_turn_latency.py)：1 个测试定义；Exercise short, read-only turns through an isolated native host.
- [agent_admission.test.mjs](../agent_checks/agent_admission.test.mjs)
- [classification_cancellation.test.mjs](../agent_checks/classification_cancellation.test.mjs)
- [gated_native_tools.test.mjs](../agent_checks/gated_native_tools.test.mjs)
- [localization_catalog.test.mjs](../agent_checks/localization_catalog.test.mjs)
- [operator_ui.test.mjs](../agent_checks/operator_ui.test.mjs)
- [read_pool.test.mjs](../agent_checks/read_pool.test.mjs)
- [runtime_diagnostics.test.mjs](../agent_checks/runtime_diagnostics.test.mjs)
- [workspace_cache.test.mjs](../agent_checks/workspace_cache.test.mjs)
- [conftest.py](../agent_checks/conftest.py)：辅助脚本

## model_tests 专项检查

- [test_model_protocol.py](../model_tests/test_model_protocol.py)：4 个测试定义；Validate actual serialized semantic requests after changing model generation.
- [test_model_settings_host.py](../model_tests/test_model_settings_host.py)：1 个测试定义；Model setup and per-session protocol selection through an isolated native Host.
- [model_settings_service.test.mjs](../model_tests/model_settings_service.test.mjs)
- [model_settings_ui.test.mjs](../model_tests/model_settings_ui.test.mjs)
- [__init__.py](../model_tests/__init__.py)：辅助脚本
- [conftest.py](../model_tests/conftest.py)：辅助脚本
- [model_settings_browser.mjs](../model_tests/model_settings_browser.mjs)：辅助脚本
