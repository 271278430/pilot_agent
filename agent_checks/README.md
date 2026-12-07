# Agent 专项检查

本目录覆盖当前 Agent 的意图准入、预算边界和跨机任务安全边界。

运行 `node --test agent_checks/*.test.mjs` 与 `python -m pytest -q agent_checks`。真实模型用例只有显式设置本地评测凭据时才运行，普通回归会跳过该用例。

- [agent_admission.test.mjs](agent_admission.test.mjs)：用户意图、工具准入和预算检查。
- [classification_cancellation.test.mjs](classification_cancellation.test.mjs)：并发分类消费者独立取消和无人等待时的回收。
- [gated_native_tools.test.mjs](gated_native_tools.test.mjs)：原生工具声明与 Pilot 准入共同生效。
- [localization_catalog.test.mjs](localization_catalog.test.mjs)：检查界面文案及占位符的英文覆盖。
- [operator_ui.test.mjs](operator_ui.test.mjs)：检查 RMSNorm 候选从界面登记，不会自动运行。
- [read_pool.test.mjs](read_pool.test.mjs)：读取进程池的同会话顺序、跨会话并发、限流、取消和异常。
- [runtime_diagnostics.test.mjs](runtime_diagnostics.test.mjs)：有限样本、分位数和匿名结果统计。
- [workspace_cache.test.mjs](workspace_cache.test.mjs)：检查乱序读取、跨输入缓存失效和会话释放后的迟到结果。
- [test_localization.py](test_localization.py)：检查指南和架构目录的语言覆盖与用户数据隔离。
- [test_read_worker.py](test_read_worker.py)：复用进程时重新读取状态，并拒绝修改操作。
- [test_turn_latency.py](test_turn_latency.py) 检查问候、无关问题与追问的本地耗时和零调用记录，以及项目职责咨询送入模型的上下文。
- [test_business_boundaries.py](test_business_boundaries.py)：观察权限及跨机任务的当前执行边界。
- [test_expert_settlement.py](test_expert_settlement.py)：隔离主控的专家回执与任务结算。
- [test_operator_validation.py](test_operator_validation.py) 检查算子材料绑定、数值覆盖、配对计时和同一候选的独立复测。
- [test_operator_trace.py](test_operator_trace.py)：检查 GPU trace 热点统计、无效事件和输入体积限制。
- [test_pd_accept.py](test_pd_accept.py)：检查连接满额拒绝、容量释放和监听恢复。
- [test_pd_bridge.py](test_pd_bridge.py)：检查中继帧转发、授权端口和控制通道隔离。
- [test_pd_evidence.py](test_pd_evidence.py)：检查跨机 PD 请求与逐设备证据的汇总和拒绝条件。
- [test_pd_lanes.py](test_pd_lanes.py)：检查控制与数据端口的分路约束。
- [test_pd_sglang_guard.py](test_pd_sglang_guard.py)：检查摘要绑定的引擎修复候选和多目标投票失败传播。
- [test_pd_trace_sglang.py](test_pd_trace_sglang.py)：检查实验性 SGLang 源码观测点适配及版本不匹配时的拒绝。
- [test_real_agent.py](test_real_agent.py) 使用本地评测凭据验证两个模型的项目职责回答、GPU 规划与追问，并检查范围外提问的调用计数。普通回归跳过该项。
- [conftest.py](conftest.py)：限定测试临时目录。

这些检查不代表所有业务、GPU 设备或远端实验均已验收。
