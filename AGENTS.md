# 开发约定

- 每次维护先读[目标验收计划](docs/PLAN.md)，按稳定编号选定功能、核对现状和验收条件。先设计并实现通用功能，用本地隔离回归验证正常、失败与恢复流程。功能就绪后集中选择少数跨模块实战，按实际证据更新原行及适用范围。
- 使用锁定版本的 DeepSeek Harness；优先复用官方 Session、Loop、Skill、MCP、审批和子会话能力。
- 业务状态、授权、候选身份、执行与独立验收由 Pilot 领域服务负责。未知副作用不得盲目重放。
- 不提交密钥、模型权重、工作区、运行日志、服务器私有配置或原始会话。
- 按已有组件归类文件，优先复用现有契约、配置和测试。新增代码不写注释，使用表达业务含义的名称和简短清晰的函数。业务结果保存一份可追溯原件，临时产物按任务回收。
- Web 默认展示当前任务、决定下一步所需的信息和可执行动作，详细诊断与原始证据按需打开。Agent、Web 和 CLI 使用同一领域服务判断状态和授权。
- 业务变化时维护 `src/pilot_infra/usage_guide.json`，运行 `python scripts/update_usage_guide.py`。
- 架构边界变化时维护 `src/pilot_infra/architecture.json`，运行 `python scripts/update_architecture.py`。
- 模型设置变更时维护 `model_tests`，执行 `python scripts/check_model_settings.py`。真实设备、模型和远端验证应与模拟测试区分。
