# 开发约定

- 每次维护、改进或优化本仓库前，先读[目标验收计划](docs/PLAN.md)，选定对应的目标编号，核对已有证据与验收条件。结束时按实际验证结果更新该行，写明证据位置，保留尚未验证的缺口。这项约定仅用于仓库开发工作。
- 使用锁定版本的 DeepSeek Harness；优先复用官方 Session、Loop、Skill、MCP、审批和子会话能力。
- 业务状态、授权、候选身份、执行与独立验收由 Pilot 领域服务负责。未知副作用不得盲目重放。
- 不提交密钥、模型权重、工作区、运行日志、服务器私有配置或原始会话。
- 新增代码不写注释，使用表达业务含义的名称和简短清晰的函数。配置统一从现有入口读取，业务结果只保存一份可追溯原件。
- 业务变化时维护 `src/pilot_infra/usage_guide.json`，运行 `python scripts/update_usage_guide.py`。
- 架构边界变化时维护 `src/pilot_infra/architecture.json`，运行 `python scripts/update_architecture.py`。
- 模型设置变更时维护 `model_tests`，执行 `python scripts/check_model_settings.py`。真实设备、模型和远端验证应与模拟测试区分。
