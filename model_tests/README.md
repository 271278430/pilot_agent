# 模型设置专项评测

运行 `python scripts/check_model_settings.py`。这些测试使用本地模拟供应商，不访问真实模型服务。若需一并验证浏览器，将 `PILOT_TEST_PLAYWRIGHT` 指向已安装的 Playwright Node 包，使用系统 Chromium 时将 `PILOT_TEST_CHROME` 指向其可执行文件。浏览器验证使用评测创建的临时 Host 和配置。

| 文件 | 覆盖范围 |
| --- | --- |
| [model_settings_ui.test.mjs](model_settings_ui.test.mjs) | 供应商配置界面、模型列表、对话选模及思考强度。 |
| [model_settings_browser.mjs](model_settings_browser.mjs) | 在 Chromium 中编辑并应用模型，检查焦点，切换会话模型并收到流式回答。 |
| [model_settings_service.test.mjs](model_settings_service.test.mjs) | 配置保存与同步、共享凭据、模型发现、协议及失败回滚。 |
| [test_model_protocol.py](test_model_protocol.py) | 模型配置恢复及请求协议。 |
| [test_model_settings_host.py](test_model_settings_host.py) | 隔离主控中从首次配置到切换模型、发送请求的流程。 |
| [conftest.py](conftest.py) | 控制主控测试临时目录。 |
| [__init__.py](__init__.py) | 为模型专项建立独立的 Python 包，支持和业务及 Agent 套件在同一条 pytest 命令里收集。 |

此评测不覆盖服务器、GPU、跨机任务或真实供应商的可用性。
