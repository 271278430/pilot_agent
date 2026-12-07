# intent-router

业务意图识别与路由插件。

## 文件

| 文件 | 内容 |
| --- | --- |
| [README.md](README.md) | 本目录的用途和文件索引。 |
| [gated-tools.mjs](gated-tools.mjs) | 将当前意图准入应用到原生工具注册与提示。 |
| [index.mjs](index.mjs) | 插件或模块的注册入口。 |
| [native-compaction.mjs](native-compaction.mjs) | 本地固定回复延后自动历史压缩，业务轮沿用原生压缩。 |
| [native-controls.mjs](native-controls.mjs) | 按当前请求准入原生子智能体控制工具。 |
| [native-delegation.mjs](native-delegation.mjs) | 复用原生专家工具，并按当前请求限制工具展示与准入。 |
| [native-skill.mjs](native-skill.mjs) | 按当前请求准入原生技能加载工具。 |
| [package.json](package.json) | Node 包信息、入口或依赖声明。 |

目录内容调整后，运行 `python scripts/update_directory_readmes.py` 更新索引。
