# workspace

工作区登记、选择和目录管理插件。

## 文件

| 文件 | 内容 |
| --- | --- |
| [README.md](README.md) | 本目录的用途和文件索引。 |
| [diagnostics.mjs](diagnostics.mjs) | 主控阶段耗时的有限内存统计，不保存会话内容。 |
| [directory-picker.mjs](directory-picker.mjs) | directory 选择器相关的 Node 模块。 |
| [index.mjs](index.mjs) | 插件或模块的注册入口。 |
| [managed-workspaces.mjs](managed-workspaces.mjs) | managed workspaces相关的 Node 模块。 |
| [native-history.mjs](native-history.mjs) | 通过原生 JSONL 存储读写会话，将损坏历史的原始诊断保留在 Host 日志。 |
| [package.json](package.json) | Node 包信息、入口或依赖声明。 |
| [read-pool.mjs](read-pool.mjs) | 有界领域读取进程池；操作白名单、取消、超时与异常处理。 |

目录内容调整后，运行 `python scripts/update_directory_readmes.py` 更新索引。
