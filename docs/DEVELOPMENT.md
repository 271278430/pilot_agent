# 开发与验证

## 升级时修复旧会话

早期意图路由器在推理步骤结束后写入过过滤标记。遇到旧会话无法打开时，从仓库根目录运行维护命令。默认只读，输出各状态的会话数。出现 `repairable` 后，关闭使用该仓库的 Pilot Web 和 CLI，再执行第二条命令。

```powershell
node harness/runtime/session-repair-store.mjs
node harness/runtime/session-repair-store.mjs --apply
```

迁移只检查本机 Harness 的 V4 会话。写入前会获取该会话的原生排他锁，并将原始日志按 SHA-256 备份在同一会话目录。候选日志通过官方校验后，清除该会话的旧投影并原子替换日志。重新执行只读命令可核对剩余数量。`busy` 表示仍有写入者，`conflicts` 表示文件或备份状态发生冲突，`unsupported` 和 `failed` 需要单独检查。日常启动无需运行此命令。

修复保留每个事件记录的时间。按事件序号回放时，被移回原步骤的内部标记可能带有晚于步骤结束的时间戳。

## 全量回归

从仓库根目录运行 `python scripts/full_project_check.py`，依次检查 Ruff、测试目录、业务矩阵、生成文档、发布文件、插件语法，以及项目、模型设置和 Agent 的 Node 与 Python 用例。全量检查和模型专项检查默认将逐阶段日志放在本机 `.local/tmp/validation/` 下各自独占的目录；通过后自动回收，失败或中断时可按控制台路径复查。使用 `--report-dir 新目录` 可保留日志与摘要。跳过项按用例保留原因。

三套 pytest 套件分别在 `.local/tmp/tests`、`.local/tmp/agent-checks` 和 `.local/tmp/model-tests` 下独占一个新目录。同一条命令跨套件选择用例时，共用 `.local/tmp/combined-tests` 下的独立目录。整次 pytest 成功退出后会回收自动分配的目录，失败或中断时保留目录供复查。需要留存时可用 `--basetemp` 指定对应套件目录下尚未使用的直属子目录，测试结束后由调用方管理。

模型设置单独评测使用 `python scripts/check_model_settings.py`。测试范围见 [模型设置评测](../model_tests/README.md)。

运行 `python scripts/full_project_check.py --scenarios` 可复跑部署选型、跨机请求与在线优化三个组合案例。加上 `--report-dir 新目录` 会保留 JUnit 逐项结果、汇总及日志。`summary.json` 的 `workflow_sources` 列出每条计划流程对应的通过用例，同一个测试的多个参数合并成一条来源。`missing_workflows` 列出缺少通过记录的流程。`plan_features` 从 `PLAN.md` 读取编号与名称，各项关联本轮必验流程。有参数化分支失败或跳过时，该编号的 `passed` 为假。真实 GPU 记录另按运行编号核对。缺少浏览器校准交付、双端部署回收或在线回切等必需流程，或任一入选用例失败、报错、跳过，组合验收均返回非零状态。现场模型、GPU 和性能记录见[目标与验收计划](PLAN.md#已有证据和边界)。

发布时使用 `python scripts/full_project_check.py --require-scenarios`。它运行全量检查，从同一次 pytest 的逐项结果核对三个组合案例，分别记录每组的通过、失败、报错和跳过数。项目、Agent、模型设置各自的 Python 和 Node 套件均须产生完整的计数。缺失或全跳过的套件会在同一份 `summary.json` 中列出。GitHub CI 也使用这个入口。 报告的 `tests_passed` 汇总测试结果，`source_verified` 核对运行前后的提交及可发布文件内容。运行期间切换版本或结束时文件已变化，须在要发布的版本上重跑。未提交的工作区可按其内容摘要核验。指定的报告目录和 Git 忽略的本地文件不参与该摘要。

- 评测覆盖模型供应商设置、对话选模与协议；不代表其他业务或真实供应商已验收。
- 业务使用说明以 `src/pilot_infra/usage_guide.json` 为源，运行 `python scripts/update_usage_guide.py` 更新文档。
- 架构目录以 `src/pilot_infra/architecture.json` 为源，运行 `python scripts/update_architecture.py` 更新图册和 SVG。
- 使用相应命令的 `--check` 核对生成文件是否同步。

`python -m pytest` 默认收集三组 Python 用例。真实 Chromium 操作使用 `PILOT_TEST_PLAYWRIGHT` 指向已安装的 Playwright Node 包。使用系统 Chromium 时配置 `PILOT_TEST_CHROME` 为浏览器可执行文件路径。完整入口还会运行 Node 用例与文档检查。

Linux CI 会用 `tests/sandbox_mcp_fixture.py` 构建测试镜像，将完整本机镜像 ID 传给 `PILOT_TEST_MCP_IMAGE`。该用例通过原生 MCP 验证两个会话的工作区隔离、只读输入、环境变量、网络限制和取消清理。普通开发机没有配置测试镜像时，这项会标为跳过。

Linux CI 从 PyPI 取得固定摘要的 SGLang 源码制品。用 `PILOT_TEST_SGLANG_0517_WHEEL` 指定 0.5.17 的 CPython 3.10 x86_64 wheel，可回放公开版本的双组路由。用 `PILOT_TEST_SGLANG_HICACHE_ROOT` 指定 0.5.16 wheel 或已审阅的 Decode 发布源码中的 `sglang` 目录，可核对五份文件，从 Owner CLI 导出主存缓存诊断并回放实际请求路径。安装 PyTorch 的解释器可用 `python -m pytest --noconftest -q tests/test_pd_hicache_source_replay.py -k tensor_rows` 复验 BF16 张量读回。GPU 内核、实机通信和登记镜像的版本需单独验证。

复跑 FlashMLA 的上游算子时，将 `PILOT_TEST_VLLM_035_ROOT` 指向 vLLM 0.35.0 源码包里的 `vllm` 目录，用有 PyTorch 和 NumPy 的解释器运行 `python -m pytest --noconftest -q tests/test_vllm_pcp_worker.py`。测试逐文件核对摘要，在 CPU 的 BF16 张量上复放查询分片、集合通信和缓存写入。普通项目环境可直接运行 `tests/test_vllm_pcp_measurement.py` 验证本机 HTTP/SSE 和 Host 归档。

将本轮文件暂存后，用 `python scripts/check_publication.py` 检查索引与工作区。创建提交后再运行 `python scripts/check_publication.py --history origin/main..HEAD`，同时核对本地待推送的提交、文件名和中途删除的内容。首次审计整个仓库时使用 `--history`。

要以 GitHub 的隐私邮箱发布，可在本仓库配置 Git 的 `user.email`，再运行 `python scripts/check_publication.py --history origin/main..HEAD --github-noreply`。它会逐条检查待推送提交的作者与提交者，包括后来被覆盖的旧提交，输出只标明受影响的提交与字段。

## 从两个部署任务复核 TP 对照

部署任务详情可以选择两次已结算的独立测试，比较同一 MUSA 节点上 SGLang 的 TP 配置。也可在仓库根目录用作业编号读取同一结果。

```powershell
pilot-harness business deployment compare --root . --baseline-job <baseline-job-id> --candidate-job <candidate-job-id>
```

两次测试须使用相同权重、分词器、运行环境、服务参数与请求协议。显式审批的 CPU 集、PID 预算和 KV 页大小都要有相应实例的生效记录。对照从独立测试原件重算各负载组的时延、吞吐及每个成功请求的测量窗口 GPU·秒。原件缺失或发生其他配置变化时，命令返回对应原因。

## 退役多个任务共用的实验登记

在 Web 的「智能体登记提案」打开原提案，选择「退役实验登记」。核对列出的任务、终态和租约后确认。多个镜像使用同一个兼容栈时，先退役镜像。任务详情仍保留验收原件。

Owner CLI 使用同一审阅流程。第一份 JSON 填原提案的 `proposal_id`、`expected_digest` 和登记的 `expected_revision`。核对返回的 `tasks` 后，将返回的 `consumer_review` 原样加入这三个字段，作为第二份 JSON 提交。任一引用变化时重新审阅。

```powershell
pilot-harness assets --root . review-retirement --file .local/review.json
pilot-harness assets --root . retire-registration --file .local/confirmed.json
```

## 向已配置的 Host 发布源码

运行 `python scripts/deploy.py` 查看目标 Host 的差异。当新增文件需要随发布交付时，先将它加入 Git 索引；现场记录放在私有目录。公共文档入口、架构图和预览素材在 `scripts/deploy.py` 的 `PUBLIC_DOCS` 中登记。部署和 QA 共用一次性生成的源包，每个入包文件都会检查索引版本与实际工作区字节，并记录实发内容的 SHA-256。

核对差异后运行 `python scripts/deploy.py --apply`。每轮报告默认保存到 `reports/releases/` 的独立子目录，本机回滚包默认保存到 `.local/release-backups/`。可用 `--backup-dir` 指定本机私有备份目录。

隔离评测使用 `python scripts/stage_infra.py` 建立 QA 工作区，再用 `python scripts/sync_infra_stage.py` 刷新已审阅的源码。只有评测确实需要目标主机已有的 Docker 和模型配置时才传入 `--copy-runtime-env`；该选项在目标主机的 QA 私有目录内创建副本。评测入口核对暂存脚本摘要后执行。

## 在目标镜像内构建传输依赖

先用 `pilot-harness assets --root . inspect-wheel --help` 查看如何比对 wheel 的动态库需求和目标镜像清单。针对使用 MUSA 4.x 的 Mooncake 传输库，Owner 可复用登记的镜像、三份固定源码和该节点已有工具链离线构建。源码版本、Git 树、归档来源和内容摘要见[固定输入](../src/pilot_infra/native_build_sources.py)。

以下 PowerShell 示例在项目根目录执行。`$nodeId` 和 `$imageId` 分别取服务器和镜像的登记编号，`$archives` 指向本机保存三份固定归档的目录。构建任务编号供查询、恢复和回收共用。

```powershell
$buildId = [guid]::NewGuid().ToString('N')
pilot-harness native-build --root . plan --task-id $buildId --server-id $nodeId --image-asset-id $imageId
pilot-harness native-build --root . stage --task-id $buildId --source-dir $archives
pilot-harness native-build --root . run --task-id $buildId
pilot-harness native-build --root . status --task-id $buildId
pilot-harness native-build --root . export --task-id $buildId
pilot-harness native-build --root . retire --task-id $buildId
```

准备阶段按内容摘要核对已有归档。编译在无网络、无 GPU 的非 root 容器内进行，有独立的 CPU、内存、写入量、进程数和时间额度。只有构建和导入检查成功后才可导出。连接中断时用 `recover --task-id $buildId` 读取原操作。导出的 ELF、来源和构建回执保存在项目的本机数据目录，退役时按原任务身份回收现场材料。

多个构建可以共用 Pilot 准备的源码包。最后一个引用任务退役时，执行器按原文件标识、大小和 SHA-256 核查后删除。现场已有、被替换或内容已变的文件会保留。退役中断可用同一 `$buildId` 重试。使用旧版执行器冻结的在途构建应先用原版本结算，再启动共用源码的新构建。

替换双机传输库时，运行管理器将两端的内容摘要写入冻结配方。启动模型前，用同一次运行的两个挑战分别验证专属 CPU、MUSA 缓冲。模型进程就绪后，另核对实际加载的两个共享库。保存的缓冲摘要和原生回执可由 Owner 离线复核：

```powershell
pilot-harness business --root . distributed verify-transfer-fixture --file $caseReceipt
```

模型的验收记录在对应草稿中，按同一请求检查 Prefill 的 KV 和额外状态、Decode 提交、输出和清理结果。

Owner 载入 PD 模块时会固定并编译容器创建准入、运行态检查、目录核查和容器删除程序。在途任务的后续检查与恢复沿用同一版本。部署新版 Host 后，新进程会加载新版本的节点程序。

旧双机实验若保留了 `rehearsal-material` 的完整双角色输出，可以核对当时使用的批大小、传输源码与原生库摘要。以下命令校验两个角色的完整配方、命令和环境是否分别匹配原运行绑定，再将传输参数存入本地任务库。复核结果会出现在对应模型的双机请求记录中。

```powershell
pilot-harness business --root . distributed attach-transfer-material --task-id $taskId --file $originalPairMaterial
```

## 在其他站点复用双机 PD 测量

站点适配器负责准备登记资产、两个隔离容器和经过认证的通道。Pilot 的 `prepared_admission_scope`、`verify_created_prepared` 和 `drive_prepared` 分别用于准备检查、首次启动前检查和受管执行。每次试跑都要提供这次审批覆盖的真实节点、角色和容器身份。模型加载、请求、计数器收尾和环境恢复各有回执。[执行与回收边界](PILOT_RESOURCES_AND_AUTHORITY.md)

要比较传输批宽，适配器在两个角色加载完成后、首次请求前调用 `capture_engine_inventory(checked, role=..., container_id=..., recipe_sha256=...)`。其中 `checked()` 在采集前后核对原节点、启动代次、只读代码挂载与冻结配方，返回引擎包绝对路径、容器 PID、启动时间串和目录 inode。未安装 Pilot 的节点可使用 `engine_inventory_source()` 返回的同一份只读采集代码。采集结果为文件清单和节点端摘要，可直接用作 `attach-batch-material` 输入的对应角色。原件使用登记的 SGLang 适配版本。[采集器](../src/pilot_infra/pd_engine_inventory.py)

采样结束、容器停止前保存两端的结构化引擎事件。用 `attach-workload-timing` 关联已归档测量后，打开「逐请求核查」可下载每个完整请求的 room、各 rank 在本机的起止时刻、阶段耗时与客户端 TTFT。这个步骤只比较同一个时钟记录的起止时刻。[受管测量与证据归档](PILOT_RESOURCES_AND_AUTHORITY.md#读取负载结果)

机器恢复后，Owner 仍可在本机从归档原件重建传输连接器，再逐文件复查两端引擎清单。命令按任务和运行编号定位材料，返回每个角色的文件数及摘要。

```powershell
pilot-harness business --root . distributed verify-batch-material --task-id $taskId --run-id $runId
```

## 复用单机实测参数

两轮用同一物理节点和同一份权重时，可在容器结算后按启动快照重新核验内容。将本任务的运行编号放在 JSON 的 `run_ids` 数组中，再执行以下命令。节点用登记的 SSH 用户权限顺序读取权重。输出列出每轮证据摘要和实际读取次数，完整文件清单留在本机数据库。相同节点、启动代次和模型快照可以共用一次读取。

同一 Owner 数据目录对每个物理节点同时只允许一次全量权重核查。第二个调用会立即提示已有核查正在运行。待首个调用归档后，用原运行编号查询即可。Owner 进程退出后会自动释放读取锁，设备权限或登记信息在读取期间有变化时，本次结果不予归档。

```powershell
pilot-harness business --root . distributed verify-baseline-weights --task-id $taskId --file $runsFile
```

在单机运行的工作台记录中选择已完成生成、预热和测量的运行编号。将 `run_id` 和本次所需 `duration_seconds` 写入本机 JSON，使用 `baseline-settings` 生成新的运行编号、探针编号和到期时间。命令会核对原容器配方、采样器和请求结果。输出的 `settings` 可直接交给 `rehearsal-material` 预览。新运行需重新核验节点空闲情况与授权。

```powershell
$preview = pilot-harness business --root . distributed baseline-settings --task-id $taskId --file $inputFile | ConvertFrom-Json
[IO.File]::WriteAllText($settingsFile, ($preview.settings | ConvertTo-Json), [Text.UTF8Encoding]::new($false))
pilot-harness business --root . distributed rehearsal-material --task-id $taskId --file $settingsFile
```
