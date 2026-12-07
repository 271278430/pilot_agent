# 服务器、资源与权限

在工作台登记服务器及其连接方式后，先核对主机身份和连接，再只读检查设备、存储与 Docker。凭据以私有引用保存，不写入公开仓库。节点执行目录、资产目录、模型和镜像分别登记；登记完成不代表可执行或已验收。

任务执行前，按实际观测、所有者设置的上限和任务需求审阅设备、CPU、内存、存储与期限。需要审批的操作在冻结方案后由用户批准；授权绑定任务及其范围。设备占用或结果未知时，不能把它当作空闲，也不能自动扩大权限。

运行完成后，核对任务自有资源、进程、容器和锁的状态。出现断连或未知副作用时，先检查原操作及其身份，再决定是否恢复或清理。

## 一次跨机试跑留下什么

| 对象 | 绑定依据 | 实验结束时 |
| --- | --- | --- |
| 节点已有模型和镜像 | 节点身份、模型来源和清单、镜像完整 ID | 模型只读挂载，原容器和共享资产保留。 |
| 下载的模型和镜像 | 审批的来源、固定修订或镜像摘要、节点与字节额度 | 模型逐文件核对大小与摘要，完整后才可复用。后续任务先查节点缓存。 |
| Python wheel | 确切发行版本、Python 和平台标签、官方元数据中的文件大小和 SHA-256 | 按内容保存到 Owner 本地缓存，复用前重新计算 SHA-256；移交目标节点后另行验证运行时兼容性。 |
| 容器和写入目录 | 运行编号、执行根、容器完整 ID、启动代次、GPU/端口保留与租约 | 按原运行复查，分别记录容器消失和宿主专属目录的状态。失败或断线后从同一编号继续核对。 |
| 创建容器前的暂存文件 | 专属目录、节点与启动代次、清单中的文件摘要、文件系统身份 | 回收前核实节点锁、目录内容和占用情况。出现清单外对象时保留现场供复核。 |
| 配置和测量 | 草稿摘要、冻结命令、每个请求的输入和预期输出摘要 | 本地任务历史保留所用配置、生成证据、测量样本和清理结论。Owner 可以逐请求检查。 |
| 节点间数据通道 | 双端物理身份、镜像与角色配方、每轮端点归属审阅、租约 | Owner 逐条准入连接。工作台按同一轮核对双方收发字节、读回、连接关闭和资源回收。 |

其他 MUSA 节点可以从仓库导出同规格的诊断材料。以下命令生成一个新的 ZIP，内含来宾程序、依赖、文件摘要和站点适配器协议。适配器使用目标机器自己的资产、审批和租约，先验证单卡，再验证当前 TP 组的并发写入与接收端读回。

```powershell
.\.venv\Scripts\pilot-harness.exe business --root . distributed export-state-batch --output .local\state-batch.zip
```

如果引擎会给 TP rank 绑核，可在 `rehearsal-layout` 的输入中填写 `"cpu_affinity": "sglang_physical_blocks"`。Pilot 按登记节点实际可用的 CPU 和已识别的引擎算法列出每个 rank 的可用交集。需要更多加载线程或 PID 时，从失败回执核对是哪一项耗尽，再在下一次运行的冻结设置中填写 `loader_threads` 与 `pid_limit`。容器实配须与明确申请的 PID 限额一致。

用 `pilot-harness assets --root . fetch-wheel PACKAGE VERSION --python-tag PYTHON --abi-tag ABI --platform-tag PLATFORM --sha256 SHA256` 获取一份确定的依赖文件。离线场景下，同时提供 `--wheel-file` 和 `--release-metadata`，保留独立核对的 `--sha256`。回执区分 Pilot 从 PyPI 获取与 Owner 导入两种来源。安装、加载原生动态库和使用设备的检查都属于后续的节点任务。

有原生扩展的 wheel 可用 `assets --root . inspect-wheel FILENAME --sha256 SHA256 --member PACKAGE/engine.so --inventory IMAGE.json` 做静态检查。输入 JSON 填写 `image_id` 和 `library_families`，后者按库名列出目标镜像中实际观察到的名称，如 `{"libmusart.so":["libmusart.so.4"]}`。Pilot 重新计算文件摘要，从 ELF 动态表读取 `DT_NEEDED`，列出镜像清单中缺少的名称。带相同 Python 和平台标签的包仍可能需要不同的设备运行库。

TP 草稿中的 `pd_memory_fraction` 会同时进入预检、两端启动命令和容器冻结校验。对于可估算的注意力结构，资源比较会按每卡的权重、KV 头复制和实际空闲显存给出建议。对有额外线性状态的模型，资源审阅会列出需要设备测量的部分。

在已验证的 MUSA 引擎中，`gemv_autotune_max_tokens` 可用于限制冷启动 GEMV 调优的 token 范围。用与目标负载一致的输出校验和热态样本比较效果。对已识别的 Mooncake 源码，可用 `bound_transfer_batches` 生成有界同步传输候选，冻结 `transfer_batch_blocks` 和最终安装文件的 `transfer_source_sha256`。两端在引擎启动前各自核对只读代码。每批保留原始传输条目和顺序，错误会终止该次传输。

### 读取负载结果

在「方案准备状态」中，「下载本次请求诊断」保存该运行的双机诊断，包括已取得的 Prefill 返回、Decode 提交和同次运行的通道对账。「逐请求核查」中可下载所选测量的原始请求摘要、计时、预热样本与校验值。已有运行可以离线复核。

较早的运行可用 `pilot-harness business --root . distributed inspect --task-id 任务编号 --run-id 运行编号` 精确查找。结果包含这次试跑的请求、测量、最新可核对的对照与计时、通道和清理状态。两台服务器恢复后仍可使用同一条命令。

要定位热态首 token 较慢的环节，可用 `distributed attach-workload-timing --task-id 任务编号 --file 观测.json`。输入对象包括 `observation_id` 和 `logs`，其中 `prefill`、`decode` 分别存放两个引擎的结构化事件行数组。Pilot 先复核已结算运行和受管采样，再按请求标记、bootstrap room 和 rank 配对同侧起止时刻。任务保留耗时、覆盖数量和输入摘要，逐请求页面可复核。最慢 rank 与 TTFT 的比例用于选取下一项实验，不能直接推算移除该阶段后的速度。

调整传输批宽会同时改变实际运行的连接器源码。站点适配器在模型容器中采集每个角色的只读引擎文件清单，并绑定容器完整 ID 和配方摘要。Owner 用 `distributed attach-batch-material --task-id 任务编号 --file 材料.json` 归档原始源码与两份清单。Pilot 从原件重建两轮连接器，逐角色检查其他引擎文件、权重、运行依赖、设备、沙箱和采样条件。若发现其他差异，工作台会给出原因。事后补齐材料时，重新打开逐请求报告即可复核同一批测量。

在两组受管测量的单因素对照中，`retest_by_objective` 会按双端数据端口核验用时、首次生成请求用时、热态延迟和吞吐列出建议复测的原运行编号，以及该组较差的指标。每项均以当次真实样本为依据。指标持平时保留两个原值。

要复用一轮已结算的双机模型配方，在 JSON 文件中填写 `{"run_id":"原运行编号","duration_seconds":1800}`，执行 `pilot-harness business --root . distributed paired-settings --task-id 任务编号 --file 输入.json`。结果包含原请求的 HTTP 状态、源配方摘要、下一轮设置和两端预览摘要。失败请求也可作为复现实验的起点。旧运行可先用 `attach-transfer-material` 补入两端原始冻结材料。生成预览不会占卡，实际运行仍需当前授权。

如果模型已成功加载，首次跨机生成依然退出，可在同一份冻结设置中选择 `"baseline_role": "prefill"` 或 `"baseline_role": "decode"`。Owner 的 `rehearsal-material` 只生成所选节点的单机 SGLang 命令，节点适配器预置隔离容器并向 `drive_prepared` 提供该角色的绑定。Pilot 验证实际占卡，直接向容器内模型提交探针，持久化输出和可选的流式测量。用 `rehearsal-status` 查看运行，在「方案准备状态」点「逐请求核查」，也可对 `workload-result` 提供包含 `run_id` 的 JSON。单节点结果用于核实模型、镜像与设备组合的生成能力。

归档后，Owner 可用 `distributed rehearsal-cleanup-plan --task-id TASK_ID --file RUN.json` 审阅实验残留，输入文件只需包含 `run_id`。报告将该次容器、宿主任务目录、挂载和可见进程引用与预置时记录的文件系统身份核对。登记模型和共享环境缓存保持独立身份。目录仍有引用或来源不明时，报告会给出待复核原因。

要比较两轮单机测试，打开候选任务的「方案准备状态」，在该次运行下点「对照另一轮单机运行」，输入基线运行编号。命令行也可向 `distributed workload-result --task-id TASK_ID --file PAIR.json` 提交 `{"run_id":"候选运行编号","baseline_run_id":"基线运行编号"}`。可比较的报告会同时给出引擎就绪时间、热态请求时间和输出吞吐。报告保留基线与候选各自的编号、指标和摘要，缺失证据或同时改动多个条件时会显示原因。

在 SSH/TCP 试跑的冻结设置中填入 `workload_requests`（1 至 8）和 `workload_concurrency`（1 至 4，且在草稿并发上限内），即可让 Pilot 在首次正确生成后，向同一容器发送一次性采集指令。两批使用相同的有序输入和并发，先预热再测量。提交试跑回执后，任务会关联测量和两端运行材料。界面标注数据来自已核验的路由容器。缺省只执行原有的单次生成探针。

在已获授权的路由容器中运行以下采集器。它向本地路由端口发送固定的短请求，输出 JSON。例中的端口和服务名应替换为本次冻结值。

```sh
python3 /code/pd_workload_probe.py --port 31003 --model pilot-pd --requests 4 --concurrency 1 --timeout 90
```

将采集器的 JSON 输出保存为本地 `batch.json`。先用 `record-trial` 记录本次试跑与两端运行依赖清单，再把测量绑定到运行。首次生成和预热后的采样分别记录。关联后可在「推理任务 → 多节点链路 → 查看方案准备状态 → 推理负载实测」核查 HTTP、输出是否匹配、TTFT 和端到端用时。

```sh
pilot-harness business --root . distributed attach-workload --task-id TASK_ID --run-id RUN_ID --phase warm --file batch.json
```

比较第二批时可加 `--baseline-id OBSERVATION_ID`。两批的环境、冷热状态、并发、输入顺序及输出核验必须匹配。跨两次启动比较还需要两端一致的完整模型清单。独立导入的批次标为「Owner 提供的批次对照」；通过管理通道采集、预热成功且只改变一项设置时才标为「单因素实测对比」。引擎未提供最终输出 token 使用量时，输出吞吐留空。少样本的差值供下一轮实验选参，生产结论还需要代表性负载和重复测量。
