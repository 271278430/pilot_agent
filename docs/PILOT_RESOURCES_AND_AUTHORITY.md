# 服务器、资源与权限

在工作台登记服务器及其连接方式后，先核对主机身份和连接，再只读检查设备、存储与 Docker。凭据以私有引用保存，不写入公开仓库。节点执行目录、资产目录、模型和镜像分别登记；登记完成不代表可执行或已验收。

任务执行前，按实际观测、所有者设置的上限和任务需求审阅设备、CPU、内存、存储与期限。需要审批的操作在冻结方案后由用户批准；授权绑定任务及其范围。设备占用或结果未知时，不能把它当作空闲，也不能自动扩大权限。

在节点权限页可设置单机部署与容量校准的引擎显存比例上限，留空时为 0.60。SGLang 按可用显存计算静态池，并至少留出 2048 MiB 动态空间。vLLM 按整卡容量计算实例预算，再检查当前空闲量。提高上限后，先重新核验节点和执行器，再为实际使用超过 0.60 的方案单独审批。降低上限后按新策略重新观测并拟案。双机角色沿用其冻结配方中的各端比例。

运行完成后，核对任务自有资源、进程、容器和锁的状态。出现断连或未知副作用时，先检查原操作及其身份，再决定是否恢复或清理。

一次性实验可从工作台「模型与镜像 → 智能体登记提案」把新资产或兼容栈登记为实验。实验结束后，先结算准备操作、清理任务自有资源，再回到同一提案退役。若资产引用实验栈，按资产、栈的顺序退役。Owner 可在原提案核对登记摘要和退役回执。远端共享镜像仍按节点原有的保留策略管理。

同一临时资产可以由多个独立部署使用。退役前，Owner 在原提案中逐项核对引用任务及其租约是否已经撤销或到期。CLI 的 `review-retirement` 返回同一清单及 `consumer_review`。将该字段连同原提案编号、摘要和登记版本提交给 `retire-registration`，服务会在退役事务中复查清单。仍在运行的任务、未结算操作和其他受保护引用会阻止退役。

## 从草稿启动正式 PD

在「推理任务 → 多节点链路」选择已保存的草稿，重新预检并审阅。审阅会从站点读取设备和模型状态清单。两端通过时，页面显示当前可批准的范围。模型、镜像、设备、站点身份或配方变化后，需要重新审阅。命令行也可操作同一份任务和摘要。

```powershell
$pilot = '.\.venv\Scripts\pilot-harness.exe'
$task = & $pilot business --root . distributed create --file $planFile | ConvertFrom-Json
$review = & $pilot business --root . distributed review --task-id $task.id | ConvertFrom-Json
if ($review.site_enrollment) {
    $review.site_enrollment.nodes | Select-Object server_id, role, review_digest
} elseif ($review.preflight.ready_for_execution) {
    & $pilot business --root . distributed start --task-id $task.id --review-digest $review.review_digest
}
& $pilot business --root . distributed view --task-id $task.id
```

正式启动经过运行中的本机 Host。连接中断后用 `view` 查原任务，`starting`、`stopping` 或 `unknown` 用 `recover --task-id` 核对和回收，`running` 用 `stop --task-id` 结束。核查任务中的 `evidence`、`site_baselines` 和 `cleanup_receipts`。资源锁在两端均确认恢复后释放。

在草稿点「重新预检」，分别查看 Prefill 和 Decode 的观察清单、控制端准入及待处理原因。如果页面出现「待登记的站点配方」，下载按节点区分的两份 JSON。管理员核对本轮摘要并补齐本站登记后，再次审阅。原草稿的「方案准备状态」保留上次检查的时间和两端结果。

### 站点对接

Host 从各节点现有的 SSH 登记取得路径和主机指纹。从本地 `.local/pd-site.json` 读取服务身份。该文件格式为 `{"schema_version":1,"nodes":{"node-a":{"control_uid":1001,"observer_uid":1002},"node-b":{"control_uid":1001,"observer_uid":1002}}}`。示例数字需换成各节点实际运行控制与观察服务的不同非 root UID。

在「服务器与权限」打开节点，或在 PD 草稿的「方案准备状态」中点「检查 PD 站点服务」。命令行入口为 `pilot-harness business --root . distributed site-check --server-id NODE_ID`。每次点击只检查选定节点，分别显示 SSH、两个 UID 的本地登记和两个套接字的状态。启用的观察模式可用。两端显示「已核对套接字对端身份」后，仍需通过草稿的资产、空卡、配方和租约预检。[诊断实现](../src/pilot_infra/pd_site_check.py)

Linux 上每台节点运行两个进程。控制服务根据站点预先核定的配方，在已登记的 MUSA 设备和 SSH/TCP 中继网络命名空间中创建 SGLang 模型容器。Prefill 端另建路由容器。观察服务读取独立采集的现场材料，复核进程身份，发出固定短答请求，并按物理设备核查 Decode 提交。正式验收还需加载真实模型，核对请求使用的全部 KV 层和额外状态的实际交付，并从工作台或 CLI 跑完一次双机生成与恢复。[节点服务](../src/pilot_infra/pd_site_server.py) · [Docker 后端](../src/pilot_infra/pd_site_docker.py) · [独立观察](../src/pilot_infra/pd_site_observer.py)

| 阶段 | 控制服务 | 观察服务 | Host 保存或核对的材料 |
| --- | --- | --- | --- |
| 审阅 | `admit` 检查当前资产、空卡、中继隔离、租约和本地审批记录 | `inventory` 返回逐 rank 额外状态清单，按需返回两端分组 | 控制端尚未全部准入时返回待登记配方。双端准入后提供正式启动所需的摘要 |
| 启动 | `launch` 按原运行身份提交，拒绝重复或已隔离的提交，到期自动退出 | `baseline` 独立采集两端实验前状态 | 两端基线齐全后，依次写入启动意图并提交 Prefill、Decode |
| 冷启动 | 在原租约内维持两端引擎及路由 | `readiness` 按原容器、模型、GPU 和端口报告启动中、加载中、就绪或失败 | 周期性复核两端和路由。全部就绪后保存运行快照，随后发出唯一的生成探针 |
| 验收 | 维持已批准的服务 | `probe` 发出一次短答请求。两端的 `collect` 各自核对路由、rank 进程、序号和最终发送计数，Prefill 保留逐块观测，Decode 核查输出提交。 | Host 先归档 Decode，再保存 Prefill 诊断。辅助缓冲区的 TCP 对账独立于完整 KV 验收。 |
| 退出 | Host 先对两端分别执行 `fence`、`settle`，核对原运行的容器回收 | `close_observation` 关闭本次观察窗口，随后 `restoration` 根据独立样本复核现场 | 两端恢复证据齐全后释放 Host 资源锁。缺失节点恢复连通后可用 `recover` 继续核对 |

### 核验站点已分配的 RDMA 网络

站点已在两端分配 Linux 命名网络空间和 SR-IOV VF 时，Owner 可在各节点的「PD 站点服务身份登记」中展开「站点 RDMA 绑定」。填写该空间的名称 `name`、启动代次 `boot_id`、挂载设备号 `device` 与 `inode`，以及各 HCA 的 VF PCI 地址与物理端口，例如 `"hcas":{"mlx5_0":{"pci":"0000:41:01.0","port":1}}`。设备号与 inode 取自 `stat -Lc '%d %i' /run/netns/名称`，启动代次取自 `/proc/sys/kernel/random/boot_id`。保存后可读回同一绑定，清空并选择「移除 RDMA 绑定」可保留两个服务 UID。CLI 的 `distributed site-save --file CHANGE` 接受同一 `rdma_namespace` 对象。后续现场核验需要既有 SSH 账户能够进入该空间读取状态。

在 RDMA 草稿中运行站点核验，或执行 `pilot-harness business --root . distributed probe-rdma-site --task-id ID`。固定程序从两端读取命名空间身份、内核 RDMA 的 exclusive 模式、SR-IOV 的 PF/VF 双向关系、HCA 端口与 GID、uverbs 字符设备号，以及查询对端地址时所选的路由。当前路由核对覆盖 IPv4 RoCE v2 直连。每个角色分别显示四组检查，路由检查列出每张 VF 的 HCA 名、端口和观测结果。最近一批原件保存在该任务的本机数据库中。`distributed rdma-record --task-id ID` 离线核对采集时对应的身份、原件摘要和结论。[站点诊断](../src/pilot_infra/rdma_site.py)

站点管理员可用同一个导出的运行包核查站点已分配的容器和设备。在控制端状态目录的 `rdma-approved/TASK_ID.json` 登记任务编号、方案摘要、角色、Docker daemon ID、容器及镜像 ID、原容器启动时间、网络命名空间，以及按 HCA 指定的 uverbs 设备名和主次设备号。该文件由 root 所有。运行时使用实际的任务编号和摘要。

```sh
python3 -I -S -B "$SITE_RUNTIME" check-rdma-holder --state-dir "$CONTROL_STATE" --task-id "$TASK_ID" --plan-digest "$PLAN_DIGEST"
```

该命令先核对原容器与命名空间，并检查同一 Docker daemon 上其他容器对该命名空间的使用，再核对每张 VF 的字符设备。最后重读原代次。输出列出首个缺项，全部通过时附容器运行身份及登记摘要。该检查只读，可在同一任务中重复执行。[站点容器核查](../src/pilot_infra/pd_site_rdma_holder.py)

正式 RDMA 模型运行使用两台 MUSA 节点、每台一个已分配的 VF、等宽 TP，支持纯 KV 以及 KV 加 Mamba 状态的配方。两端站点分别完成以下登记。

1. 在观察端本次计划的 `inventory/PLAN_DIGEST-ROLE.json` 结果中加入 `rdma_model`。其 `holder_profile_sha256` 取本站持有者核验返回的配方摘要，`native_elf_sha256` 取固定传输库的内容摘要，`sglang_package` 填写批准镜像内的绝对包路径。需要传送 Mamba 状态时，把导出清单的 `application_capture.decode_source_sha256` 登记为 Decode 端 `rdma_model.decode_source_sha256`。审批绑定这份采集源码，接收端按本次请求的实际状态槽核对注册范围。
2. Owner 重新审阅。在两端准入前可分别下载 `purpose=rdma_model_deployment` 配方。管理员核对模型和镜像、捕获通道、设备和限额，设置本站 `expires_at` 为 Unix 秒时间戳。控制端只在批准期限覆盖任务租约时接受模型启动。此前资格容器的审批仅用于资格实验。
3. 启动前的观察登记沿用相同 `rdma_model` 和 `native_elf_sha256`。Prefill 另填 `rdma_sender_vf`，Decode 填 `rdma_receiver_vf`，均含本站命名空间和按 HCA 登记的 verbs 设备。运行时两端观察登记引用同一份 Host 审阅范围。控制端与观察端分别核对模型容器的初始进程代次，随后逐 rank 核对实际传输库、请求页、收发队列及 Decode 提交。
4. 在原任务停止、恢复并核对双方回执。站点控制只回收本次模型组件，并复核原命名空间持有者。两端未结算时，主机保留资源锁。[受管模型](../src/pilot_infra/pd_site_rdma_model.py) · [站点生命周期](../tests/test_pd_host_lifecycle.py)

### 安装控制与观察服务

在 Owner 电脑从项目根目录导出运行包。目标文件须尚未存在。导出回执包含包和各源码文件的 SHA-256。管理员将同一包分发到两台 Linux 节点，核对摘要，以 Python 3.10 或更高版本运行。包内只含节点程序和清单。

```powershell
& $pilot business --root . distributed export-site-runtime --output .local\pd-site.pyz
```

每台节点分配三个身份。SSH 中继用户负责连套接字，控制账户管理获批的 Docker 任务，观察账户持有自己的采集目录。控制与观察账户须为不同的非 root UID。管理员按下表预置目录与访问权限。

| 位置 | 所有者及访问 |
| --- | --- |
| `/run/pilot-pd` | root 所有，禁止组和其他用户写入。系统重启后在服务启动前重建运行目录。 |
| `/run/pilot-pd/{control,observer}` | 各自服务 UID 所有，禁止组和其他用户写入。为中继用户提供目录遍历权限，并通过继承组或进程主组使中继用户可连接服务创建的 `0660` 套接字。 |
| 两个持久化状态目录 | 各自服务 UID 独有的 `0700` 目录。数据库、身份标记和本地登记随服务重启保留。 |
| 已登记的执行目录和 Docker | 控制账户须能读执行器登记、操作受管 GPU 锁、访问已核定的本机 Docker 接口。直接访问具有宿主机管理能力的 Docker 守护进程属于站点管理权限，授予该能力前需按本站信任边界部署。 |

在各自的服务账户下分别启动。下例的 `$SITE_RUNTIME` 是已核对的包路径，`$RELAY_UID` 是本站 SSH 中继的数字 UID。两行分别由各自的服务管理器运行。首次初始化时附加 `--initialize`，以后使用原状态目录启动。

```sh
python3 -I "$SITE_RUNTIME" --role control --state-dir "$CONTROL_STATE" --client-uid "$RELAY_UID" --initialize
python3 -I "$SITE_RUNTIME" --role observer --state-dir "$OBSERVER_STATE" --client-uid "$RELAY_UID" --initialize --await-baseline
```

两个服务只监听各自目录下的 `agent.sock`，双向核验内核报告的对端 UID。节点控制器在调用 Docker 前保存启动意图，同一轮启动回执丢失后按原运行编号隔离并核查。租约到期时，运行中的控制服务会主动回收，再次启动后继续检查未结算记录。容器内的租约监督进程另行约束存活时间。[协议与套接字](../src/pilot_infra/pd_site_protocol.py) · [节点控制日志](../src/pilot_infra/pd_site_control.py)

### systemd 站点安装

在每台节点分别使用该站点分配的三个数字 UID。控制与观察服务使用不同的非 root 账户。管理员先用 Host 导出的 SHA-256 核验运行包，再生成供本站审阅的安装文件。输出 ZIP 包含该版本的运行包、校验文件和 systemd 单元。

```sh
python3 -I -S -B "$SITE_RUNTIME" service-config --control-uid "$CONTROL_UID" --observer-uid "$OBSERVER_UID" --relay-uid "$RELAY_UID" --sha256 "$SITE_SHA256" --output "$NEW_ZIP"
```

管理员核对 ZIP 的内容和摘要，将其中的文件按归档路径安装到 `/usr/local/lib/pilot-pd` 和 `/etc/systemd/system`，由 root 所有。首次安装执行以下步骤。

```sh
systemctl daemon-reload
systemctl start pilot-pd-control-initialize.service pilot-pd-observer-initialize.service
systemctl enable --now pilot-pd-control.service pilot-pd-observer.service
```

常规启动沿用 `/var/lib/pilot-pd/control/state` 和 `/var/lib/pilot-pd/observer/state` 中的原记录。用以下两条命令分别核查目录和实时身份。第二条由登记的 SSH 中继账户执行，两端均通过后把返回的 `control_uid` 和 `observer_uid` 交给 Owner，在资源页保存并重新预检草稿。站点服务可跨多个任务复用，单个实验结束时按原任务归还其容器和租约。

```sh
python3 -I -S -B "$SITE_RUNTIME" service-layout --check --control-uid "$CONTROL_UID" --observer-uid "$OBSERVER_UID" --relay-uid "$RELAY_UID"
python3 -I -S -B "$SITE_RUNTIME" service-handoff --control-uid "$CONTROL_UID" --observer-uid "$OBSERVER_UID" --relay-uid "$RELAY_UID"
```

### 登记现场配方

若控制账户读不到 DMI 硬件 UUID，请让节点管理员在当前开机周期从已核对的运行包导出物理节点证明。以 root 执行第一条命令，将输出通过本站配置管理工具原子安装到 `$CONTROL_STATE/node-attestation.json`，所有者为 root，所属组为控制账户的专用组，权限为 `0440`。重启节点后重新采集。控制账户会核对当前 machine-id 摘要、内核 boot ID 和原执行器登记的完整物理节点摘要。能够直接读取有效硬件 UUID 的控制账户会现场计算完整身份。

```sh
python3 -I -S -B "$SITE_RUNTIME" attest-node
```

1. 确认本站执行器、镜像和 SSH/TCP 数据通道的管理账户。每个任务需要独享的网络命名空间。Pilot 可使用下方命令创建和回收承载该空间的 CPU 容器；若站点已为本任务专门预置符合协议的中继容器，管理员可登记其冻结身份。
2. 观察端先发布当前模型、镜像和实际设备的清单。Owner 执行 `distributed review`，在 `preflight.site_checks` 逐端核对观察清单和准入结果。有配方待安装时，`site_enrollment.nodes` 提供两端待登记对象。每个对象带有角色、任务、执行器代次、审阅摘要、完整计划、实际命令和模型路径。原会话也可用 `distributed_inspect` 读回最近一次草稿审阅。
3. 管理员取与本站匹配的对象，核对并补齐下表的现场字段，以 UTF-8 JSON 保存到控制账户私有的 `docker-approved/TASK_ID.json`。同名登记变更时原子替换文件，沿用审批时核定的计划。Owner 再次执行原任务的 `review`，两端都确认后才能按本次返回的 `review_digest` 提交 `start`。

| 现场字段 | 从哪里取得 |
| --- | --- |
| `daemon_id`、`executor_root` | 本机 Docker 守护进程 ID、当前受管执行器的绝对根目录。 |
| `model_tree_digest` | 在已核准的模型目录运行下方命令。先将返回的 `model_digest` 与 Owner 提供的内容摘要比对，再登记本机文件树摘要。 |
| `relay_container_id`、`relay_image_digest`、`relay_command_digest` | 本站任务中继的完整容器 ID、镜像 ID，以及租约监督程序所启动的实际命令参数向量摘要。 |
| `device_templates`、`shared_devices`、`pid_limit` | 现场核过的逐卡设备路径模板、共享 MUSA 设备路径和任务容器 PID 上限。 |
| `capture` | 需要加载观测候选时填写独立通道根目录 `root`、观察账户 UID `observer_uid` 和生产者组 `writer_gid`。两端各自的根目录和组必须与本站观察配置相同。 |

```sh
python3 -I -S -B "$SITE_RUNTIME" fingerprint-model --model-path "$MODEL_DIR" --max-bytes "$BYTE_BUDGET"
```

首次使用 Pilot 创建网络命名空间时，管理员先将第 3 步的任务登记安装为 root 所有、控制账户可读，填入 `daemon_id`、`executor_root` 和 `pid_limit`，暂时省略三个 `relay_*` 字段。在控制账户下执行下方第一条命令。`$RELAY_DEADLINE` 是绝对 Unix 秒数，须覆盖当前任务的完整计划时长和准备时间，上限为距当前 24 小时。命令使用已登记镜像，在只含回环接口的独立网络命名空间启动固定的 CPU 等待进程，并返回容器 ID、镜像 ID 和命令摘要，将三项写回原任务登记即可继续准入。跨机 SSH 转发仍须单独建立并认证。

```sh
python3 -I -S -B "$SITE_RUNTIME" prepare-relay --state-dir "$CONTROL_STATE" --task-id "$TASK_ID" --deadline "$RELAY_DEADLINE"
python3 -I -S -B "$SITE_RUNTIME" retire-relay --state-dir "$CONTROL_STATE" --task-id "$TASK_ID"
```

两条命令分别用于实验准备和实验结束。准备回执丢失时，以同一任务和期限重试，控制账户会核对本地持久记录、唯一标签和 Docker 完整 ID。模型容器与转发方结算后再执行第二条命令。仍有容器引用原网络命名空间时，回收会报告依赖；依赖移除后可重试。已回收的任务保留原记录，下一轮使用新的任务编号。

准入和启动都会重查物理卡、既有锁、模型文件树和中继。容器按完整镜像 ID 在本机创建，模型目录只读挂载。控制器按原运行标签和完整容器 ID 回收容器、逐一核对 GPU 锁，回执未知时保留核查记录。当前 Docker 配方适用 Linux、MUSA 和 SSH/TCP 的 SGLang PD。RDMA、其他设备后端及需要额外引擎配置文件的配方须另行接入。[配方与资源核验](../src/pilot_infra/pd_site_docker.py)

### 验证 Docker 隔离与租约

2026-12-08 在两台 S5000 分别使用本机缓存镜像，按以下顺序核验了 Docker 29.1.3。每台均创建两个临时 CPU 容器，未分配 GPU 或加载模型。

| 现场步骤 | 验收依据 |
| --- | --- |
| 记录原资源 | 保存既有容器完整 ID、映像、状态、启动和退出时间、PID、重启次数，以及镜像、网络和卷清单。 |
| 检查物理节点身份 | 两机的非 root 账户均无法读到完整 DMI 身份。使用 root 采集的本次开机证明后，非 root 进程成功匹配原执行器登记，两机均拒绝错误的预期摘要。 |
| 创建临时中继容器 | 使用唯一任务标签、固定缓存镜像、`--pull never`、`--network none`、非 root 用户、只读根文件系统、资源上限和 PID 1 绝对租约。控制后端按完整 ID 核验中继，替换任务编号后准入失败。 |
| 加入原网络命名空间 | 用正式后端的路由容器配置创建 CPU 子进程容器。启动前检查实际 Docker 配置、CPU/内存/PID 限额和设备映射，再用原容器完整 ID 启动。 |
| 等待租约和复核现场 | 子容器、中继容器均因自己的租约到期退出并由 Docker 自动删除。按完整 ID、任务标签和原资源清单核对，两机既有容器、镜像、网络和卷均与实验前一致，临时证明目录已删除。 |

随后在两台机器分别从同一份 Host 导出的运行包复测管理命令。非 root 控制进程在 Python 3.10 下执行 `prepare-relay`，重复提交返回原容器完整 ID。`retire-relay` 两次确认回收后，使用原任务再次准备会被拒绝。现场复核涵盖两端原容器、镜像、网络、卷和临时任务目录。

双端站点均已准入、模型尚未启动时，Owner 可从运行中的 Pilot Web 对应的 CLI 执行固定 CPU 数据通路测试。

```sh
pilot-harness business --root . distributed probe-site-lane --task-id TASK_ID
```

两台 S5000 已从隔离验收工作区的真实 Owner CLI 完成这一操作。Prefill 在专属容器的回环 TCP 会话发出 4096 字节，经已登记的 SSH 和 Owner 到达 Decode 容器。Decode 在收到请求后生成响应，原 Prefill 会话收到 4096 字节。两方向 SHA-256 均与发送端相符。任务的 `last_carrier_probe` 保存参与方、字节数和摘要。使用了临时 CPU 测试资产，GPU 仅作准入时的设备与空闲核对；事后复核两端临时容器、进程、目录以及现场资源清单。[站点端](../src/pilot_infra/pd_site_lane.py) · [Owner 端](../src/pilot_infra/pd_site_lane_host.py)

这轮实机验证覆盖节点身份、Docker 隔离、到期退出与现场恢复。正式跨机传输仍需在启动阶段接通专用的双端 SSH 通道，为模型实际开放的各 rank 端口绑定原容器身份，并在首次生成时关联 Prefill、Decode 的同一请求。试跑流程已提供分离控制与数据通道的端口规则、有界流控，以及模型监听端口的双端复核，正式站点可复用这些组件。[通道规则](../src/pilot_infra/pd_lanes.py) · [有界流控](../src/pilot_infra/pd_relay.py) · [双端端口核对](../src/pilot_infra/pd_model_peer_admission.py)

### 接入独立观测

观察服务的样本来自现场采集器。清单存于 `inventory/PLAN_DIGEST-ROLE.json`，就绪样本存于 `enrollments/RUN_ID.readiness.json`，退出后的原件和资源清单分别存于 `RUN_ID.after` 和 `RUN_ID.after.json`。样本绑定运行范围、内核启动标识、观测时间和有效期。恢复时需实际检查容器、进程、监听端口、工作目录和租约。工作目录检查应包含该运行对模型容器开放的采集通道，尤其在观察进程被强制终止后，核对仍然存在的目录和套接字。[样本结构](../tests/test_pd_site_observer.py)

关闭通知使用原运行身份和空请求体。观察端收回本次捕获窗口后持久记录 `observation_closed` 事件。重复通知保留首次关闭时间。现场采集器在此事件之后采集恢复样本，标记为更早时间的样本会被拒收。若观察服务暂时离线，Host 已先尝试回收两端容器，任务保留待核查状态。通信恢复后重试 `recover`，不会再次发送生成探针。更新现有站点时，先在空闲窗口将两台节点的观察服务升级为支持 `close_observation` 的版本，再更新 Host。旧观察服务无法响应新通知时，Host 将保留资源锁并等待同一运行的独立复核。[关闭与恢复回归](../tests/test_pd_host_lifecycle.py)

Host 分配运行编号、探针编号和租约后，现场采集器通过 `pending-baselines` 读取本次待采样范围。启动前独立采集现场，将原件存为 `enrollments/RUN_ID.baseline`，把原范围、探针编号、模型、租约、系统启动标识、站点网络命名空间及原件摘要存入同目录的 `RUN_ID.before.json`，Prefill 另含路由端口。不等宽 SSH/TCP 配方的两个角色各自保存 Host 请求中的 `head_slice_sources`。TP4→TP2 的来源编号配方还要求在启动前与路由登记文件中原样保存 `pd_aux_protocol`。观察服务会在启动采集时比对角色进程实际加载的源码，读回封存记录时再次比对。观察账户调用 `capture-baseline --task-id TASK_ID --run-id RUN_ID` 后，等待中的 Host 请求才能取得原摘要。路由就绪后用 `RUN_ID.json` 补入实际容器、进程与网络命名空间，再调用 `register`。用 `python3 -I -S -B "$SITE_RUNTIME" observer-store --state-dir "$OBSERVER_STATE"` 加以上子命令。[站点登记示例](../tests/test_pd_site_observer_store.py)

两个观察端分别在 `prefill-channel.json` 和 `decode-channel.json` 登记 `writer_gid` 及独立绝对路径 `channel_root`。容器将通道目录只读挂到 `/run/pilot-pd-evidence`，路由和八个 rank 各有单独可写的 16 字节计数文件。实际使用的每个生产者须与登记的 PID、UID 匹配。封存时逐个核对发送次数、连续序号、丢包和忙碌标记。两台 S5000 的普通账户 CPU 实验均拒绝了尾包投递失败、尾包投至其他套接字，以及同一 rank 的两个线程争用发送槽。[Linux 现场回归](../tests/pd_prefill_cpu_scenario.py)

Prefill 将 HTTP 标记、bootstrap room 及各 rank 实际引擎请求编号关联至逐块 KV、额外状态和辅助传输。`components.engine.capture.review_scope` 可以提供完整 Host 审阅范围，观察端按原摘要匹配逐 rank 模型状态清单。站点私有目录 `captures/RUN_ID/diagnostic.json` 留存原诊断。Owner 在原任务的 `site_collection` 可检查双端回执。两端按相同请求标记和唯一 bootstrap room 关联。各后端可分配自己的引擎请求编号，同一后端的各 rank 必须一致。`auxiliary_tcp` 逐 rank 比对发送调用成功后的记录与对端复制函数返回后的记录。缓冲区索引、槽号、数量、字节长度和有效载荷 SHA-256 全部一致才记录 `matched`。缺少完整 KV 和模型状态证据时，任务保留诊断并进入恢复。[站点采集](../src/pilot_infra/pd_site_prefill_capture.py) · [双端对账](../src/pilot_infra/pd_site_collection.py)

在 Prefill 的直接 KV 路径，站点将每个分块实际提交给 Mooncake 的源地址、目标地址和长度，与源端 KV 登记、目标端公布的 KV 指针、层编号及双方请求的有序页映射逐项比对。该检查在原进程内完成，回执只保留映射核对结果及传输计数。判断接收模型是否注册了全部必需层，还需核对其独立模型清单和本轮提交证据。[KV 传输核对](../src/pilot_infra/pd_site_prefill.py)

Prefill 在采集完成后将诊断摘要和物理 GPU 顺序写入同一私有目录的 `diagnostic-seal.json`。通信中断后，原探针已完成、原租约有效且运行仍处于活动状态时，站点可按原请求标记只读取回诊断。读取时重新核对本次系统启动、现场就绪样本、引擎代次、设备顺序及诊断摘要。此操作沿用原取样窗口和原 HTTP 请求。封存缺失、内容变更或运行已经隔离时，站点返回未确认。[封存与回读](../src/pilot_infra/pd_site_observer.py)

Prefill 的 HTTP 探针要求观察进程已位于原路由的网络命名空间。现场应将负责本次请求的观察进程接入已核验的专属中继命名空间，并提供核对路由进程所需的只读可见性。仅在宿主默认网络启动观察进程时，命名空间核对会在发送请求前失败。探针启动后向冻结端口发一次短答，发送正文前从 Linux TCP 表找到已建立连接的服务端 inode，再从登记的路由进程打开的文件描述符确认归属。申请已落盘后遇到断连或超时，可通过 `record` 核对结果。[进程与连接归属](../src/pilot_infra/pd_site_runtime.py)

### 导出现场观测候选

准备一份与受支持版本完全一致的 SGLang 源码副本，`--source-root` 指向含 `srt` 的 Python 包目录。从仓库根运行以下命令，输出文件名须尚未使用。

```powershell
.\.venv\Scripts\pilot-harness.exe business --root . distributed export-site-candidates --source-root $sglangPackage --output .local\pd-site-candidates.zip
```

使用 TP4→TP2 来源编号配方时，给导出命令追加 `--aux-protocol source_rank_v1`。两端使用同一份新包，在草稿中选择按来源核验，并各自完成站点登记。旧配方继续使用原包。

双组 Attention DP 的固定网关配方使用 SGLang 0.5.17 的已登记源码，导出时追加 `--dp-protocol attention_dp2_gateway_v1`。两端各核对角色所需的 17 份原件，每端只读挂载其中 4 个修改件。归档内包含两个角色共 8 个修改件、两份完整角色原件清单以及固定上游 wheel 的 SHA-256。`attention_dp2_tcp_v1` 导出供诊断回放，节点只接受带正式网关协议和对应摘要的安装包。[双组角色安装回归](../tests/test_pd_site_gateway_enrollment.py)

ZIP 的 `manifest.json` 列出每个角色的原件、候选摘要和观测范围。Prefill 候选记录 Mooncake 直传 KV、末块各状态和辅助批次的字节与同步返回码。Mamba 路径另查张量数量、长度及层映射。CPU 回放中，两个登记张量只发送一个时，传输函数仍可能返回成功，诊断会标记覆盖不足。TCP 辅助路径在发送调用返回后记录每个缓冲区的长度和摘要。Decode 的基础候选记录引擎请求与输出提交，具备固定 Mooncake 接收器及编解码器的候选还记录目标缓冲区写入。两者均须由现场观察端核对载入的源码和设备映射，完整模型验收还需取得每个必需 KV 层和状态的交付证据。[候选导出](../src/pilot_infra/pd_site_candidates.py) · [Prefill 诊断](../src/pilot_infra/pd_site_prefill.py) · [Decode 接收端](../src/pilot_infra/pd_site_aux.py)

### 在节点安装观测候选

镜像在准备时若使用了离线 Python 依赖，Owner 审阅配方会绑定该节点已核验的基础镜像、来源容器、包清单摘要、条目和磁盘额度。已有内容按清单核验后复用。缓存已清理时，控制服务账户可从该任务的原审批恢复缓存，`$PREPARE_DEADLINE` 为本次准备的绝对 Unix 到期秒。控制器从来源容器的文件系统只读复制所列依赖，逐文件核对内容，随后从注册缓存只读挂载到任务容器的 `/pilot-packages`。依赖内容或镜像已变更时，回到资产准备流程重新核验。[离线依赖准备与准入](../src/pilot_infra/pd_site_packages.py)

```sh
python3 -I -S -B "$SITE_RUNTIME" prepare-packages --state-dir "$CONTROL_STATE" --task-id "$TASK_ID" --deadline "$PREPARE_DEADLINE"
```

将导出的 ZIP 和回执中的 `archive_sha256` 交给两端管理员。各节点以 root 执行下列命令，`$CONTROL_STATE` 使用本站控制服务现有的私有目录。

```sh
python3 -I -S -B "$SITE_RUNTIME" install-candidates --state-dir "$CONTROL_STATE" --archive "$CANDIDATE_ZIP" --sha256 "$ARCHIVE_SHA256"
```

等宽单组与头切片归档的安装器核对清单、两个角色的六个候选、上游源码固定摘要，以及 Decode 辅助缓冲区编解码器的原件摘要要求。完整版本原子发布到 `$CONTROL_STATE/docker-candidates/$ARCHIVE_SHA256`。文件归 root 所有，模式为 `0444`。重复安装会复核已发布文件，中途退出后以同一摘要重试即可。控制账户读取原目录时只需能穿越上级目录。[节点安装器](../src/pilot_infra/pd_site_bundle.py)

在对应的本地任务配方中填写 `"candidates": {"archive_sha256": "已核验摘要"}`。启动本站任务的 CPU 中继并登记返回的完整容器 ID 后，使用控制账户执行镜像核对。

```sh
python3 -I -S -B "$SITE_RUNTIME" check-candidates --state-dir "$CONTROL_STATE" --task-id "$TASK_ID"
```

`compatible` 和逐文件结果表明固定镜像中，实际解释器是否能按已审阅的搜索路径定位到原件，以及字节摘要是否一致。镜像需要自定义 Python 搜索目录时，Owner 从已核验兼容栈冻结 `recipe.image_python_path`。等宽单组与头切片配方只向对应引擎只读挂载本站角色的三个候选。解码端还核对原编解码器。进程启动时再次核对导入目标和源码摘要，并隔离镜像中的旧字节码。正式模型请求需由独立观察端记录运行证据。[镜像检查](../src/pilot_infra/pd_site_overlay.py) · [解释器回归](../tests/test_pd_site_overlay.py)

双组固定网关首次登记时，Owner 导出该节点的 `attention_dp_gateway_enrollment` 配方。管理员核对模型和镜像、候选归档和独立采集通道，再按原任务准备 CPU 中继并填入三个 `relay_*` 字段。站点在该中继中准备已审阅的固定代理。Prefill 中继需监听 `127.0.0.3` 的 Decode API 端口，Decode 中继需监听 `127.0.0.2` 的 Prefill bootstrap 端口。以下命令需要代理在宿主机上的 PID，以及事先核对的完整 Linux 命令行字节的 SHA-256（含各参数末尾的 NUL）。执行账户须能读取宿主机上该中继和代理的进程命名空间与文件描述符。

```sh
python3 -I -S -B "$SITE_RUNTIME" check-fixed-gateway --state-dir "$CONTROL_STATE" --task-id "$TASK_ID" --pid "$PROXY_HOST_PID" --cmdline-sha256 "$REVIEWED_CMDLINE_SHA256"
```

管理员将回执中的 `dp_fixed_gateway` 填入本站受保护的节点审批。独立观察端在自己的 `inventory/PLAN_DIGEST-ROLE.json` 中登记顶层字段 `gateway_visibility`，内容取自同站点回执的同名对象，并把 `dp_gateway_profile_sha256` 填入该清单的 `result`。Owner 只需审阅各端的摘要。升级站点组件后，旧清单可重新执行上述只读命令补录。

正式配方在审阅和启动时分别复查两端。独立观察账户与控制配方中的观察 UID 须一致。观察服务以自己的身份读取原中继和固定代理的进程代次、代理命令行、网络命名空间和监听套接字。它从这两个进程中找到以网关 UID 65534 运行的进程，核验能够穿越其 `/proc/PID/root/dev/shm`。进程被换掉或站点策略阻止读取，界面会指出受影响的节点，任务保留为草稿。模型启动后，观察端仍须核验新进程、实际采集套接字和同一请求的跨节点收发记录。[站点登记](../src/pilot_infra/pd_site_gateway_enrollment.py) · [独立观察](../src/pilot_infra/pd_site_gateway_observer.py)

2026-12-08 的双站点 CPU 实验中，登记的两个镜像分别匹配 Prefill 的 3 份原件、Decode 的 4 份原件。两台节点上的另一份缓存镜像均因原件摘要不同被拒绝。两端从原停用容器按固定清单各恢复 123 项离线依赖，在无 GPU 的隔离容器中只读加载依赖和各自的 3 份候选。Prefill 端成功导入路由器。两端导入目标模型类时均报告缺少 `einops`，在双核、4 GiB 配额下，引擎入口导入均超过 65 秒。实验结束后逐台核对了原容器状态、镜像、网络和卷，任务临时目录已回收。

### 从登记镜像取得固定的 SGLang 源码

Owner 从原工作区选择已经封存完整引擎包清单的一次运行和角色。以下命令以只读事务复核原始运行、容器与镜像绑定，重建该次采集的连接器，并校验归档的每一行与节点返回的完整清单摘要。导出文件含原任务、运行、角色、镜像、容器、两种清单摘要以及全部文件的元数据。

```sh
pilot-harness business --root "$OWNER_ROOT" distributed export-source-reference --task-id "$MEASURED_TASK" --run-id "$MEASURED_RUN" --role "$ROLE" --output "$OWNER_EXPORTS"
```

归档清单记录模型进程运行时的引擎。若站点要从原镜像读取采集补丁生效前的源码，在上述命令末尾加 `--source-view image_inputs`。Owner 会在同一只读事务中重建历史补丁，逐一核对聊天入口、Prefill、Decode 和 Mooncake 连接器的输入与运行时摘要，再导出新清单。管理员需登记新回执的摘要。采集器只对五个获批文件中可重建的输入使用原件摘要，记录读取时的实际执行位。其他文件继续按完整运行时清单核对。

管理员核对 Owner 回执的 `reference_sha256`，将同名 JSON 原样复制至 `$CONTROL_STATE/source-inventories/$REFERENCE_SHA256.json`。该目录与清单可由管理员或此任务已登记的独立观察账户持有，控制账户需要穿越目录和读取清单的权限。目录与文件均须禁止组和其他账户写入。在当前任务原有的 `docker-approved/$TASK_ID.json` 内添加以下字段。用镜像内实际包路径、控制账户拥有的 `0700` 输出目录和已复核的回执摘要替换示例值。

```json
"source_qualification": {
  "package": "/opt/example/python/sglang",
  "output_dir": "/srv/example/source-review",
  "purposes": ["cross_dp", "cross_dp_transport", "decode_host_cache"],
  "reference_sha256": "<Owner 导出回执的 SHA-256>"
}
```

当前站点已登记的 SSH/TCP CPU 中继、镜像和角色需与本次审批一致。两种角色均可分别登记 `cross_dp` 与 `cross_dp_transport`。前者读取组注册、控制器与调度源码，后者读取本角色的请求入口、基础连接器、Mooncake 收发、载荷编解码及数据缓冲区映射与完成状态。已有的路由读取授权只覆盖原用途。Decode 还可登记 `decode_host_cache`。控制账户按已登记目的执行命令。

```sh
python3 -I -S -B "$SITE_RUNTIME" qualify-sources --state-dir "$CONTROL_STATE" --task-id "$TASK_ID" --purpose cross_dp
python3 -I -S -B "$SITE_RUNTIME" qualify-sources --state-dir "$CONTROL_STATE" --task-id "$TASK_ID" --purpose cross_dp_transport
python3 -I -S -B "$SITE_RUNTIME" qualify-sources --state-dir "$CONTROL_STATE" --task-id "$TASK_ID" --purpose decode_host_cache
```

站点复算原清单的树摘要与节点回执摘要，从对应角色、镜像的清单中提取五个固定文件的大小、执行位和 SHA-256。文件须为单链接普通文件，每份不超过 1 MiB，合计不超过 1,500,000 字节。站点在读取前后复核原审批、中继容器的进程代次、节点启动代次和完整参考清单。指定本地目录内的 ZIP 包含五份原文与来源记录，同一目的的已有文件会保留。该回执用于源码审阅，`formal_acceptance` 为 `false`。跨组生成和主存缓存加载需各自的运行证据。[Owner 归档导出](../src/pilot_infra/pd_source_reference.py) · [站点资格命令](../src/pilot_infra/pd_site_dp_sources.py)

### 单请求 Decode 主存缓存诊断

Owner 把已取得的五份文件按 SGLang 包内路径放入同一目录，从本地导出诊断包。命令核对每份原文的 SHA-256，并在清单中区分已审阅的 Decode 发布源码与公开的 0.5.16 wheel。两者的调度策略文件不同。

```powershell
.\.venv\Scripts\pilot-harness.exe business --root . distributed export-hicache-diagnostic --source-root $sglangPackage --output .local\decode-hicache-diagnostic.zip
```

在隔离的 Decode 诊断副本中，把 ZIP 的 `sglang/` 文件覆盖到已核对的同版包，再启动新的引擎进程。设置 `PILOT_HICACHE_REQUEST_SHA256` 为目标引擎请求 `rid` 的 UTF-8 字节的 SHA-256，设置 `PILOT_HICACHE_REPORT` 为已有私有目录中的新 `.json` 绝对路径。多进程可在文件名包含字面量 `{pid}`。匹配请求到达时，采集器核对五份已加载模块的路径与文件摘要。输出独占发布，保留已有回执。

诊断适用于单请求、单次分配的 MHA、`direct`、`layer_first`、每页一 token 且未启用 draft 的路径。上限为 64 个前缀 token、128 层及 8 MiB 的源 K/V 内容。回执记录实际传输调用的排序页对、逐层 K/V 的源摘要和目标前后摘要、完成事件及已提交的请求页表。读取目标设备会同步这次测量。内容不符、事件未完成或消费槽被复用会得到 `incomplete`。重新匹配时已驻卡和没有消费者分别记录为 `resident_on_rematch`、`no_consumer`。CPU 复制记录为 `cpu_copy_replay`。设备复制观察使用 `device_copy_observed`，进程异常退出可能来不及输出。现场服务验收仍需原任务的独立观察、真实设备与恢复回执。[采集实现](../src/pilot_infra/pd_hicache_capture.py) · [冻结源码回放](../tests/test_pd_hicache_source_replay.py)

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
