window.__ModuleLoader__.load({
  id: '@pilot/infra-domain',
  factory: require => {
    // Only explicitly marked product copy is translated; values from users and services stay untouched.
    let locale
    const T = text => locale && !/^zh(?:-|$)/i.test(locale.getSnapshot().active) ? (window.__pilotEnglish?.[text] ?? text) : text
    const pcpDiagnostics={
      pcp_version_unsupported:'CUDA vLLM 0.10.2 不支持 Prefill 上下文并行',
      pcp_requires_causal_mla:'CUDA vLLM 0.35.0 的 Prefill 上下文并行要求因果 MLA 解码模型。',
      pcp_model_unverified:'模型清单不足以确认此模型适用已核对的 MLA 路径。',
      pcp_multimodal_unsupported:'此 DeepSeek 模型的多模态输入不在已核对的 Prefill 上下文并行范围内。',
      pcp_dense_mla_dcp_unsupported:'CUDA vLLM 0.35.0 的稠密 MLA 不支持同时启用 Prefill 和 Decode 上下文并行。',
      pcp_cli_unverified:'镜像尚未核验 Prefill 上下文并行与 eager worker 的启动参数。',
      pcp_flashmla_recipe_unverified:'在登记配方中选用 FlashMLA，并核验固定镜像的缓存与调度参数。',
      pcp_flashmla_devices_unverified:'需要两张有算力观测的 SM9 系列 CUDA 卡，运行时还会核对 FlashMLA 内核。',
      pcp_rank_memory_insufficient:'可申请卡的逐卡预算无法同时容纳完整权重、MLA 缓存和工作区。',
      pcp_other_layout_unverified:'当前 FlashMLA 采集配方使用两张卡，TP1、PCP2。',
      pcp_mla_capacity_and_capture_unverified:'模型和镜像参数满足已核对的 MLA 静态条件，仍缺 MLA 缓存容量及逐 rank 切分与通信实测。',
      prefill_context_observer_unavailable:'当前没有适配此引擎的逐 rank Prefill 上下文并行采集器。'}
    const tpDiagnostics=[
      [/^GPU (?<gpu>\d+) 的 vLLM 实例预算不足；估算需要约 (?<required>\d+) MiB，预算约 (?<budget>\d+) MiB$/,
        'GPU {gpu} 的 vLLM 实例预算不足；估算需要约 {required} MiB，预算约 {budget} MiB'],
      [/^GPU (?<gpu>\d+) 可用显存不足；需要约 (?<required>\d+) MiB，当前 (?<available>\d+) MiB$/,
        'GPU {gpu} 可用显存不足；需要约 {required} MiB，当前 {available} MiB'],
      [/^(?<arch>[A-Za-z][A-Za-z0-9_]{0,79}) 的 (?<heads>\d+) 个查询头无法均分给 (?<group>\d+) 个 Attention TP rank$/,
        '{arch} 的 {heads} 个查询头无法均分给 {group} 个 Attention TP rank'],
      [/^(?<arch>[A-Za-z][A-Za-z0-9_]{0,79}) 的 (?<heads>\d+) 个 KV 头无法在 (?<group>\d+) 个 Attention TP rank 间均分或复制$/,
        '{arch} 的 {heads} 个 KV 头无法在 {group} 个 Attention TP rank 间均分或复制'],
      [/^(?<arch>[A-Za-z][A-Za-z0-9_]{0,79}) 的 (?<field>linear_num_key_heads|linear_num_value_heads)=(?<heads>\d+) 无法均分给 (?<group>\d+) 个 Attention TP rank$/,
        '{arch} 的 {field}={heads} 无法均分给 {group} 个 Attention TP rank'],
    ]
    const domainDiagnostic = text => {
      if(typeof text!=='string')return text
      if(Object.hasOwn(pcpDiagnostics,text))return T(pcpDiagnostics[text])
      if(/^The live optimization experiment still needs independent confirmation or verified recovery \([a-z_]+\)$/.test(text))
        return T('当前调优实例需通过独立复验或基线恢复测试。请查看原实验的作业证据。')
      if(!locale||/^zh(?:-|$)/i.test(locale.getSnapshot().active))return serviceTestErrors.get(text)??text
      const bound=text.match(/^([a-z_][a-z0-9_]*: )?(数值超出允许范围|长度超出允许范围)( \([<>≥≤] -?\d+(?:\.\d+)?(?:e[+-]?\d+)?\))$/)
      if(bound)return (bound[1]??'')+T(bound[2])+bound[3]
      const staticBudget=text.match(/^([A-Za-z0-9_-]{1,64}: )?GPU (\d+) 的静态显存预算不足；估算需要约 (\d+) MiB，预算约 (\d+) MiB$/)
      if(staticBudget)return (staticBudget[1]??'')+T('GPU {gpu} 的静态显存预算不足；估算需要约 {required} MiB，预算约 {budget} MiB').replace('{gpu}',staticBudget[2]).replace('{required}',staticBudget[3]).replace('{budget}',staticBudget[4])
      const dynamicBudget=text.match(/^([A-Za-z0-9_-]{1,64}: )?GPU (\d+) 的动态显存余量不足；需要至少 2048 MiB$/)
      if(dynamicBudget)return (dynamicBudget[1]??'')+T('GPU {gpu} 的动态显存余量不足；需要至少 2048 MiB').replace('{gpu}',dynamicBudget[2])
      const missingFlags=text.match(/^([A-Za-z0-9_-]{1,64}: )?(镜像SGLang服务缺少方案所需参数：|镜像PD路由器缺少方案所需参数：)((?:--[a-z][a-z0-9-]{0,79})(?:, --[a-z][a-z0-9-]{0,79})*)$/)
      if(missingFlags)return (missingFlags[1]??'')+T(missingFlags[2])+missingFlags[3]
      const missingModules=text.match(/^([A-Za-z0-9_-]{1,64}: )?PD镜像缺少Python模块：([A-Za-z_][A-Za-z0-9_.]{0,79}(?:, [A-Za-z_][A-Za-z0-9_.]{0,79}){0,8})$/)
      if(missingModules)return (missingModules[1]??'')+T('PD镜像缺少Python模块：')+missingModules[2]
      const importFailure=text.match(/^([A-Za-z0-9_-]{1,64}: )?(SGLang 服务运行时导入尚未核验通过|所选模型类导入尚未核验通过)：(.+)$/)
      if(importFailure)return (importFailure[1]??'')+T(importFailure[2])+': '+importFailure[3]
      const prefixed=text.match(/^([A-Za-z0-9_-]{1,64}: )(.*)$/)
      const prefix=prefixed?.[1]??'',message=prefixed?.[2]??text
      const site=message.match(/^PD 站点 (admit|lane_probe|launch|fence|settle|inventory|baseline|readiness|probe|read_probe|collect|read_collection|close_observation|restoration) (超时，须按原运行核查|未取得可信回执，须按原运行核查|回执已过期)$/)
      if(site)return prefix+T('PD 站点 {action} '+site[2]).replace('{action}',site[1])
      const cold=message.match(/^PD (prefill|decode) (engine|router) 冷启动失败$/)
      if(cold)return prefix+T('PD {role} {component} 冷启动失败').replace('{role}',cold[1]).replace('{component}',cold[2])
      for(const [pattern,template] of tpDiagnostics){
        const match=pattern.exec(message)
        if(match)return prefix+T(template).replace(/\{(\w+)\}/g,(_,key)=>match.groups[key])
      }
      return prefix+T(message)
    }
    const serviceTestErrors=new Map([
      ['Invalid RDMA namespace registration','请核对命名空间名称、启动 UUID、设备号、inode 和 HCA 数量。'],
      ['Invalid RDMA VF registration','请核对各 HCA 的名称、唯一 VF PCI 地址和端口。'],
      ['A current two-site review of an unstarted online standby is required','请重新审阅尚未启动的双机备用草稿。'],
      ['The reviewed standby changed','备用拓扑已变化，请重新核对。'],
      ['The standby review changed','备用拓扑已变化，请重新核对。'],
      ['The approval differs from the existing standby','备用拓扑已变化，请重新核对。'],
      ['Both reviewed standby sites must serve matching immutable model weights','请核对两端审阅的模型权重。'],
      ['Ray standby requires both reviewed CUDA ranks and an approved online protocol','请核对两个 CUDA rank 和已审阅的 Ray 在线请求协议。'],
      ['The reviewed standby devices or ports are occupied','备用拓扑的设备或端口已被占用。'],
      ['The standby and service must belong to the selected Session','请从备用拓扑和服务所属的会话操作。'],
      ['The service revision, model or spare capacity no longer matches the standby','服务版本、模型或剩余容量与备用拓扑不匹配。'],
      ['Online Ray requires the accepted and unexpired reviewed two-node CUDA deployment','请选择已通过验收且租约有效的双机 CUDA 运行。'],
      ['Online Ray requires matching immutable weights and both reviewed rank identities','请核对双机 Ray 权重以及两个 rank 的身份。'],
      ['Replicas must use the same input protocol for serving and canary comparisons','基线与候选须使用相同的推理输入协议。'],
      ['Current service requires a frozen deployment candidate','当前服务需要已冻结的部署候选。'],
      ['Current service differs from the reviewed launch','当前服务与已审阅的启动作业不符，请刷新任务。'],
      ['Current service requires a paused task with a valid deadline','验收需要已暂停且仍在时限内的任务。'],
      ['Existing job must settle before testing the current service','请等现有作业结算后再验收当前服务。'],
      ['Original deployment no longer owns all approved devices','原部署已失去部分设备的占用，请核对资源。'],
      ['Wait for the active operation or return control to the agent before editing','请等待现有作业结算或将任务交还 Agent，再修改适配器。'],
      ['Testing the current service requires its authenticated root Owner','请从原部署的所有者会话发起验收。'],
      ['A task operation is still being settled','请等待当前任务操作结算。'],
      ['Select a measured layout comparison to save','请选择已完成实测的布局比较。'],
      ['Layout comparison changed; compare the current selection again','部署条件或比较结论已变更，请重新比较。'],
      ['Layout comparison evidence changed','比较使用的验收原件已变更，请重新比较。'],
      ['Select a saved layout decision','请选择已保存的比较结论。'],
      ['Unknown layout decision','未找到该比较结论。'],
      ['Saved layout decision changed','已保存的比较结论未通过校验。'],
      ['Select the owning Pilot task Session','请选择任务所属的对话。'],
      ['Service changes require an idle reviewed Pilot root Session','服务变更要求所属的主对话处于空闲状态，并开启审阅执行。'],
      ['PD deployment belongs to another session','此 PD 部署属于其他对话。'],
      ['Online PD service belongs to another session','此 PD 在线服务属于其他对话。'],
      ['Use the global Owner service workbench','请从全局 Owner 服务工作台选择部署。'],
      ['Review the original tasks for all selected services before comparing','请先审阅所选服务各自的原任务。'],
      ['Unknown online comparison','未找到该在线对照记录。'],
      ['Online comparison task scope changed','对照涉及的任务范围已变化，请刷新所选服务。'],
      ['Select distinct services for each topology','各拓扑须选择不同的服务。'],
      ['Select both the Ray service and its revision','请选择 Ray 服务和对应版本。'],
      ['Comparison ID already used for different inputs','该对照编号已用于其他输入。'],
      ['Select current ready chat baselines of the requested topologies within their limits','请刷新并选择就绪基线，核对输入字节数与输出 token 上限。'],
      ['Enter one GPU hourly rate for each allocated node','请为每个已分配的节点填写每卡每小时单价。'],
      ['GPU pricing requires a lifecycle exposure window','估算费用前，请填写整项预留与归还允许的时间差。'],
      ['The accepted chat generation settings differ','两边已验收的聊天生成设置不同。'],
      ['The accepted model manifests differ','两边已验收的模型清单不同。'],
      ['The comparison timing host could not be verified','无法核验本次业务计时的 Host 身份。'],
      ['Select a completed comparison with the same services, workload and first-content target','请选择服务版本、负载和首段目标均相同的已完成对照。'],
      ['The first-content target exceeds the request timeout','首段内容目标须为正整数，且不能超过单个请求时限。'],
      ['The selected online service changed','所选在线服务已变化，请刷新后重选。'],
      ['Advance the next online comparison step','请读取原对照回执并从下一步继续。'],
      ['Unknown online comparison operation','无法识别该在线对照操作。'],
      ['The PD baseline or service revision changed','PD 基线或服务版本已变化。'],
      ['The selected deployment no longer matches the PD baseline','所选部署已不符合该 PD 基线。'],
      ['The selected deployment changed after acceptance','所选部署在验收后已变化。'],
      ['Online PD requires an explicitly approved, accepted and unexpired running deployment','原 PD 运行须已批准在线请求、通过验收且仍在租约内。'],
      ['Online PD requires matching MUSA groups and immutable model weights','两端须使用等宽 MUSA 卡组和相同的已核验模型。'],
      ['Original PD deployment is unavailable','原 PD 部署已不可用。'],
      ['PD generation, acceptance, lease or device reservations changed','原 PD 运行、验收结果、租约或设备预留已变化。'],
      ['The registered PD site does not support online inference','登记的 PD 站点尚不支持在线推理。'],
      ['Original PD site permission or resource grant changed','原 PD 站点的权限或资源授权已变化。'],
      ['The accepted PD generation changed','已验收的 PD 运行已变化。'],
      ['Cannot retire a different PD generation','只能退役原来绑定的 PD 运行。'],
      ['Pilot root Session required','请选择任务所属的对话。'],
    ])
    const localizedMap = entries => new Proxy(entries, { get: (target, key) => typeof target[key] === 'string' ? T(target[key]) : target[key] })
    const useLocale = () => { if (locale) React.useSyncExternalStore(listener => locale.subscribe(listener), () => locale.getSnapshot().active, () => 'zh') }

    const React = require('react'), h = React.createElement
    const { useState, useEffect, useRef, useSyncExternalStore } = React
    const ID = '@pilot/infra-domain'
    const inject = ['slots', 'sidebarRightTabs', 'sidebarRight', 'connection', 'uiWorkspace', 'layout', 'uiConversation', 'sessions', 'workspaces', 'locale']
    const kinds = localizedMap({ deploy_verify: '部署并验证', diagnose_repair: '诊断并修复', compare: '回归比较', test: '质量与性能实验' })
    const planTitle=plan=>plan.kind==='capacity_calibration'&&plan.title==='Hybrid attention capacity calibration'?T('混合注意力容量校准'):
      plan.kind==='deploy_verify'&&plan.title==='Calibrated inference trial'?T('校准后的推理试跑'):
      plan.kind==='deploy_verify'&&plan.title==='Inference baseline'?T('单机推理基线'):plan.title
    const planGoal=plan=>plan.kind==='deploy_verify'&&plan.goal==='Measure quality, latency and throughput at the calibrated load.'
      ?T('用校准时的负载测量服务质量、延迟和吞吐。'):plan.kind==='deploy_verify'&&plan.goal==='Measure quality, latency and throughput at the selected load.'
      ?T('按所选负载测量推理质量、延迟和吞吐。'):plan.goal
    const proposalReasons=localizedMap({
      'Collect runtime evidence for the unknown memory footprint in one isolated batch.':'在隔离容器中测量状态池和固定负载下的显存余量。',
      'Repeat the verified sequential calibration with the current collector and an independent resource grant.':'使用当前采集器和独立授权，在相同条件下复测串行校准。',
      'Run an independent serving trial at the calibrated placement and workload.':'用校准时的设备和负载独立验证推理服务。',
      'Measure a resource-matched baseline.':'用当前资源测量推理基线。',
      'Measure a resource-matched baseline. The SGLang baseline leaves at least 2 context tokens free for its fixed-length generation test.':'用当前资源测量推理基线。SGLang 在定长生成时预留至少两个上下文 token。',
    })
    const proposalReason=proposal=>Object.hasOwn(proposalReasons,proposal.reason)?proposalReasons[proposal.reason]:proposal.reason
    const statuses = localizedMap({ draft: '待确认', running: '执行中', paused: '已暂停', failed: '失败', completed: '已完成', cancelled: '已取消' })
    const assetStates=localizedMap({registered:'已登记，尚未核验',preparing:'准备中',ready:'核验通过',submitted:'已提交',running:'执行中',completed:'已完成',failed:'失败',cancelled:'已取消',unknown:'效果待核对',pending:'待审阅',registering:'正在登记',rejected:'已拒绝'})
    const phases = localizedMap({ plan: '方案待审阅', inspect: '检查与执行', review: '检查测试结果', done: '验收完成', pause: '已暂停', cancel: '已取消' })
    const labels = localizedMap({ start: '开始任务', resume: '继续任务', pause: '暂停', cancel: '取消任务', stop_service: '停止自有服务', recover: '核对并停止未知操作' })
    const onMachine=(asset,machine)=>!!machine&&(asset.server_id?asset.server_id===machine.id:(machine.transport??machine.connection?.transport??'local')==='local')
    const numberList=value=>value.split(/[,，]/).map(v=>v.trim()).filter(Boolean).map(Number)
    const deploymentMemoryLimit=(node,resourceReview=true)=>Math.min(node?.max_deployment_memory_fraction??node?.policy?.max_deployment_memory_fraction??.6,resourceReview?1:.6)
    const validMemoryFraction=value=>Number.isFinite(value)&&value>=.05&&value<1
    const memoryFractionIssue=(value,node,resourceReview)=>{
      if(!validMemoryFraction(value))return T('单机部署显存比例须大于等于 0.05 且小于 1。')
      if(!resourceReview&&value>.6)return T('提高单机部署显存比例需要独立资源审批')
      return value>deploymentMemoryLimit(node)?T('单机部署显存比例超过节点所有者上限'):''
    }
    const deploymentAssets=(assets,machine)=>({
      models:assets.models.filter(model=>onMachine(model,machine)),
      images:assets.images.filter(image=>onMachine(image,machine)&&(image.backend??'docker')==='docker'&&['sglang','vllm'].includes(image.engine??'sglang')),
    })
    const backends=image=>{
      if(!image)return []
      const registered=image.stack_recipe?.attention_backends
      const labels={torch_native:'PyTorch',triton:'Triton',auto:T('引擎自动选择'),flash_attn:'FlashAttention'}
      if(registered)return registered.map(value=>[value,labels[value]??value])
      return image.engine==='vllm'?[['auto',labels.auto],['flash_attn','FlashAttention'],['torch_native','PyTorch SDPA']]:[['triton','Triton'],['torch_native','PyTorch']]
    }
    const supportsSourceProfile=image=>!!image&&!image.server_id&&(image.engine??'sglang')==='sglang'
    const supportsPrefillBudget=image=>image?.engine==='vllm'&&image.platform==='cuda'&&image.environment?.packages?.vllm==='0.10.2'&&
      image.environment.cli_checks?.vllm_server_help===true&&image.environment.cli_diagnostics?.vllm_server_help?.status==='ok'&&
      ['--enable-chunked-prefill','--max-num-batched-tokens','--max-num-seqs','--worker-cls'].every(flag=>image.environment.cli_diagnostics.vllm_server_help.available_flags?.includes(flag))
    const supportsServiceProfile=(machine,image)=>supportsSourceProfile(image)||machine?.service_profile_supported===true&&image?.server_id===machine.id&&image.engine==='sglang'
    const sourceProfiles=(assets,machine,image)=>(assets.engine_source_profiles??[]).filter(profile=>{
      if(!image||profile.image_id!==image.id)return false
      if(profile.backend!=='sglang-node-module')return supportsSourceProfile(image)&&!profile.server_id
      return machine?.operator_module_supported===true&&supportsServiceProfile(machine,image)&&profile.server_id===machine.id&&
        image.server_id===machine.id&&/^[a-f0-9]{64}$/.test(image.environment?.runtime_packages_sha256??'')
    })
    const workloadForTarget=(plan,machine,image,kind)=>supportsServiceProfile(machine,image)&&kind==='deploy_verify'
      ?plan.workload:{...plan.workload,operator_profile:false}
    const servingForImage=(image,serving,limit)=>{
      const next={...serving,mem_fraction_static:Math.min(image?.serving_defaults?.mem_fraction_static??.18,limit),attention_backend:backends(image)[0]?.[0]??''}
      if(!image||(image.engine??'sglang')!=='sglang'){
        for(const field of ['page_size','max_running_requests','chunked_prefill_size','disable_radix_cache','weight_load_mode','speculative_algorithm'])delete next[field]
      }
      if(image?.engine!=='vllm')delete next.parallel
      if(!supportsPrefillBudget(image))delete next.prefill_token_budget
      return next
    }
    const fresh = (assets,preferredImage,resourceReview=false) => {
      const choices=assets.machines.map(machine=>({machine,...deploymentAssets(assets,machine)}))
      const withAssets=choices.filter(choice=>choice.models.length&&choice.images.length)
      const choice=withAssets.find(({machine})=>machine.allowed_gpu_ids?.length&&machine.enabled!==false&&machine.executor_available!==false)
        ??withAssets[0]??choices[0]
      const {machine,models:[model],images}=choice??{models:[],images:[]}
      const image=images.find(entry=>entry.id===preferredImage)??images[0]
      return ({ title: '', goal: '', kind: 'deploy_verify', machine_id: machine?.id ?? '',
      gpu_ids: machine?.allowed_gpu_ids ?? [], model_asset: model?.id ?? '', image_asset:image?.id??'', strategy: 'auto',
      serving: { context_length: 4096, ...servingForImage(image,{},deploymentMemoryLimit(machine,resourceReview)), disable_cuda_graph: true, max_new_tokens: 96, stop: [] },
      workload: { cache_mode:'cold',seed:17,input_lengths: [128,1024], concurrency: [1,2], requests_per_case: 4, max_new_tokens: 48, timeout_seconds: 90 },
      target_task_id: null, engine_source_profile:null, candidate_ids: [], performance_required: true, ttft_slo_ms: null, deadline_seconds: 2400, max_tokens: 300000 })}
    function apply(ctx) {locale = ctx.locale;
      const RECEIPT = 'pilot-infra-receipt'
      const receiptTools = ['pilot_infra_plan', 'pilot_infra_revise', 'pilot_infra_resource_execute', 'pilot_infra_finish', 'pilot_infra_workbench_plan', 'pilot_infra_workbench_cleanup', 'pilot_infra_distributed_plan']
      function receiptState(state, event) {
        if (event.type === 'tool/call' && receiptTools.includes(event.data.name))
          return { ...state, calls: { ...state.calls, [event.data.callId]: event.data.name } }
        const message = event.data.message, name = state.calls[message?.toolCallId]
        if (event.type !== 'tool/result' || !name || message.isError) return state
        for (const block of message.content ?? []) {
          if (block.type !== 'text') continue
          try {
            const value = JSON.parse(block.text)
            if (name === 'pilot_infra_distributed_plan') {
              const task = value.distributed_task
              if (!task?.task_id || !task.title || task.status !== 'draft' || value.requires_start !== true || value.execution_available !== false) continue
              return {...state,receipt:{taskId:task.task_id,title:task.title,goal:'',distributed:true,completed:false}}
            }
            if (name.startsWith('pilot_infra_workbench_')) {
              const build = value.build_task ?? value
              if (!build.id || !build.plan || (name.endsWith('_plan') ? value.requires_start !== true : build.restored !== true)) continue
              return {...state,receipt:{taskId:build.id,title:build.plan.title,goal:build.plan.goal,workbench:true,completed:build.restored===true}}
            }
            const task = value.task
            if (!task?.id || !task.plan || !task.state) continue
            const completed = name === 'pilot_infra_finish'
            if (completed ? value.passed !== true || task.state.status !== 'completed' || task.state.outcome?.passed !== true
              : value.requires_start !== true || task.state.status !== 'draft') continue
            return { ...state, receipt: { taskId: task.id, kind: task.plan.kind, title: task.plan.title, goal: task.plan.goal,
              revision: task.revision, completed, candidate: task.state.outcome?.current_candidate } }
          } catch { /* Only a successful, matched domain result is a receipt. */ }
        }
        return state
      }
      ctx.effect(() => ctx.uiConversation.events.register({
        kind: RECEIPT,
        match: event => ['turn/start', 'tool/call', 'tool/result'].includes(event.type)
          ? { id: String(event.data.turn), role: 'start' } : null,
        start: (_context, match) => receiptState({ calls: {}, receipt: null }, match.event),
        update: (context, match) => receiptState(context.state, match.event),
        buildLocationData: (context, scope) => scope === 'turn' && context.state?.receipt
          ? { kind: 'turn', turn: Number(context.id), key: RECEIPT, value: context.state.receipt } : null,
      }))
      const navigationListeners=new Set()
      let navigation=null
      const subscribeNavigation=fn=>{navigationListeners.add(fn);return()=>navigationListeners.delete(fn)}
      const readNavigation=()=>navigation
      const openBuild=receipt=>{navigation={page:'build',taskId:receipt.taskId};for(const fn of navigationListeners)fn();ctx.layout.selectPanel('pilot-infra-workbench')}
      const openDistributed=receipt=>{navigation={page:'network',taskId:receipt.taskId};for(const fn of navigationListeners)fn();ctx.layout.selectPanel('pilot-infra-workbench')}
      function ReceiptTail({ turn }) {useLocale();
        const source = turn.data.source(RECEIPT)
        const receipt = useSyncExternalStore(source.subscribe, source.getSnapshot, source.getSnapshot)
        return receipt && turn.status === 'closed' ? h('section', { className: 'infra-pane infra-receipt',
          'aria-label': receipt.completed ? T('推理任务完成回执') : T('推理任务方案回执') },
          h('h3', null, receipt.completed ? (receipt.workbench?T('工作区已清理，构建证据保留'):T('任务已完成，独立验收通过')) : T('本轮方案已保存')),
          h('strong', null, planTitle(receipt)), h('p', null, planGoal(receipt)),
          h('p', { className: 'infra-meta' }, receipt.distributed ? T('保存拓扑后，重新预检草稿以审阅两端资源。满足正式执行条件的方案可在此批准启动。') : receipt.workbench ? T('请在“软件与算子”中查看任务、独立检查和恢复状态。方案保存后需准备节点专属工作区，CPU与GPU验证分别记录。') : receipt.completed
            ? T('验收候选：') + receipt.candidate + T('。报告和原始证据可在当前任务中查看。')
            : T('方案版本 ') + receipt.revision + T('。请在当前任务中审阅并点击“开始任务”；保存方案不会执行。')),
          btn(T('当前任务与操作'), () => receipt.distributed ? openDistributed(receipt) : receipt.workbench ? openBuild(receipt) : ctx.sidebarRight.openTab('pilot-infra')),
          h('p', { className: 'infra-meta' }, T('此卡片记录本轮结果，最新状态以当前任务为准。'))) : null
      }
      async function rpc(method, payload) {
        const r = await ctx.connection.rpc.call('/pilot-infra-api', method, payload)
        if (!r.ok) throw new Error(r.error.message)
        return r.value
      }
      let creatingSession = false, creationError = ''
      const creationListeners = new Set()
      const subscribeCreation = listener => { creationListeners.add(listener); return () => creationListeners.delete(listener) }
      const readCreationError = () => creationError
      async function createFreshSession() {
        if (creatingSession) return
        creatingSession = true; creationError = ''
        const navigation=ctx.layout.beginNavigation()
        try { const listed=ctx.sessions.list.getSnapshot(); const selected=listed.ids.find(id=>ctx.sessions.retainInfo(id).getSnapshot().retainedBy.mainView>0); const value = await rpc('new-session', selected?{session_id:selected}:{}); if(!navigation.aborted)ctx.uiWorkspace.openSession(String(value.sessionId)) }
        catch (error) { if(!navigation.aborted){creationError = error.message; ctx.layout.selectPanel('pilot-infra-workbench')} }
        finally { creatingSession = false; for (const listener of creationListeners) listener() }
      }
      // The fixed upstream version has no new-chat action slot. Scope this
      // adapter to the two global New Session buttons and their displayed key.
      // Actual creation/navigation still use the official Session APIs.
      ctx.effect(() => {
        const click = event => {
          const label = ctx.locale?.bind('sidebar')('session.new.label') ?? '新建会话'
          if (!event.target.closest?.(`button[aria-label=${JSON.stringify(label)}]`)) return
          event.preventDefault(); event.stopImmediatePropagation(); createFreshSession()
        }
        const keydown = event => {
          if (!(event.ctrlKey && event.altKey && !event.shiftKey && event.key.toLowerCase() === 'n')) return
          event.preventDefault(); event.stopImmediatePropagation(); createFreshSession()
        }
        document.addEventListener('click', click, true); document.addEventListener('keydown', keydown, true)
        return () => { document.removeEventListener('click', click, true); document.removeEventListener('keydown', keydown, true) }
      })
      const btn = (text, fn, disabled, primary, props={}) => h('button', { type: 'button', onClick: fn, disabled, className: primary ? 'infra-primary' : '',...props }, text)
      function Evaluations() {useLocale();
        const [data,setData]=useState(null),[busy,setBusy]=useState(false),[error,setError]=useState(''),[selected,setSelected]=useState('')
        const generation=useRef(0)
        async function refresh(reportId=selected){const ticket=++generation.current;setBusy(true);try{const value=await rpc('evaluation-catalog',reportId?{report_id:reportId}:{});if(ticket===generation.current){setData(value);setSelected(value.selected_report_id??'');setError(value.error??'')}}catch(e){if(ticket===generation.current)setError(T('评测读取失败：')+e.message)}finally{if(ticket===generation.current)setBusy(false)}}
        useEffect(()=>{refresh();return()=>{generation.current++}},[])
        const report=data?.report
        const resultLabels={passed:T('独立验收通过'),failed:T('失败'),budget_stopped:T('预算停止'),unavailable:T('不可执行'),running:T('执行中')}
        return h('section',{className:'infra-stack','aria-label':T('历史评测')},
          h('section',{className:'infra-card'},h('div',{className:'infra-heading'},h('h2',null,T('历史评测')),btn(busy?T('读取中…'):T('刷新结果'),()=>refresh(),busy)),
            h('p',null,T('查看已记录的试验、独立验收、策略开销与实验复原。此页只读取历史结果。')),
            error&&h('p',{role:'alert',className:'infra-error'},error),
            data?.history?.length>0&&h('label',null,T('选择历史报告'),h('select',{value:selected,disabled:busy,onChange:e=>refresh(e.target.value)},...data.history.map(r=>h('option',{key:r.id,value:r.id,disabled:!r.available},new Date(r.saved_at).toLocaleString()+' · '+r.id.slice(0,8)+' · '+(r.available?T('记录 ')+r.recorded+T(' 次'):T('身份未确认')))))),
            !data&&h('p',null,T('正在读取评测目录…')),data&&!report&&h('p',null,T('尚未发布评测结果。工程回归与已知演示不能替代未见故障成绩。'))),
          report&&h('section',{className:'infra-card'},h('h3',null,report.phase==='calibration'?T('开发集成本校准'):T('冻结留出集试验')),
            h('p',null,T('计划 ')+report.scheduled+T(' 次 · 已记录 ')+report.recorded+T(' 次 · 已用 ')+report.used_tokens.toLocaleString()+' / '+report.max_tokens.toLocaleString()+' token'),
            report.campaign&&h('p',null,T('首轮累计（含早期失效试验）：')+report.campaign.used_tokens.toLocaleString()+' / '+report.campaign.max_tokens.toLocaleString()+T(' token；主控、子会话与上下文压缩共用额度。')),
            h('p',null,T('费用：')+(report.pricing==='unpriced'?T('未计价'):report.trials.reduce((sum,t)=>sum+(t.cost??0),0).toFixed(4)+' '+report.trials[0]?.currency)),
            h('p',null,report.fully_paired?T('已具备完整策略配对；小样本仍需按故障家族解释。'):T('配对尚不完整，当前不能比较策略领先。')),
            ...report.strategies.map(s=>h('p',{key:s.strategy},s.strategy+T('：有效试验 ')+s.executed_valid+T('，通过 ')+s.passed+T('，误报完成 ')+s.false_completions+T('，不可执行 ')+s.unavailable+'；'+s.tokens.toLocaleString()+' token')),
            ...report.trials.map(t=>h('details',{key:t.id},h('summary',null,t.case_id+' / '+t.strategy+' / '+t.repetition+' · '+(resultLabels[t.result]??t.phase)),
              h('p',null,T('故障复现有效：')+(t.baseline_valid?T('是'):T('尚未确认'))+T(' · 自有实验清理：')+(t.cleanup_passed?T('通过'):T('尚未确认'))),
              h('p',null,T('实际准入策略：')+(t.resolved_mode??T('待核对'))+T(' · 允许专家角色：')+(t.admitted_expert_roles??[]).join('、')),
              h('p',null,T('实际子会话 ')+t.experts.length+T(' 个 · 专家请求 ')+(t.expert_calls??[]).length+T(' 次 · 原生审批 ')+t.native_approvals+T(' 次 · 额外人工记录 ')+t.interventions.length+T(' 次')),
              h('p',null,t.tokens.toLocaleString()+' token'+(t.usage_estimated?T('（含估算）'):'')+' · '+(t.duration_seconds==null?T('尚未结束'):t.duration_seconds.toFixed(1)+T(' 秒'))),
              t.error&&h('p',null,t.error))),
            h('details',null,h('summary',null,T('评测口径与版本')),h('p',null,T('协议 ')+report.protocol+' · manifest '+report.manifest_sha256),h('pre',null,JSON.stringify(report.identities,null,2)),...report.limits.map((limit,i)=>h('p',{key:i},limit)))),
          data&&h('details',{className:'infra-card'},h('summary',null,T('评测协议与问题集（')+data.cases.length+T('个目录实例，数量不是成绩）')),...data.cases.map(c=>h('p',{key:c.id},c.id+' · '+c.family+' · '+(c.split==='development'?T('开发'):T('留出'))+' · '+(c.supported?T('待实际复现与验收'):T('评分链路待接入'))))))
      }
      function History({renderSlot}) {useLocale();
        const [page,setPage]=useState('evaluations')
        const tabs=[['evaluations',T('历史评测')],['applications',T('历史应用')]]
        return h('div',{className:'infra-pane','data-pilot-history':true},
          h('header',null,h('h1',null,T('历史记录')),h('p',null,T('评测记录用于检查智能体表现；历史应用保留旧应用与试用入口。')),
            h('nav',{role:'tablist','aria-label':T('历史记录分类')},...tabs.map(([key,label],index)=>h('button',{
              key,type:'button',role:'tab',id:'pilot-history-tab-'+key,'aria-selected':page===key,
              'aria-controls':'pilot-history-content',tabIndex:page===key?0:-1,onClick:()=>setPage(key),
              onKeyDown:event=>{
                if(!['ArrowLeft','ArrowRight','Home','End'].includes(event.key))return
                event.preventDefault()
                const next=event.key==='Home'?0:event.key==='End'?tabs.length-1:(index+(event.key==='ArrowRight'?1:-1)+tabs.length)%tabs.length
                setPage(tabs[next][0]);event.currentTarget.parentElement.children[next].focus()
              },
            },label)))),
          h('div',{id:'pilot-history-content',role:'tabpanel','aria-labelledby':'pilot-history-tab-'+page,
            style:{flex:1,minHeight:0},tabIndex:0},renderSlot('pilot.history.page',{}, {entryKey:page})))
      }
      function PreviousHistoryEntry() {useLocale();
        useEffect(()=>{ctx.layout.selectPanel('pilot-history')},[])
        return null
      }
      function ExecutorControl({server}) {useLocale();
        const [root,setRoot]=useState(''),[enabled,setEnabled]=useState(false),[busy,setBusy]=useState(false),[error,setError]=useState(''),[record,setRecord]=useState(null)
        const [assetRoot,setAssetRoot]=useState('')
        const [imageStore,setImageStore]=useState(null)
        const [check,setCheck]=useState(null),[supported,setSupported]=useState(true),epoch=useRef(0)
        useEffect(()=>{let current=true;epoch.current++;setCheck(null);setError('');rpc('asset-catalog',{}).then(v=>{if(!current)return;const r=v.executors.find(e=>e.server_id===server.id),local=server.connection?.transport==='local',suggested=server.last_node_check?.server_revision===server.revision?{root:server.last_node_check.paths?.root?.path??server.last_node_check.suggested?.root,asset_root:server.last_node_check.paths?.asset_root?.path??server.last_node_check.suggested?.asset_root}:null,next=r?.root??suggested?.root??(local?v.resource_paths?.local_executor:'')??'';setRecord(r??null);setImageStore(r?.image_store?{root:r.image_store.root,daemon_id:r.image_store.daemon_id}:null);setRoot(next);setAssetRoot(r?.asset_root??(r?next+'/assets':suggested?.asset_root??(local?v.resource_paths?.root:'')??''));setEnabled(r?.enabled??false);setSupported(!local||v.host_executor_supported!==false)}).catch(e=>{if(current)setError(e.message)});return()=>{current=false;epoch.current++}},[server.id,server.revision])
        async function inspectNode(){const ticket=++epoch.current;setBusy(true);setError('');try{const v=await rpc('asset-executor-check',{server_id:server.id,expected_revision:server.revision,...(root?{root,asset_root:assetRoot||root+'/assets'}:{}),...(imageStore?{image_store:imageStore}:{})});if(ticket!==epoch.current)return;const next=root||v.paths?.root?.path||v.suggested?.root||'',assets=assetRoot||v.paths?.asset_root?.path||v.suggested?.asset_root||'';setRoot(next);setAssetRoot(assets);setCheck({...v,checked_root:next,checked_assets:assets,storeKey:JSON.stringify(imageStore)})}catch(e){if(ticket===epoch.current)setError(e.message)}finally{if(ticket===epoch.current)setBusy(false)}}
        const checked=check?.ready&&check.server_revision===server.revision&&check.checked_root===root&&check.checked_assets===assetRoot&&check.storeKey===JSON.stringify(imageStore)
        async function save(e){e.preventDefault();if(saveBlocked)return;setBusy(true);setError('');try{setRecord(await rpc('resource-executor',{server_id:server.id,expected_revision:server.revision,root,enabled,...(assetRoot?{asset_root:assetRoot}:{}),...(imageStore?{image_store:imageStore}:{})}))}catch(e){setError(e.message)}finally{setBusy(false)}}
        const [confirmCleanup,setConfirmCleanup]=useState(false)
        async function cleanup(){setBusy(true);setError('');try{await rpc('asset-executor-cleanup',{server_id:server.id});setRecord(null);setEnabled(false);setConfirmCleanup(false)}catch(e){try{const v=await rpc('asset-catalog',{}),r=v.executors.find(item=>item.server_id===server.id);setRecord(r??null);setEnabled(r?.enabled??false)}catch{setRecord(r=>r&&({...r,enabled:false,cleanup:{status:'unknown'}}));setEnabled(false)}setConfirmCleanup(false);setError(e.message)}finally{setBusy(false)}}
        const cleanupBlocked=['running','unknown'].includes(record?.cleanup?.status)
        const saveBlocked=busy||cleanupBlocked||!supported||(enabled?!checked:!record)
        return h('details',{className:'infra-card'},h('summary',null,T('持久执行器 · ')+(record?.enabled&&record.server_revision===server.revision?T('已登记（上次核验通过）'):T('需配置或重新核验'))),
          cleanupBlocked&&h('p',{role:'alert',className:'infra-error'},T('清理结果未知，请核对原节点状态；当前不能重试或重新配置。')),
          h('p',null,T('这些路径属于当前服务器。先只读检查真实数据盘、目录与Docker，再准备节点Worker；GPU任务的设备与审批另外配置。')),
          !supported&&h('p',{className:'infra-meta'},T('Windows本机支持主控；节点Worker需要Linux，请选择SSH服务器。')),
          h('form',{onSubmit:save},h('label',null,T('Pilot专属执行根'),h('input',{value:root,disabled:busy||!supported,required:true,placeholder:T('检查后按服务器数据盘推荐'),onChange:e=>{setRoot(e.target.value);setCheck(null)}})),
            h('label',null,T('节点资源主目录'),h('input',{value:assetRoot,disabled:busy||!supported,required:true,onChange:e=>{setAssetRoot(e.target.value);setCheck(null)}})),h('p',{className:'infra-meta'},T('下载的模型按固定来源与版本保存在节点资源目录，作业日志在执行根的 operations 目录。镜像使用登记的 Docker 存储。')),
            h('label',null,h('input',{type:'checkbox',checked:imageStore!==null,disabled:busy||!supported,onChange:e=>{
              setCheck(null);setImageStore(e.target.checked?{root:'',daemon_id:''}:null)
            }}),T('使用站点专属镜像存储')),
            imageStore&&h('fieldset',{disabled:busy||!supported},...Object.entries({root:T('专属镜像根目录'),daemon_id:T('专属 Docker 守护进程 ID')}).map(([key,title])=>
              h('label',{key},title,h('input',{required:true,value:imageStore[key],onChange:e=>{setCheck(null);setImageStore({...imageStore,[key]:e.target.value})}})))),
            btn(T('检查节点目录与能力'),inspectNode,busy||!supported||!server.enabled||Boolean(imageStore&&(!root||!imageStore.root||!imageStore.daemon_id))),
            check&&h('section',{role:'status'},h('p',null,check.ready?T('节点准备条件核验通过；此次检查未创建目录或授予GPU权限'):T('节点准备条件未满足')),...check.reasons.map(reason=>h('p',{className:'infra-meta',key:reason},reason)),...Object.values(check.paths??{}).map(p=>h('p',{className:'infra-meta',key:p.path},p.path+' · '+(p.data_disk?T('数据盘'):T('需核验'))+(p.free_bytes?T(' · 可用 ')+(p.free_bytes/1024**3).toFixed(1)+' GiB':'')))),
            h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:enabled,disabled:busy||cleanupBlocked,onChange:e=>setEnabled(e.target.checked)}),T('启用并核验节点执行器')),
            btn(busy?T('正在核验…'):T('保存执行器配置'),save,saveBlocked,true)),
          record?.probe&&h('p',{className:'infra-meta'},'Docker '+record.probe.docker+T(' · 固定Worker ')+record.probe.worker_sha256.slice(0,12)+T(' · 权限/连接变化后重新核验')),
          record&&btn(T('清理执行器试验目录'),()=>setConfirmCleanup(true),busy||cleanupBlocked),confirmCleanup&&h('section',{className:'infra-card'},h('p',null,T('将先把节点操作证据归档到Pilot，再移除这个执行器的专属目录和模型缓存。存在未结算操作或自有服务时拒绝清理；节点外的模型目录与共享Docker镜像保留。')),h('strong',null,record?.root),h('div',{className:'infra-actions'},btn(T('确认归档并清理专属目录'),cleanup,busy),btn(T('返回'),()=>setConfirmCleanup(false),busy))),
          error&&h('p',{role:'alert',className:'infra-error'},error))
      }
      function validByteCount(value){return Number.isSafeInteger(value)&&value>=0}
      function downloadProgress(progress){
        if(!validByteCount(progress?.received_bytes)&&!validByteCount(progress?.downloaded_bytes))return ''
        const parts=[]
        for(const [key,label] of [['received_bytes','已接收（含当前文件）'],['downloaded_bytes','已核验完整文件'],['expected_bytes','本次需下载']]){
          if(validByteCount(progress[key]))parts.push(T(label)+' '+progress[key].toLocaleString(locale?.getSnapshot().active??'zh')+' B')
        }
        if(!validByteCount(progress.received_bytes))parts.push(T('执行器未上报传输中的字节数'))
        return parts.join(' · ')
      }
      function downloadRetry(operation){
        const hint=operation?.node?.source_retry
        if(operation?.status!=='failed'||![429,503].includes(hint?.http_status))return ''
        const why=hint.http_status===429?T('模型源站限流'):T('模型源站暂不可用'),when=hint.not_before_epoch
        const time=Number.isSafeInteger(when)&&when>=0&&when<=253402300799?T('源站建议的最早重试时间')+' '+new Date(when*1000).toLocaleString(locale?.getSnapshot().active??'zh'):T('源站未提供重试时间')
        return why+' (HTTP '+hint.http_status+') · '+time+' · '+T('重新准备时复用已核验文件')
      }
      function OperatorRegistration({asset,disabled}){
        const [id,setId]=useState(''),[label,setLabel]=useState(''),[module,setModule]=useState('')
        const [busy,setBusy]=useState(false),[error,setError]=useState(''),[receipt,setReceipt]=useState(null)
        const pending=useRef(false)
        const pins=asset.operator_registration
        const valid=/^[A-Za-z0-9_-]{1,80}$/.test(id)&&label.trim()&&/^sglang\/srt\/(?:[A-Za-z_]\w*\/)*[A-Za-z_]\w*\.py$/.test(module)&&!module.endsWith('/__init__.py')
        async function save(event){
          event.preventDefault()
          if(pending.current||disabled||!valid)return
          pending.current=true;setBusy(true);setError('');setReceipt(null)
          try{
            const row=await rpc('asset-register-operator',{id,label:label.trim(),module,server_id:asset.server_id,image_id:asset.asset_id,...pins})
            if(row?.id!==id||row.module!==module||row.server_id!==asset.server_id||row.image_id!==asset.asset_id||
              row.image_digest!==pins.expected_image_digest||row.runtime_packages_sha256!==pins.expected_runtime_packages_sha256||
              !/^[a-f0-9]{64}$/.test(row.baseline_sha256))throw new Error(T('回执与当前操作不符'))
            setReceipt(row)
          }catch(e){setError(e.message)}finally{pending.current=false;setBusy(false)}
        }
        const input=(title,value,setter,maxLength)=>h('label',null,title,h('input',{value,maxLength,required:true,disabled:busy||disabled,
          onChange:e=>{setter(e.target.value);setReceipt(null);setError('')}}))
        return h('details',null,h('summary',null,T('登记节点算子配方')),h('form',{onSubmit:save},
          input(T('配方ID'),id,setId,80),input(T('配方名称'),label,setLabel,100),input(T('SGLang 算子模块路径'),module,setModule,200),
          h('button',{type:'submit',disabled:busy||disabled||!valid},T('读取并登记基线源码'))),
          error&&h('p',{role:'alert'},domainDiagnostic(error)),receipt&&h('p',{role:'status'},T('已登记基线源码')+' · '+receipt.id+' · '+receipt.baseline_sha256))
      }
      function AssetWorkbench() {useLocale();
        const [data,setData]=useState(null),[servers,setServers]=useState([]),[error,setError]=useState(''),[busy,setBusy]=useState(false),[form,setForm]=useState(null),[recipe,setRecipe]=useState(null),[matches,setMatches]=useState(null),[resolved,setResolved]=useState(null)
        const [probeDevices,setProbeDevices]=useState({})
        const [probeModels,setProbeModels]=useState({})
        const [retirement,setRetirement]=useState(null)
        const retirementGeneration=useRef(0)
        const generation=useRef(0)
        async function refresh(){const ticket=++generation.current;try{const [v,r]=await Promise.all([rpc('asset-catalog',{}),rpc('resource-catalog',{})]);if(ticket===generation.current){setData(v);setServers(r.servers);setError('')}}catch(e){if(ticket===generation.current)setError(e.message)}}
        useEffect(()=>{refresh();return()=>{generation.current++;retirementGeneration.current++}},[])
        async function act(action,payload){setBusy(true);setError('');try{const v=await rpc('asset-'+action,payload);await refresh();return v}catch(e){await refresh();setError(e.message);return null}finally{setBusy(false)}}
        const activeOperations=(data?.operations??[]).filter(o=>['submitted','running','unknown'].includes(o.status)).map(o=>o.id).join(',')
        useEffect(()=>{if(!activeOperations)return;let working=false,disposed=false;const timer=setInterval(async()=>{if(working||disposed)return;working=true;try{await Promise.allSettled(activeOperations.split(',').map(id=>rpc('asset-refresh',{operation_id:id})));if(!disposed)await refresh()}finally{working=false}},5000);return()=>{disposed=true;clearInterval(timer)}},[activeOperations])
        const field=(label,value,change,props={})=>h('label',null,label,h('input',{value,disabled:busy,onChange:e=>change(e.target.value),...props}))
        const options=(label,value,change,rows)=>h('label',null,label,h('select',{value,disabled:busy,onChange:e=>change(e.target.value)},...rows.map(([id,text])=>h('option',{key:id,value:id},text))))
        function deviceCheck(asset){
          const stack=data.stacks.find(s=>s.recipe.id===asset.stack_id)?.recipe
          const server=servers.find(s=>s.id===asset.server_id)
          if(asset.operation_id||asset.kind!=='image'||stack?.image_probe_profile!=='sglang_pd'
              ||!server?.enabled||server.policy?.mode!=='review')return null
          const devices=server.policy.approvable_gpu_ids??[]
          const allowed=server.policy.operations
          if(allowed&&['assets','containers'].some(op=>!allowed.includes(op)))return null
          const selected=probeDevices[asset.asset_id]??''
          const valid=devices.some(id=>String(id)===selected)
          const eligible=data.assets.filter(model=>model.kind==='model'&&model.server_id===asset.server_id
            &&model.status==='ready'&&!model.operation_id&&stack.model_types?.includes(model.prepared?.manifest?.config?.model_type))
          const model=eligible.find(m=>m.asset_id===probeModels[asset.asset_id])
          const verify=withDevice=>act('prepare',{asset_id:asset.asset_id,expected_revision:asset.revision,
            acquisition:'local_only',request_id:crypto.randomUUID(),...(withDevice?{probe_gpu_id:Number(selected)}:{}),
            ...(model?{probe_model_asset_id:model.asset_id}:{})})
          const hasDevices=stack.platform==='musa'&&devices.length>0&&(!allowed||allowed.includes('inference'))
          return h('div',{className:'infra-actions'},
            options(T('核验模型类'),model?.asset_id??'',v=>setProbeModels(old=>({...old,[asset.asset_id]:v})),
              [['',T('仅检查镜像运行时')],...eligible.map(m=>[m.asset_id,m.label])]),
            btn(T('在 CPU 上核验本地镜像'),()=>verify(false),busy),
            hasDevices&&options(T('单卡入口核验'),valid?selected:'',v=>setProbeDevices(old=>({...old,[asset.asset_id]:v})),
              [['',T('选择可审批 GPU')],...devices.map(id=>[String(id),'GPU '+id])]),
            hasDevices&&btn(T('在空闲卡上核验本地镜像'),()=>verify(true),busy||!valid))
        }
        const set=(key,value)=>setForm(f=>({...f,[key]:value,...(key==='server_id' && f.runtime_packages
          ? {runtime_packages:{...f.runtime_packages,manifest_sha256:''}} : {})}))
        const setPackage=(key,value)=>setForm(f=>({...f,runtime_packages:{...f.runtime_packages,[key]:value,manifest_sha256:''}}))
        async function previewPackages(){
          const {manifest_sha256,...selection}=form.runtime_packages
          const result=await act('preview-packages',{server_id:form.server_id,selection})
          if(result)setForm(f=>({...f,runtime_packages:{...f.runtime_packages,manifest_sha256:result.manifest_sha256}}))
        }
        const setSource=(key,value)=>{setResolved(null);setForm(f=>({...f,source:{...f.source,[key]:value}}))}
        const csv=(value)=>value.split(',').map(s=>s.trim()).filter(Boolean)
        const newAsset=kind=>setForm({request_id:crypto.randomUUID(),expected_revision:0,asset_id:'',label:'',server_id:servers[0]?.id??'',kind,max_bytes:10*1024**3,stack_id:kind==='image'?data?.stacks[0]?.recipe.id??'':null,source:{kind:kind==='model'?'huggingface':'oci',location:'',revision:'',endpoint:'https://huggingface.co'}})
        const newRecipe=()=>setRecipe({expected_revision:0,recipe:{id:'',label:'',vendor:'',platform:'cuda',architecture:'x86_64',engine:'sglang',model_types:['qwen3'],capabilities:['chat','completions'],image_probe_profile:'standard',evidence_url:'',evidence_note:'',minimum_driver:'',attention_backends:['triton','torch_native'],device_templates:[],shared_devices:[],verified:false}})
        const updateRecipe=(key,value)=>setRecipe(r=>({...r,recipe:{...r.recipe,[key]:value}}))
        async function reviewRetirement(p,current,id){
          const ticket=++retirementGeneration.current
          const request={proposal_id:p.id,expected_digest:p.digest,expected_revision:current.revision}
          setError('');setRetirement({...request,loading:true})
          try{
            const preview=await rpc('asset-review-retirement',request)
            if(ticket!==retirementGeneration.current)return
            const tasks=preview?.tasks,review=preview?.consumer_review
            if(preview?.proposal_id!==p.id||preview.expected_digest!==p.digest||preview.expected_revision!==current.revision||
               preview.registration_id!==id||preview.kind!==p.kind||!Array.isArray(tasks)||!Array.isArray(review?.task_ids)||
               !/^[0-9a-f]{64}$/.test(review.digest)||tasks.length!==review.task_ids.length||new Set(review.task_ids).size!==tasks.length||
               !tasks.every(t=>t&&/^[0-9a-f]{32}$/.test(t.task_id)&&['completed','cancelled'].includes(t.status)&&
                 ['revoked','expired'].includes(t.lease_status)&&typeof t.server_id==='string'&&(p.kind!=='asset'||t.server_id===p.payload.server_id))||
               JSON.stringify(tasks.map(t=>t.task_id).sort())!==JSON.stringify([...review.task_ids].sort())){
              throw Error(T('引用核对结果与当前登记不一致。'))
            }
            setRetirement({...request,tasks,review})
          }catch(e){if(ticket===retirementGeneration.current)setRetirement({...request,error:e.message})}
        }
        function proposalCard(p){
          const asset=p.kind==='asset',payload=p.payload
          const id=asset?payload.asset_id:payload.recipe.id
          const experiment=p.experiment===true,pending=p.status==='pending',registering=p.status==='registering'
          const active=experiment&&p.status==='registered'
          const original={proposal_id:p.id,expected_digest:p.digest}
          const current=active&&(asset?data.assets.find(a=>a.asset_id===id):data.stacks.find(s=>s.recipe.id===id))
          const restriction=current?.revision!==1?'原登记版本已变化或不可用。':current.operation_id?'资产操作结算后可审阅退役。':
            asset&&current.status!=='registered'?'资产恢复到初始登记状态后可审阅退役。':null
          const canRetire=active&&!restriction
          const reviewing=canRetire&&retirement?.proposal_id===p.id&&retirement.expected_digest===p.digest
          const approve=decision=>act('register-proposal',{...original,decision})
          const status=active?T('已登记为实验'):p.status==='retired'?T('实验登记已退役'):assetStates[p.status]??p.status
          return h('section',{key:p.id,className:'infra-card'},h('h3',null,asset?payload.label:payload.recipe.label),
            h('p',null,asset?payload.server_id+' · '+payload.source.location:payload.recipe.platform+' / '+payload.recipe.engine+' · '+payload.recipe.evidence_note),
            h('p',{className:'infra-meta'},T('状态 '),status,p.proposed_by==='owner'?' · '+T('所有者拟案'):''),
            h('details',null,h('summary',null,T('审阅完整登记条件')),h('pre',null,JSON.stringify(payload,null,2))),
            (pending||registering)&&h('div',{className:'infra-actions'},
              (pending||!experiment)&&btn(T('批准并登记'),()=>approve('register'),busy,true),
              ((pending&&payload.expected_revision===0&&p.root_session)||(registering&&experiment))&&
                btn(T('登记为实验'),()=>approve('register_experiment'),busy),
              btn(T('拒绝登记'),()=>approve('reject'),busy||registering)),
            active&&h('p',{className:'infra-meta'},id),
            canRetire&&!reviewing&&btn(T('退役实验登记'),()=>reviewRetirement(p,current,id),busy),
            active&&restriction&&h('p',null,T(restriction)),
            reviewing&&h('div',{role:'group','aria-label':T('退役实验登记')},
              h('p',null,T('退役将从资产目录移除此登记。服务器文件、镜像和实验记录保留。')),
              retirement.loading&&h('p',{role:'status'},T('正在核对引用此登记的任务…')),
              retirement.error&&h('p',{role:'alert'},retirement.error),
              retirement.tasks?.length>0&&h('div',null,h('p',null,T('使用此登记且已结算的任务')),
                h('ul',null,...retirement.tasks.map(t=>h('li',{key:t.task_id},h('code',null,t.task_id),' · ',T(t.status==='completed'?'已完成':'已取消'),
                  ' · ',T(t.lease_status==='revoked'?'租约已撤销':'租约已到期'))))),
              h('div',{className:'infra-actions'},retirement.review&&btn(T('确认退役'),async()=>{
                const result=await act('retire-registration',{...original,expected_revision:current.revision,consumer_review:retirement.review})
                if(result)setRetirement(null)
                else setRetirement({...original,expected_revision:current.revision,error:T('请重新核对当前任务引用。')})
              },busy),retirement.error&&btn(T('重新核对任务引用'),()=>reviewRetirement(p,current,id),busy),
                btn(T('取消'),()=>{retirementGeneration.current++;setRetirement(null)},busy))))
        }
        if(!data)return h('section',{className:'infra-card'},h('p',null,error||T('正在读取节点资产…')),error&&btn(T('重试读取资产'),refresh,busy))
        return h('div',{className:'infra-stack','data-pilot-assets':true},
          h('section',{className:'infra-card'},h('div',{className:'infra-heading'},h('h2',null,T('模型、镜像与兼容栈')),btn(T('刷新资产'),refresh,busy)),
            h('p',null,T('登记记录来源、固定版本和目标服务器；只有下载/导入核验完成的资产才进入部署选择。兼容栈有支持资料和硬约束，匹配后仍须真实推理验收。')),
            h('div',{className:'infra-actions'},btn(T('添加模型'),()=>newAsset('model'),busy),btn(T('添加镜像'),()=>newAsset('image'),busy),btn(T('添加兼容栈'),newRecipe,busy)),
            h('p',{className:'infra-meta'},T('先在服务器与权限启用并核验持久执行器。模型/镜像放在目标服务器；保存登记不自动下载。'))),
          data.logical_assets?.length>0&&h('section',{className:'infra-card'},h('h3',null,T('同一版本的节点位置')),...data.logical_assets.map((group,i)=>h('details',{key:i},h('summary',null,group.label+' · '+group.locations.length+T(' 个节点位置')),h('p',{className:'infra-meta'},JSON.stringify(group.identity)),...group.locations.map(location=>
            h('p',{key:location.asset_id},location.server_id+' · '+(assetStates[location.status]??location.status)+' · '+(location.path??location.asset_id),
              location.status==='ready'&&location.acquisition&&h('span',null,' · ',T(location.acquisition==='downloaded'?'固定来源下载':'复用节点资源')),
              location.status==='ready'&&validByteCount(location.downloaded_bytes)&&h('span',null,' · ',T('本次下载字节'),' ',String(location.downloaded_bytes)))),
            group.identity_consistent===false&&h('p',{role:'alert',className:'infra-error'},T('节点清单不一致，需分别核验后再部署。')),
            group.identity_consistent===null&&group.locations.length>1&&h('p',null,T('仍有节点缺少当前内容核验。'))))),
          error&&h('p',{role:'alert',className:'infra-error'},domainDiagnostic(error)),
          recipe&&h('section',{className:'infra-card'},h('h3',null,T('兼容栈支持配方')),h('form',{onSubmit:async e=>{e.preventDefault();if(await act('stack-save',recipe))setRecipe(null)}},
            h('div',{className:'infra-form-grid'},field(T('配方ID'),recipe.recipe.id,v=>updateRecipe('id',v),{required:true}),field(T('配方名称'),recipe.recipe.label,v=>updateRecipe('label',v),{required:true}),field(T('厂商/维护者'),recipe.recipe.vendor,v=>updateRecipe('vendor',v),{required:true}),
              options(T('硬件平台'),recipe.recipe.platform,v=>{updateRecipe('platform',v);if(v!=='cuda'&&recipe.recipe.image_probe_profile==='sglang_ngram')updateRecipe('image_probe_profile','standard');updateRecipe('device_templates',v==='musa'?['/dev/mtgpu.{index}']:v==='ascend'?['/dev/davinci{index}']:[]);updateRecipe('shared_devices',[]);updateRecipe('attention_backends',v==='cuda'?['triton','torch_native']:['torch_native'])},[['cuda','NVIDIA CUDA'],['musa',T('摩尔线程 MUSA')],['ascend',T('昇腾 CANN')]]),
              options(T('CPU架构'),recipe.recipe.architecture,v=>updateRecipe('architecture',v),[['x86_64','x86_64'],['aarch64','aarch64']]),options(T('引擎'),recipe.recipe.engine,v=>{updateRecipe('engine',v);updateRecipe('image_probe_profile','standard');updateRecipe('attention_backends',v==='vllm'?['auto','torch_native']:['torch_native'])},[['sglang','SGLang'],['vllm',T('vLLM / 平台扩展镜像')]]),
              field(T('支持的model_type（逗号分隔）'),recipe.recipe.model_types.join(','),v=>updateRecipe('model_types',csv(v)),{required:true}),field(T('最低驱动版本（可留空）'),recipe.recipe.minimum_driver,v=>updateRecipe('minimum_driver',v)),field(T('注意力后端（逗号分隔）'),recipe.recipe.attention_backends.join(','),v=>updateRecipe('attention_backends',csv(v))),field(T('镜像内 Python 模块目录（冒号分隔，可留空）'),recipe.recipe.python_path??'',v=>updateRecipe('python_path',v.trim()||null)),
              field(T('支持量化方式（逗号分隔，默认none）'),(recipe.recipe.quantizations??['none']).join(','),v=>updateRecipe('quantizations',csv(v))),
              field(T('单设备节点模板（逗号分隔）'),recipe.recipe.device_templates.join(','),v=>updateRecipe('device_templates',csv(v))),field(T('共享控制设备（逗号分隔）'),recipe.recipe.shared_devices.join(','),v=>updateRecipe('shared_devices',csv(v))),field(T('官方/厂商支持资料URL'),recipe.recipe.evidence_url,v=>updateRecipe('evidence_url',v),{type:'url',required:true})),
            h('fieldset',null,h('legend',null,T('兼容栈声明能力')),...['chat','completions','logprobs','tensor_parallel','pd'].map(capability=>h('label',{key:capability,className:'infra-check'},h('input',{type:'checkbox',checked:recipe.recipe.capabilities.includes(capability),disabled:busy,onChange:e=>{const enabled=e.target.checked;updateRecipe('capabilities',enabled?[...recipe.recipe.capabilities,capability]:recipe.recipe.capabilities.filter(c=>c!==capability));if(capability==='pd'&&!enabled&&recipe.recipe.image_probe_profile==='sglang_pd')updateRecipe('image_probe_profile','standard')}}),capability))),
            recipe.recipe.engine==='sglang'&&(recipe.recipe.platform==='cuda'||recipe.recipe.capabilities.includes('pd'))&&
              options(T('镜像核验方案'),recipe.recipe.image_probe_profile??'standard',v=>updateRecipe('image_probe_profile',v),[
                ['standard',T('基础核验')],...(recipe.recipe.platform==='cuda'?[['sglang_ngram',T('核对 SGLang NGRAM 推测解码')]]:[]),
                ...(recipe.recipe.capabilities.includes('pd')?[['sglang_pd',T('SGLang PD完整导入核验')]]:[])]),
            recipe.recipe.image_probe_profile==='sglang_pd'&&h('p',{className:'infra-meta'},T('完整导入核验使用无GPU、无网络容器，最多2核、4 GiB内存和150秒；只验证导入及映射行为，不代表推理通过。')),
            recipe.recipe.engine==='vllm'&&options(T('镜像核验方案'),recipe.recipe.image_probe_profile??'standard',v=>updateRecipe('image_probe_profile',v),
              [['standard',T('基础核验')],['vllm_parallel',T('核对 vLLM 并行启动参数')]]),
            h('fieldset',null,h('legend',null,T('镜像依赖精确版本（按支持资料填写）')),...(recipe.recipe.runtime_versions??[]).map((c,i)=>h('div',{key:i,className:'infra-form-grid'},options(T('依赖包'),c.package,v=>updateRecipe('runtime_versions',recipe.recipe.runtime_versions.map((r,j)=>j===i?{...r,package:v}:r)),[['torch','Torch'],['torch_musa','Torch MUSA'],['torch_npu','Torch NPU'],['sglang','SGLang'],['vllm','vLLM']]),field(T('精确版本'),c.version,v=>updateRecipe('runtime_versions',recipe.recipe.runtime_versions.map((r,j)=>j===i?{...r,version:v}:r))),btn(T('移除此约束'),()=>updateRecipe('runtime_versions',recipe.recipe.runtime_versions.filter((_,j)=>j!==i)),busy))),btn(T('增加依赖约束'),()=>updateRecipe('runtime_versions',[...(recipe.recipe.runtime_versions??[]),{package:'torch',version:''}]),busy)),
            h('label',null,T('支持条件与版本说明'),h('textarea',{value:recipe.recipe.evidence_note,required:true,minLength:10,onChange:e=>updateRecipe('evidence_note',e.target.value)})),
            h('div',{className:'infra-actions'},h('button',{type:'submit',disabled:busy,className:'infra-primary'},T('保存兼容栈')),btn(T('取消'),()=>setRecipe(null),busy)))),
          form&&h('section',{className:'infra-card'},h('h3',null,form.kind==='model'?T('模型登记'):T('镜像登记')),h('form',{onSubmit:async e=>{e.preventDefault();if(await act('save',form)){setForm(null);setResolved(null)}}},
            h('div',{className:'infra-form-grid'},field(T('资产ID'),form.asset_id,v=>set('asset_id',v),{required:true,pattern:'[A-Za-z0-9_-]+'}),field(T('显示名称'),form.label,v=>set('label',v),{required:true}),options(T('目标服务器'),form.server_id,v=>set('server_id',v),servers.map(s=>[s.id,s.label])),
              options(T('资源来源'),form.source.kind,v=>setSource('kind',v),form.kind==='model'?[['huggingface',T('下载固定模型版本')],['existing',T('导入节点现有目录')]]:[['oci',T('下载固定OCI镜像')],['existing',T('导入节点现有镜像ID')]]),
              field(form.source.kind==='huggingface'?T('模型组织/仓库'):form.source.kind==='oci'?T('镜像仓库@sha256摘要'):form.kind==='model'?T('目标节点模型绝对目录'):T('完整sha256镜像ID'),form.source.location,v=>setSource('location',v),{required:true}),
              field(T('最大资源大小 GiB'),form.max_bytes/1024**3,v=>set('max_bytes',Math.round(Number(v)*1024**3)),{type:'number',min:.001,step:'any'}),
              form.kind==='image'&&options(T('兼容栈配方'),form.stack_id??'',v=>set('stack_id',v),[['',T('请选择配方')],...data.stacks.map(s=>[s.recipe.id,s.recipe.label])])),
            form.source.kind==='huggingface'&&h('section',null,options(T('模型仓库入口'),form.source.endpoint,v=>setSource('endpoint',v),[['https://huggingface.co','Hugging Face'],['https://hf-mirror.com',T('HF镜像站')]]),
              field(T('固定40位revision'),form.source.revision,v=>setSource('revision',v)),btn(T('解析当前版本与大小'),async()=>{const r=await act('resolve-model',{server_id:form.server_id,repository:form.source.location,endpoint:form.source.endpoint,revision:form.source.revision||'main'});if(r){setForm(f=>({...f,source:{...f.source,revision:r.revision}}));setResolved(r)}},busy||!form.source.location),
              resolved&&h('p',null,T('固定版本 ')+resolved.revision+' · '+resolved.files.length+T('个文件 · ')+(resolved.bytes/1024**3).toFixed(3)+T(' GiB。保存前核对来源；不会立即下载。'))),
            form.source.kind==='oci'&&btn(T('解析镜像版本与摘要'),async()=>{const r=await act('resolve-image',{server_id:form.server_id,reference:form.source.location});if(r?.candidates?.length)setSource('location',r.candidates[0].location);else if(r?.source==='local'&&r.image_id)setForm(f=>({...f,source:{kind:'existing',location:r.image_id}}))},busy||!form.source.location),
            form.kind==='image'&&h('fieldset',null,h('legend',null,T('固定运行依赖')),
              h('label',null,h('input',{type:'checkbox',disabled:busy,checked:!!form.runtime_packages,onChange:e=>
                set('runtime_packages',e.target.checked?{container_id:'',image_id:form.source.kind==='existing'?form.source.location:'',
                  site_packages:'',entries:[],max_bytes:64*1024**2,manifest_sha256:''}:null)}),T('复用现有容器中的 Python 包')),
              form.runtime_packages&&h('div',{className:'infra-form-grid'},
                field(T('来源容器完整 ID'),form.runtime_packages.container_id,v=>setPackage('container_id',v),{required:true}),
                field(T('基础镜像完整 ID'),form.runtime_packages.image_id,v=>setPackage('image_id',v),{required:true}),
                field(T('容器内 Python 包目录'),form.runtime_packages.site_packages,v=>setPackage('site_packages',v),{required:true}),
                field(T('运行依赖大小上限 MiB'),form.runtime_packages.max_bytes/1024**2,v=>setPackage('max_bytes',Math.round(Number(v)*1024**2)),{type:'number',min:0.001,max:512,step:'any'}),
                h('label',null,h('input',{type:'checkbox',disabled:busy,checked:form.runtime_packages.include_wheel_records===true,
                  onChange:e=>setPackage('include_wheel_records',e.target.checked)}),T('为已选文件生成 wheel 安装清单（RECORD）')),
                h('label',null,T('包文件或目录名（每行一个）'),h('textarea',{required:true,disabled:busy,defaultValue:form.runtime_packages.entries.join('\n'),
                  onChange:e=>setPackage('entries',e.target.value.split('\n').map(n=>n.trim()).filter(Boolean))})),
                btn(T('核对依赖清单'),previewPackages,busy||!form.runtime_packages.entries.length),
                form.runtime_packages.manifest_sha256&&h('code',null,form.runtime_packages.manifest_sha256))),
            h('div',{className:'infra-actions'},h('button',{type:'submit',disabled:busy||!!form.runtime_packages&&!form.runtime_packages.manifest_sha256,className:'infra-primary'},T('保存资产登记')),btn(T('取消'),()=>setForm(null),busy)))),
          h('section',{className:'infra-card'},h('h3',null,T('节点资产')),!data.assets.length&&h('p',null,T('尚无新增节点资产；已有本机资产仍可在部署方案中选择。')),
            ...data.assets.map(a=>{
              const operation=a.operation_id&&data.operations.find(o=>o.id===a.operation_id&&(o.asset_id==null||o.asset_id===a.asset_id))
              const progress=downloadProgress(operation?.node?.progress)
              const retry=a.status==='failed'&&downloadRetry(data.operations.find(o=>o.asset_id===a.asset_id&&o.revision===a.revision))
              return h('section',{key:a.asset_id,className:'infra-card'},h('h3',null,a.label+' · '+(a.kind==='model'?T('模型'):T('镜像'))),h('p',null,a.server_id+' · '+(assetStates[a.status]??a.status)+T(' · 登记版本 ')+a.revision),h('p',{className:'infra-meta'},a.source.location+(a.source.revision?' / '+a.source.revision:'')),
              a.prepared&&h('p',null,T('核验身份 ')+(a.prepared.digest??a.prepared.manifest?.digest)+' · '+((a.prepared.bytes??a.prepared.manifest?.bytes??0)/1024**3).toFixed(3)+' GiB'),
              ...(a.kind==='image'&&a.prepared?.environment?.probe_profile==='sglang_pd'
                ? [[T('PD映射完整导入：'),'sglang_rdma_map_import'],[T('模型配置导入：'),'transformers_config_import'],
                   [T('采样模块导入：'),'sglang_sampling_import'],[T('结构化输出模块导入：'),'xgrammar_import'],
                   [T('PD服务启动命令：'),'sglang_server_help'],[T('服务运行时导入：'),'sglang_runtime_import'],
                   [T('所选模型类导入：'),'sglang_model_class_import']].map(([label,check])=>{
                    const passed=a.prepared.environment.cli_checks?.[check]
                    const skipped=a.prepared.environment.cli_diagnostics?.[check]?.status==='not_checked'
                    return h('p',{key:check,className:'infra-meta'},label+(passed===true?T('通过'):passed===false&&!skipped?T('未通过'):T('尚未核验')))
                  }) : []),
              a.prepared?.acquisition&&h('p',{className:'infra-meta'},a.prepared.acquisition==='reused'?T('已复用节点资产'):T('已从固定来源下载')),
              progress&&h('p',{className:'infra-meta'},progress),
              retry&&h('p',{className:'infra-meta'},retry),
              a.runtime_packages&&h('details',null,h('summary',null,T('固定运行依赖')),h('pre',null,JSON.stringify(a.runtime_packages,null,2))),
              deviceCheck(a),
              a.operator_registration&&h(OperatorRegistration,{key:[a.server_id,a.asset_id,a.revision,a.operator_registration.expected_image_digest,a.operator_registration.expected_runtime_packages_sha256].join('/'),asset:a,disabled:busy}),
              h('div',{className:'infra-actions'},!a.operation_id&&a.status!=='ready'&&btn(a.source.kind==='existing'?T('核验并导入'):T('本地优先准备'),()=>act('prepare',{asset_id:a.asset_id,expected_revision:a.revision,request_id:crypto.randomUUID()}),busy,true),
                !a.operation_id&&a.source.kind!=='existing'&&btn(T('仅核验节点缓存'),()=>act('prepare',{asset_id:a.asset_id,expected_revision:a.revision,request_id:crypto.randomUUID(),acquisition:'local_only'}),busy),
                !a.operation_id&&btn(T('编辑登记'),()=>setForm({request_id:crypto.randomUUID(),expected_revision:a.revision,asset_id:a.asset_id,server_id:a.server_id,kind:a.kind,label:a.label,source:a.source,max_bytes:a.max_bytes,stack_id:a.stack_id,runtime_packages:a.runtime_packages}),busy),
                a.operation_id&&btn(T('核对原准备操作'),()=>act('refresh',{operation_id:a.operation_id}),busy),a.operation_id&&btn(T('请求取消原操作'),()=>act('cancel',{operation_id:a.operation_id}),busy),
                a.kind==='model'&&operation?.status==='unknown'&&btn(T('核对已退出的下载任务'),()=>act('reconcile',{operation_id:a.operation_id}),busy),a.kind==='model'&&btn(T('匹配兼容栈'),async()=>{const v=await act('match',{server_id:a.server_id,asset_id:a.asset_id,capabilities:['chat','completions']});if(v)setMatches(v)},busy)))
            })),
          (data.proposals??[]).length>0&&h('section',{className:'infra-card'},h('h3',null,T('登记提案')),...data.proposals.map(proposalCard)),
          matches&&h('section',{className:'infra-card'},h('h3',null,T('当前节点兼容候选')),...matches.candidates.map(c=>h('section',{key:c.id},h('strong',null,c.label+' · '+(c.matched?T('硬约束匹配'):T('未满足条件'))+' · '+(c.verification==='historical_runtime'?T('同类任务已有验收证据'):T('仅资料声明支持'))),h('p',null,[...c.reasons,...c.unknown,c.note].join('；')),h('a',{href:c.evidence_url,target:'_blank',rel:'noreferrer'},T('支持资料'))))),
          data.stacks.length>0&&h('section',{className:'infra-card'},h('h3',null,T('兼容栈登记')),...data.stacks.map(s=>h('section',{key:s.recipe.id},h('strong',null,s.recipe.label+' · '+s.recipe.platform+' / '+s.recipe.engine),h('p',null,s.recipe.evidence_note),btn(T('编辑兼容栈'),()=>setRecipe({expected_revision:s.revision,recipe:s.recipe}),busy)))),
          data.operations.length>0&&h('section',{className:'infra-card'},h('h3',null,T('下载与核验操作')),...data.operations.map(o=>{
            const progress=downloadProgress(o.node?.progress)
            const retry=downloadRetry(o)
            return h('details',{key:o.id},h('summary',null,o.asset_id+' · '+(assetStates[o.status]??o.status),progress&&' · '+progress),
              retry&&h('p',{className:'infra-meta'},retry),
              h('pre',null,JSON.stringify(o.node??{operation_id:o.id},(key,value)=>
                ['received_bytes','downloaded_bytes','expected_bytes'].includes(key)&&!validByteCount(value)?undefined:value,2)))
          })))
      }
      function DockerControl({server,onOpenTask}) {useLocale();
        const [data,setData]=useState(null),[busy,setBusy]=useState(false),[error,setError]=useState('')
        const isolation=data?.image_storage?.isolation
        const onDataDisk=isolation?isolation.docker_root_on_data_disk:data?.daemon?.data_disk
        const external=isolation?.observed_external_containers
        const observed=isolation?.status==='external_containers_observed'&&Number.isSafeInteger(external)&&external>0
        async function refresh(){setBusy(true);setError('');try{setData(await rpc('asset-docker-inventory',{server_id:server.id}))}catch(e){setError(e.message)}finally{setBusy(false)}}
        useEffect(()=>{setData(null);setError('')},[server.id,server.revision])
        return h('details',{className:'infra-card'},h('summary',null,T('Docker 镜像与容器')),btn(T('读取 Docker 状态'),refresh,busy||!server.enabled),
          error&&h('p',{role:'alert',className:'infra-error'},error),data&&h('section',null,
            h('p',null,'Docker '+data.daemon.version+' · '+T(onDataDisk===true?'数据盘':onDataDisk===false?'系统盘':'存储位置未核验')),
            h('p',{className:'infra-meta'},T(data.management_boundary)),
            h('section',{'aria-label':T('镜像存储隔离')},
              h('h4',null,T('镜像存储隔离')),
              h('p',null,T(observed?'已观察到外部容器':'运行时独占性未核验')),
              isolation&&h('p',null,T('盘点范围')+' · '+T(isolation.inventory_complete===true?'盘点完整':'盘点不完整')+' · '+T('已观察到的外部容器数')+' '+(Number.isSafeInteger(external)&&external>=0?external:'—')),
              isolation&&h('p',null,T(/^[a-f0-9]{64}$/.test(isolation.daemon_identity_sha256??'')?'已记录 Docker 服务身份摘要':'Docker 服务身份待核验')),
              h('p',{className:'infra-meta'},T('独占运行时须核对专用端点、镜像内容仓和快照存储。'))),
            data.image_storage?.shared_images_preserved===true&&h('p',{className:'infra-meta'},T('镜像由节点 Docker 保存。回收任务容器和工作目录后，共享镜像仍占用节点存储。')),
            ...data.containers.map(c=>h('section',{key:c.id},h('p',null,c.name+' · '+c.state+' · '+(c.owned?T('本项目 / ')+c.task_id:T('外部容器，仅查看'))),
              c.owned&&c.task_id&&onOpenTask&&btn(T('查看所属任务'),()=>onOpenTask(c),busy))),
            h('details',null,h('summary',null,T('镜像 ')+data.images.length+T(' 项')),...data.images.map(i=>h('p',{key:i.Id},(i.RepoTags??[]).join(', ')+' · '+i.Id+' · '+(i.Size/1024**3).toFixed(2)+' GiB')))))
      }
      function validOperatorShape(template,shape){
        return Array.isArray(shape)&&shape.length===2&&shape.every(n=>Number.isSafeInteger(n)&&n>0)&&
          shape[0]<=8192&&shape[1]<=16384&&shape[0]*shape[1]<=8388608&&(template!=='swiglu_bf16_cuda'||shape[1]%16===0)
      }
      function SoftwareRecipeForm({onSaved,profiles=[]}) {useLocale();
        const [retiring,setRetiring]=useState(null)
        const [models,setModels]=useState([]),[modelId,setModelId]=useState('')
        const [rows,setRows]=useState('2048'),[width,setWidth]=useState('4096')
        const [servers,setServers]=useState([]),[node,setNode]=useState(''),[images,setImages]=useState([]),[image,setImage]=useState(''),[template,setTemplate]=useState('http_metrics'),[id,setId]=useState(''),[label,setLabel]=useState(''),[python,setPython]=useState('/usr/bin/python3'),[error,setError]=useState(''),[busy,setBusy]=useState(false)
        useEffect(()=>{let active=true;rpc('resource-catalog',{}).then(v=>{if(active){setServers(v.servers);setNode(v.servers[0]?.id??'')}}).catch(e=>setError(e.message));return()=>{active=false}},[])
        useEffect(()=>{let active=true;setModelId('');rpc('asset-catalog',{}).then(v=>{if(active)setModels(v.assets.filter(a=>a.server_id===node&&a.kind==='model'&&a.status==='ready'))}).catch(e=>{if(active)setError(e.message)});return()=>{active=false}},[node])
        useEffect(()=>{let active=true;setImages([]);setImage('');setError('');if(node)rpc('asset-docker-inventory',{server_id:node}).then(v=>{if(active){setImages(v.images);setImage(v.images[0]?.Id??'');setError('')}}).catch(e=>{if(active)setError(e.message)});return()=>{active=false}},[node])
        const swiglu=template==='swiglu_bf16_cuda',isBf16=['rmsnorm_bf16_cuda','rmsnorm_bf16_musa'].includes(template)||swiglu,shape=[Number(rows),Number(width)]
        const validShape=validOperatorShape(template,shape)
        const input=(name,value,change,options={})=>h('label',null,name,h('input',{value,required:true,disabled:busy,onChange:e=>change(e.target.value),...options}))
        return h('details',{className:'infra-card'},h('summary',null,T('登记软件验证配方')),h('p',null,T('固定节点、已有镜像、镜像内解释器与独立检查。自定义编译配方也可通过业务 CLI 登记。')),
          h('form',{onSubmit:async e=>{e.preventDefault();if(isBf16&&!validShape)return;setBusy(true);setError('');try{await rpc('workbench-save-profile',{expected_revision:0,recipe:{id,label,server_id:node,image_digest:image,python,template,timeout:template==='pd_vllm_shared'?600:120,...isBf16?{benchmark_shape:shape}:{},...template==='pd_vllm_shared'?{model_asset_id:modelId}:{}}});await onSaved()}catch(e){setError(e.message)}finally{setBusy(false)}}},
            input(T('配方ID'),id,setId),input(T('配方名称'),label,setLabel),h('label',null,T('已登记服务器'),h('select',{value:node,disabled:busy,onChange:e=>setNode(e.target.value)},...servers.map(s=>h('option',{key:s.id,value:s.id},s.label)))),
            h('label',null,T('节点已有固定镜像'),h('select',{value:image,disabled:busy,onChange:e=>setImage(e.target.value)},...images.map(i=>h('option',{key:i.Id,value:i.Id},(i.RepoTags??[]).join(', ')+' · '+i.Id.slice(7,19))))),
            input(T('镜像内 Python 绝对路径'),python,setPython),h('label',null,T('独立验证模板'),h('select',{value:template,disabled:busy,onChange:e=>setTemplate(e.target.value)},h('option',{value:'http_metrics'},T('推理评测指标脚本')),h('option',{value:'cpu_profile'},'CPU profiling'),h('option',{value:'gpu_profile_cuda'},T('CUDA 热点采集')),h('option',{value:'gpu_profile_musa'},T('MUSA 热点采集')),h('option',{value:'rmsnorm_cuda'},T('CUDA RMSNorm 数值与性能')),h('option',{value:'rmsnorm_torch'},T('PyTorch RMSNorm 候选')),h('option',{value:'rmsnorm_musa'},T('MUSA RMSNorm 候选')),h('option',{value:'rmsnorm_bf16_cuda'},T('CUDA BF16 RMSNorm 数值与性能')),h('option',{value:'rmsnorm_bf16_musa'},T('MUSA BF16 RMSNorm 数值与性能')),h('option',{value:'swiglu_bf16_cuda'},T('CUDA BF16 SwiGLU 数值与性能')),h('option',{value:'pd_vllm_shared'},T('vLLM 0.8.5 同机1P1D KV复用验证')))),
            isBf16&&h('section',null,input(T('服务热点输入行数'),rows,setRows,{type:'number',min:1,max:8192}),input(swiglu?T('拼接后 gate 与 up 的总宽度'):T('服务热点输入宽度'),width,setWidth,{type:'number',min:swiglu?16:1,max:16384,step:swiglu?16:1}),
              h('p',{className:'infra-meta'},swiglu?T('按服务 trace 填写拼接输入的行数与总宽度。总宽度须为 16 的倍数，最多 8388608 个元素。'):T('按服务 trace 中的 BF16 主输入填写二维形状，最多 8388608 个元素。'))),
            template==='pd_vllm_shared'&&h('section',null,h('label',null,T('本节点已核验模型'),h('select',{required:true,value:modelId,disabled:busy,onChange:e=>setModelId(e.target.value)},h('option',{value:''},T('请选择模型')),...models.map(m=>h('option',{key:m.asset_id,value:m.asset_id},m.label)))),h('p',{className:'infra-meta'},T('使用上游 SharedStorageConnector 的调试路径，验证实际KV存取和输出一致性；不建立在线或跨机器PD服务。'))),
            h('p',{className:'infra-meta'},T('指标脚本验证统计口径；CUDA和MUSA模板验证数值与固定形状性能。GPU任务启动前检查配额与占用。')),
            h('button',{type:'submit',disabled:busy||!image||(isBf16&&!validShape),className:'infra-primary'},T('保存软件配方'))),
          profiles.length>0&&h('details',null,h('summary',null,T('已登记软件配方')),
            ...profiles.map(p=>h('section',{key:p.id},h('p',null,p.label+' · '+p.id+' · '+p.server_id+' · v'+p.revision),
              btn(T('退役软件配方'),()=>{setError('');setRetiring(p)},busy||!p.profile_digest))),
            retiring&&h('section',{'aria-label':T('确认配方退役')},h('strong',null,retiring.id+' · '+retiring.server_id+' · v'+retiring.revision),
              h('p',null,T('退役后停止使用此登记创建任务，已清理任务的源码和结果继续保留。')),
              btn(T('取消'),()=>setRetiring(null),busy),
              btn(T('确认配方退役'),async()=>{
                setBusy(true);setError('')
                try{
                  await rpc('workbench-retire-profile',{profile_id:retiring.id,expected_revision:retiring.revision,expected_digest:retiring.profile_digest})
                  await onSaved();setRetiring(null)
                }catch(e){setError(e.message)}finally{setBusy(false)}
              },busy),
              error&&btn(T('重新读取配方'),async()=>{
                setBusy(true)
                try{await onSaved();setRetiring(null);setError('')}catch(e){setError(e.message)}finally{setBusy(false)}
              },busy))),
          error&&h('p',{role:'alert',className:'infra-error'},domainDiagnostic(error)))
      }
      const prepChecks = localizedMap({authority:'节点授权',executor:'节点执行器',observation:'整机观测',devices:'所选设备',model:'模型资产',image:'镜像资产',server_cli:'服务命令入口',router_cli:'路由命令入口',sglang_runtime_import:'服务运行时导入',sglang_model_class_import:'所选模型类导入'})
      const prepActions = localizedMap({register_server:'登记该节点',review_policy:'核对节点权限和配额',prepare_executor:'核验并启用执行器',verify_node:'重新核验节点身份和目录',refresh_observation:'刷新整机观测',check_selected_gpus:'检查所选卡号及显存',wait_for_idle_gpus:'等待所选设备空闲',register_asset:'登记节点上的资产',verify_local_asset:'核验本地资产',settle_asset_operation:'核对原资产操作',complete_runtime_recipe:'补全运行配方',verify_image_cli:'检查镜像命令入口',fix_image_dependencies:'补齐镜像依赖',verify_on_idle_gpu:'使用空闲卡核验入口',align_image_flags:'核对配方与镜像参数',verify_runtime_import:'核验服务运行时',verify_model_import:'选择当前模型并核验模型类'})
      const prepStates = localizedMap({passed:'已核验',blocked:'需处理',unknown:'待核验'})
      const distributedStates = localizedMap({draft:'待审阅',starting:'启动中',running:'执行中',stopping:'正在停止',stopped:'已停止',failed:'失败',unknown:'需要核对'})
      const coldStartStates=localizedMap({boot:'进程启动中',loading:'加载中',ready:'就绪',failed:'失败'})
      const missingDependencies=row=>['missing_modules','missing_libraries','missing_distributions','incompatible_imports'].flatMap(key=>row[key]??[])
      const capacityChecks=localizedMap({measure_state_pool:'核对线性状态池的实际槽数和数据类型',measure_draft_buffers:'测量推测解码缓冲区',inspect_cache_layout:'核验模型缓存布局',inspect_attention_sharding:'核验注意力头的分片方式',test_shorter_context:'用较短上下文复验单请求',test_lower_concurrency:'降低请求槽位上限后复测',review_weight_placement:'核对权重分片与静态预算',measure_rank_peaks:'记录每个 rank 的启动和推理峰值'})
      const shardIssues=localizedMap({unsupported_parallel_recipe:'此布局需要单组 TP 的原生 K/V 配方。',verify_assets:'请核验两端模型清单与固定镜像。',
        shared_aux_slot_without_sender:'TP4 → TP2 的原版辅助消息没有发送 rank。请为支持的 BF16 纯 KV 模型新建带来源编号的双端配方，或选择可用的等宽 TP。',
        verify_model_class:'请核验 SGLang 0.5.17 支持的原生模型类。',verify_full_kv_geometry:'请核对完整注意力层、头数及额外缓存状态。',
        unsupported_cache_layout:'此模型类的跨宽分片需要单独核验 KV 和其他状态。',
        different_model:'两端的模型清单或配置不一致。',different_runtime:'两端的镜像或运行环境摘要不一致。',
        incompatible_head_shards:'查询头或 KV 头无法按所选 TP 宽度分片或复制。'})
      function plannedPhysicalSources(layout){
        const connector=layout.connector,physical=connector?.source_rank_by_target
        const cards=role=>layout.roles?.[role]?.gpu_ids
        const validCards=ids=>Array.isArray(ids)&&ids.length>0&&ids.length<=8&&new Set(ids).size===ids.length&&ids.every(n=>Number.isSafeInteger(n)&&n>=0)
        if(connector?.status!=='replicated'||!validCards(cards('prefill'))||!validCards(cards('decode')))return false
        const sources=cards('prefill').length,targets=cards('decode').length,heads=layout.kv_heads
        if(!Number.isSafeInteger(heads)||heads<1||heads>=sources||sources%heads!==0||sources>=targets||targets%sources!==0||
          !Number.isSafeInteger(connector.head_dim)||connector.head_dim<1||connector.head_dim>65536||
          !Array.isArray(physical)||physical.length!==targets||!Array.isArray(layout.routes)||layout.routes.length!==targets)return false
        const copies=sources/heads,fanout=targets/sources
        if(!Array.isArray(connector.slices)||connector.slices.length!==targets*copies)return false
        return layout.routes.every((row,target)=>{
          const head=Math.floor(target/(targets/heads)),source=Math.floor(target/fanout)
          return row?.decode_rank===target&&physical[target]===source&&row.head_start===head&&row.head_end===head+1&&
            Array.isArray(row.prefill_ranks)&&row.prefill_ranks.length===copies&&row.prefill_ranks.every((rank,i)=>rank===head*copies+i&&
              connector.slices.some(s=>s?.prefill_rank===rank&&s.decode_rank===target&&s.source_offset_elements===0&&
                s.destination_offset_elements===0&&s.elements===connector.head_dim))
        })
      }
      function shardDetails(layout){
        if(!layout||layout.basis!=='static')return null
        const range=(start,end)=>start===end-1?String(start):start+'–'+(end-1)
        const rank=(role,id)=>role+' '+id+' (GPU '+layout.roles[role].gpu_ids[id]+')'
        const raw=layout.connector,connector=['aligned','replicated','incompatible','unavailable'].includes(raw?.status)?raw:null
        const validRange=span=>Array.isArray(span)&&span.length===2&&span.every(Number.isSafeInteger)&&span[0]>=0&&span[0]<span[1]
        const validRank=(role,id)=>Number.isSafeInteger(id)&&id>=0&&Number.isSafeInteger(layout.roles?.[role]?.gpu_ids?.[id])
        const physical=raw?.source_rank_by_target
        const validRoutes=(physical===undefined||plannedPhysicalSources(layout))&&validRange([layout.layer_start,layout.layer_end])&&Array.isArray(layout.routes)&&layout.routes.length>0&&
          layout.routes.every(row=>row&&validRange([row.head_start,row.head_end])&&validRank('decode',row.decode_rank)&&
            Array.isArray(row.prefill_ranks)&&row.prefill_ranks.length>0&&row.prefill_ranks.every(id=>validRank('prefill',id)))
        const slices=validRoutes&&physical?connector.slices.filter(s=>s.prefill_rank===physical[s.decode_rank]):connector?.slices
        const conflict=connector?.conflict,showConflict=conflict&&Number.isSafeInteger(conflict.prefill_rank)&&Number.isSafeInteger(conflict.decode_rank)&&
          validRange(conflict.required_heads)&&validRange(conflict.source_heads)
        return h('details',null,h('summary',null,T('非等宽 TP 的 KV 分片规划')),
          layout.matches_saved_layout===false&&h('p',null,T('当前核验结果与保存草稿时的分片记录不同。')),
          layout.saved_layout&&h('details',null,h('summary',null,T('保存草稿时的分片记录')),shardDetails(layout.saved_layout)),
          layout.status!=='planned'||!validRoutes?h('p',null,shardIssues[layout.reason]??T('核验模型缓存布局')):
          h('div',null,h('p',null,layout.architecture+' · '+T('适用层')+' '+range(layout.layer_start,layout.layer_end)),
            connector&&h('p',null,T('Mooncake 头切片几何')+' · '+T(connector.status==='unavailable'?'需要核对模型每头的元素数':connector.status==='incompatible'?'原版连接器无法覆盖该头区间':connector.status==='replicated'?'存在副本，实际发送者和接收者需按请求确认':'源和目标的切片边界对齐'),
              showConflict&&' · Prefill '+conflict.prefill_rank+' → Decode '+conflict.decode_rank+' · '+T('要求的头区间')+' '+range(...conflict.required_heads)+' · '+T('连接器源区间')+' '+range(...conflict.source_heads)),
            evidenceSha(connector?.connector_sha256)&&h('p',{className:'infra-meta'},T('此规划适用的连接器源码 SHA256')+' · ',h('code',null,connector.connector_sha256)),
            connector?.status==='aligned'&&connector.request_blocker==='shared_aux_slot_without_sender'&&h('p',null,shardIssues.shared_aux_slot_without_sender),
            Array.isArray(slices)&&slices.every(s=>s&&['prefill_rank','decode_rank','source_offset_elements','destination_offset_elements','elements'].every(k=>Number.isSafeInteger(s[k])&&s[k]>=0))&&h('details',null,h('summary',null,T('每个 token、每层的单个 K 或 V 缓冲区')),
              h('ul',null,...slices.map(s=>h('li',{key:s.prefill_rank+'-'+s.decode_rank},'Prefill '+s.prefill_rank+' → Decode '+s.decode_rank+' · '+
                T('源偏移 / 目标偏移 / 元素数')+' '+s.source_offset_elements+' / '+s.destination_offset_elements+' / '+s.elements+
                (connector.declared_element_bytes?' · '+T('按模型声明类型估算的字节数')+' '+s.elements*connector.declared_element_bytes:''))))),
            h('p',null,T('每行覆盖 K 和 V。多个 Prefill rank 表示同一头的候选副本，实际发送者需按请求核验。')),
            h('ul',null,...layout.routes.map(row=>h('li',{key:row.decode_rank+'-'+row.head_start},'KV '+range(row.head_start,row.head_end)+' · '+
              (physical?T('规划发送者')+' '+rank('prefill',physical[row.decode_rank])+' → '+rank('decode',row.decode_rank)+' · '+
                T('持有该头的 Prefill rank')+' '+row.prefill_ranks.join(', '):row.prefill_ranks.map(id=>rank('prefill',id)).join(' / ')+' → '+rank('decode',row.decode_rank)))))))
      }
      function capacityDetails(advice){
        if(!advice)return null
        const gib=value=>(value/1024**3).toFixed(2)+' GiB'
        return h('details',{className:'infra-capacity'},
          h('summary',null,T('每卡容量规划')),
          advice.basis==='historical_model_estimate'&&h('p',{className:'infra-meta'},T('来源为历史模型核验，当前资产需重新核对')+' · '+advice.operation_id),
          advice.tensor_ranks&&h('p',null,'TP '+advice.tensor_ranks+' · DP '+advice.dp_groups+' · EP '+advice.ep_size+' · Attention TP '+advice.attention_tp_size),
          Number.isFinite(advice.mem_fraction_static)&&h('p',null,T(advice.fraction_source==='static_recipe_default'?'草稿默认静态显存比例':'草稿登记的静态显存比例')+' · '+advice.mem_fraction_static),
          Number.isFinite(advice.observed_min_free_mib)&&h('p',null,T('所选卡最小实测空闲显存')+' · GPU '+advice.limiting_gpu_id+' · '+advice.observed_min_free_mib+' MiB'),
          Number.isFinite(advice.static_budget_bytes)&&h('p',null,T('按方案比例估算的静态预算')+' · '+gib(advice.static_budget_bytes)),
          Number.isFinite(advice.even_shard_weight_bytes)&&h('p',null,T('权重均分参考值')+' · '+gib(advice.even_shard_weight_bytes)),
          Number.isFinite(advice.single_request_full_kv_bytes_per_rank_fp16)&&h('p',null,T('一个完整上下文的 KV 估算（FP16/BF16）')+' · '+advice.context_length+' tokens · '+gib(advice.single_request_full_kv_bytes_per_rank_fp16)),
          advice.linear_state&&h('p',null,T('每个线性状态槽的估算')+' · '+(advice.linear_state.estimated_bytes_per_rank_per_slot/1024**2).toFixed(2)+' MiB · '+advice.linear_state.conv_dtype_assumption+' / '+advice.linear_state.temporal_dtype_requested),
          Number.isInteger(advice.suggested_probe_context_length)&&h('p',null,T('建议复验上下文上限')+' · '+advice.suggested_probe_context_length+' tokens'),
          Number.isInteger(advice.suggested_probe_request_cap)&&h('p',null,T('建议复验请求槽位上限')+' · '+advice.suggested_probe_request_cap),
          h('ul',null,...(advice.next_checks??[]).map(key=>h('li',{key},capacityChecks[key]??prepActions[key]??key))))
      }
      function historicalProbeDetails(probe) {
        if(probe?.scope!=='historical')return null
        return h('details',{className:'infra-probe-history'},
          h('summary',null,T('上次单卡镜像核验')),
          h('p',{className:'infra-meta'},T('此记录来自相同节点和镜像环境。当前设备、授权和部署条件见上方检查。')),
          Number.isInteger(probe.probe_gpu_id)&&h('p',null,T('实测 GPU')+' '+probe.probe_gpu_id),
          ...(probe.preparation??[]).map(row=>h('p',{key:row.check},
            (prepChecks[row.check]??row.check)+' · '+(prepStates[row.status]??row.status),
            Number.isInteger(row.requested_flag_count)&&' · '+T('方案参数数目')+' '+row.requested_flag_count,
            row.missing_flags?.length>0&&h('code',null,' '+T('缺少的参数')+' '+row.missing_flags.join(', ')),
            missingDependencies(row).length>0&&h('code',null,' '+T('待处理的依赖')+' '+missingDependencies(row).join(', ')))))
      }
      const sitePins=localizedMap({configured:'已登记两个服务身份',missing:'请登记控制端和观察端的 UID',invalid:'请修正站点身份登记'})
      const siteSSH=localizedMap({verified:'SSH 身份已核验',disabled:'服务器已停用',unsupported:'此接入方式不支持站点检查',unverified:'请核对 SSH 主机指纹',unavailable:'无法连接已登记的 SSH 节点'})
      const siteEndpoints=localizedMap({verified:'已核对套接字对端身份',missing:'缺少站点目录或套接字',untrusted:'请核对套接字路径、权限和属主',unpinned:'缺少可核对的服务身份',unavailable:'无法核对监听服务',unchecked:'尚未检查'})
      function PDSiteCheck({serverId,registrationRevision}) {useLocale();
        const [report,setReport]=useState(null),[busy,setBusy]=useState(false),[failed,setFailed]=useState(false)
        const pending=useRef(null)
        const [registration,setRegistration]=useState(null),[control,setControl]=useState(''),[observer,setObserver]=useState('')
        const [saving,setSaving]=useState(false),[registrationError,setRegistrationError]=useState(''),[removing,setRemoving]=useState(false)
        const [registrationNotice,setRegistrationNotice]=useState('')
        const [rdmaText,setRdmaText]=useState('')
        const registrationCall=useRef(null)
        useEffect(()=>{
          setBusy(false);setFailed(false);setReport(null);setSaving(false);setRegistration(null)
          setRegistrationError('');setRegistrationNotice('');setRemoving(false);setRdmaText('')
          return()=>{pending.current=null;registrationCall.current=null}
        },[serverId,registrationRevision])
        const editable=Number.isSafeInteger(registrationRevision)&&registrationRevision>=1
        const active=editable&&registration?.server_id===serverId&&registration.server_revision===registrationRevision?registration:null
        const uid=n=>Number.isSafeInteger(n)&&n>=1&&n<=4294967294
        const valid=uid(Number(control))&&uid(Number(observer))&&Number(control)!==Number(observer)
        const originalRDMA=active?.rdma_namespace?JSON.stringify(active.rdma_namespace,null,2):''
        async function changeRegistration(action){
          if(!editable||registrationCall.current||action!=='read'&&!active||action==='save'&&!valid||action==='remove'&&!removing||
            action==='rdma'&&(active.route_changed||active.control_uid===null||rdmaText.trim()===originalRDMA))return
          let rdma=null
          if(action==='rdma'&&rdmaText.trim()){
            try{
              rdma=JSON.parse(rdmaText)
              if(!rdma||!Number.isSafeInteger(rdma.device)||!Number.isSafeInteger(rdma.inode)||typeof rdma.hcas!=='object'||!rdma.hcas)
                throw new Error()
            }catch{setRegistrationError(T('请填写含命名空间、启动代次、设备号、inode 和 HCA 映射的有效 JSON。'));return}
          }
          const ticket={};registrationCall.current=ticket;setSaving(true);setRegistrationError('');setRegistrationNotice('');setRemoving(false)
          if(action!=='read'){pending.current=null;setBusy(false);setFailed(false);setReport(null)}
          try{
            const write=action!=='read'
            const payload={server_id:serverId,...write?{server_revision:registrationRevision,expected_version:active.version}:{},
              ...action==='save'?{control_uid:Number(control),observer_uid:Number(observer)}:action==='remove'?{remove:true}:
                action==='rdma'?{control_uid:active.control_uid,observer_uid:active.observer_uid,rdma_namespace:rdma}:{}}
            const row=await rpc(write?'distributed-site-save':'distributed-site-registration',payload)
            if(registrationCall.current!==ticket)return
            const empty=row?.control_uid===null&&row?.observer_uid===null
            if(row?.server_id!==serverId||row.server_revision!==registrationRevision||typeof row.version!=='string'||!/^[a-f0-9]{64}$/.test(row.version)||
              typeof row.has_rdma!=='boolean'||typeof row.route_changed!=='boolean'||(empty?(row.has_rdma||row.route_changed):
              (!uid(row.control_uid)||!uid(row.observer_uid)||row.control_uid===row.observer_uid))||
              (action==='remove'&&!empty)||(action==='save'&&(row.control_uid!==payload.control_uid||row.observer_uid!==payload.observer_uid||
              row.has_rdma!==active.has_rdma||row.route_changed))||action==='rdma'&&(row.control_uid!==active.control_uid||row.observer_uid!==active.observer_uid||
              row.route_changed||row.has_rdma!==(rdma!==null)||!sameFields(row.rdma_namespace??null,rdma)))throw new Error(T('回执与当前操作不符'))
            setRegistration(row);setControl(String(row.control_uid??''));setObserver(String(row.observer_uid??''))
            setRdmaText(row.rdma_namespace?JSON.stringify(row.rdma_namespace,null,2):'')
            if(write)setRegistrationNotice(action==='rdma'?'已更新本机 RDMA 绑定。':action==='save'?'已保存本机服务身份，可重新检查 PD 站点服务。':'已删除本机站点登记。')
          }catch(error){
            if(registrationCall.current===ticket){setRegistration(null);setRegistrationError(error.message)}
          }finally{if(registrationCall.current===ticket){registrationCall.current=null;setSaving(false)}}
        }
        async function check(){
          if(pending.current)return
          const ticket={};pending.current=ticket
          setBusy(true);setFailed(false);setReport(null)
          try{
            const value=await rpc('distributed-site-check',{server_id:serverId})
            if(pending.current!==ticket)return
            if(value?.server_id!==serverId||!Object.hasOwn(sitePins,value.pins)||!Object.hasOwn(siteSSH,value.ssh)||
              !['control','observer'].every(role=>Object.hasOwn(siteEndpoints,value.endpoints?.[role]?.status))||
              !Number.isFinite(new Date(value.received_at*1000).getTime())||typeof value.received_at!=='number'||value.received_at<=0)throw new Error()
            setReport(value)
          }catch{if(pending.current===ticket)setFailed(true)}
          finally{if(pending.current===ticket){pending.current=null;setBusy(false)}}
        }
        return h('div',{className:'infra-evidence'},
          btn(T(busy?'正在检查 PD 站点服务…':'检查 PD 站点服务'),check,busy||saving),
          failed&&h('p',{role:'alert'},T('未取得该节点的站点检查结果，请重试。')),
          report?.server_id===serverId&&h('div',{role:'status'},
            h('p',null,siteSSH[report.ssh]+' · '+sitePins[report.pins]),
            ...[['control','控制服务'],['observer','独立观察服务']].map(([role,label])=>
              h('p',{key:role},T(label)+' · '+siteEndpoints[report.endpoints[role].status])),
            h('small',null,T('最近检查')+' · ',h('time',{dateTime:new Date(report.received_at*1000).toISOString()},
              new Date(report.received_at*1000).toLocaleString(locale?.getSnapshot().active??'zh-CN')))),
          editable&&h('details',{onToggle:e=>{if(e.currentTarget.open&&!active&&!registrationError)changeRegistration('read')}},
            h('summary',null,T('PD 站点服务身份登记')),
            registrationError&&h('p',{role:'alert'},domainDiagnostic(registrationError)),
            registrationNotice&&h('p',{role:'status'},T(registrationNotice)),
            btn(T('重新读取站点登记'),()=>changeRegistration('read'),saving),
            active&&h('div',null,
              active.route_changed&&h('p',{role:'status'},T(active.has_rdma?'SSH 接入已变化，请先删除含 RDMA 绑定的旧登记。':'SSH 接入已变化，请核对服务身份后重新保存。')),
              h('label',null,T('控制服务 UID'),h('input',{type:'number',min:1,max:4294967294,step:1,value:control,disabled:saving||removing,onChange:e=>setControl(e.target.value)})),
              h('label',null,T('独立观察服务 UID'),h('input',{type:'number',min:1,max:4294967294,step:1,value:observer,disabled:saving||removing,onChange:e=>setObserver(e.target.value)})),
              h('p',{className:'infra-meta'},T('填写节点上两个不同的非 root 服务 UID。登记保存在本机。')),
              btn(T('保存服务身份'),()=>changeRegistration('save'),saving||removing||!valid||(active.route_changed&&active.has_rdma)||
                (!active.route_changed&&Number(control)===active.control_uid&&Number(observer)===active.observer_uid)),
              active.control_uid!==null&&!active.route_changed&&h('details',null,h('summary',null,T('站点 RDMA 绑定')),
                h('label',null,T('已分配的 RDMA 命名空间与 VF（JSON）'),h('textarea',{value:rdmaText,maxLength:4096,rows:5,disabled:saving||removing,
                  onChange:e=>setRdmaText(e.target.value)})),
                btn(rdmaText.trim()?T('保存 RDMA 绑定'):T('移除 RDMA 绑定'),()=>changeRegistration('rdma'),saving||removing||rdmaText.trim()===originalRDMA)),
              active.control_uid!==null&&(removing?h('div',null,h('p',{role:'status'},T('删除将清除此节点的两个服务身份和已登记的 RDMA 绑定。')),
                btn(T('确认删除站点登记'),()=>changeRegistration('remove'),saving),btn(T('取消'),()=>setRemoving(false),saving)):
                btn(T('删除站点登记'),()=>setRemoving(true),saving)))))
      }
      const rdmaSiteStates=localizedMap({not_registered:'尚未登记',untrusted_route:'SSH 接入身份尚未核验',unavailable:'无法读取节点',
        registration_changed:'节点登记已变化',evidence_incomplete:'站点证据不完整',verified:'站点四项检查通过',no_record:'尚无站点核验记录'})
      const rdmaSiteChecks=localizedMap({namespace_identity:'网络命名空间身份',exclusive_vf:'独占虚拟网卡',verbs_devices:'RDMA verbs 设备',peer_route:'对端路由'})
      const vfRouteStates=localizedMap({verified:'已核验',unobserved:'未取得该 VF 的路由记录',mismatch:'路由与登记的 VF 不符'})
      function rdmaResultMatches(value,check,expected){
        if(value.scope!==check||value.ready_for_execution!==false||value.request_transport_verified!==false||value.nodes.length!==2)return false
        return expected.every(({role,server_id})=>{
          const node=value.nodes.find(row=>row?.role===role&&row.server_id===server_id)
          if(!node||!Object.hasOwn(rdmaSiteStates,node.status)||!node.checks||Array.isArray(node.checks)||typeof node.checks!=='object')return false
          const routes=node.vf_routes
          if(routes!==undefined&&(!Array.isArray(routes)||routes.length<1||routes.length>8||
            !routes.every(r=>r&&typeof r.hca==='string'&&/^[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}$/.test(r.hca)&&
              Number.isInteger(r.port)&&r.port>=1&&r.port<=255&&Object.hasOwn(vfRouteStates,r.status))||
            new Set(routes.map(r=>r.hca)).size!==routes.length))return false
          if(node.checks.peer_route===true&&(!routes||!routes.every(r=>r.status==='verified')))return false
          return Object.entries(node.checks).every(([k,v])=>Object.hasOwn(rdmaSiteChecks,k)&&typeof v==='boolean')&&
            (node.status!=='verified'||Object.keys(rdmaSiteChecks).every(k=>node.checks[k]===true))
        })
      }
      function DistributedLiveProbe({taskId,rdmaNodes}) {useLocale();
        const [report,setReport]=useState(null),[busy,setBusy]=useState(false),[error,setError]=useState('')
        const latest=useRef(0),pending=useRef(false)
        useEffect(()=>()=>{latest.current++},[taskId])
        const allowSite=rdmaNodes?.length===2&&rdmaNodes[0].server_id!==rdmaNodes[1].server_id&&
          ['prefill','decode'].every(role=>rdmaNodes.some(n=>n.role===role&&n.server_id))
        async function refresh(check){
          if(pending.current)return
          const sequence=++latest.current
          pending.current=true
          setBusy(true);setError('');setReport(null)
          try{
            const value=await rpc('distributed-probe',{task_id:taskId,...(check?{check}:{})})
            if(sequence!==latest.current)return
            if(value?.task_id!==taskId||!Array.isArray(value.nodes)||(check?(!allowSite||!rdmaResultMatches(value,check,rdmaNodes)):
              (value.scope!=null&&value.scope!=='live_host_snapshot')))
              throw new Error(T('返回的准备状态与当前方案不一致。请重新读取。'))
            setReport(value)
          }catch(e){if(sequence===latest.current)setError(e.message)}
          finally{if(sequence===latest.current){pending.current=false;setBusy(false)}}
        }
        const states=localizedMap({idle:'空闲',busy:'占用中',unknown:'待核验',listening:'正在监听',no_listener:'未发现监听',
          disabled:'服务器已停用',unavailable:'无法读取节点',unknown_node_identity:'无法核对节点身份',
          registration_changed:'节点登记已变化',node_identity_changed:'节点身份已变化'})
        return h('section',{className:'infra-card'},btn(busy?T('正在检查两端…'):T('实时检查两端节点'),()=>refresh(),busy),
          allowSite&&btn(T('核验 RDMA 隔离站点'),()=>refresh('rdma_site'),busy),
          allowSite&&btn(T('查看最近的 RDMA 站点核验'),()=>refresh('rdma_record'),busy),
          error&&h('p',{role:'alert'},domainDiagnostic(error)),
          report&&(['rdma_site','rdma_record'].includes(report.scope)?h('div',null,
            h('p',null,T(report.scope==='rdma_record'?'最近保存的 RDMA 站点核验':'本次 RDMA 站点核验'),
              Number.isFinite(report.observed_at)&&report.observed_at>0&&report.observed_at<8640000000000&&
                h('time',{dateTime:new Date(report.observed_at*1000).toISOString()},' · '+new Date(report.observed_at*1000).toLocaleString(locale?.getSnapshot().active??'zh-CN'))),
            ...report.nodes.map(n=>h('section',{key:n.role},h('h4',null,n.role+' · '+n.server_id),h('p',null,rdmaSiteStates[n.status]),
              ...Object.entries(n.checks).map(([k,v])=>h('p',{key:k},rdmaSiteChecks[k]+' · '+(v?T('通过'):T('未通过')))),
              n.vf_routes&&h('ul',null,...n.vf_routes.map(r=>h('li',{key:r.hca},r.hca+' · '+T('端口')+' '+r.port+' · '+vfRouteStates[r.status]))))),
            h('p',{className:'infra-meta'},T('正式部署仍需站点后端、当前租约和真实请求的 RDMA 传输证据。'))):
          h('div',null,report.distinct_nodes===false&&h('p',{role:'alert'},T('两个角色指向同一台机器')),
            ...report.nodes.map(node=>h('section',{key:node.role},h('h4',null,node.role+' · '+node.server_id),
              node.status!=='observed'?h('p',null,states[node.status]??node.status):h('div',null,
                !node.registered_identity_match&&h('p',null,T('缺少可比对的已登记节点身份')),
                node.missing_review_gpu_ids?.length>0&&h('p',null,T('待授权 GPU')+' '+node.missing_review_gpu_ids.join(', ')),
                h('dl',{className:'infra-readiness'},...node.devices.map(gpu=>h('div',{key:gpu.gpu_id},
                  h('dt',null,'GPU '+gpu.gpu_id),h('dd',null,states[gpu.occupancy]??gpu.occupancy,
                    Number.isFinite(gpu.free_mib)&&' · '+gpu.free_mib+' / '+gpu.total_mib+' MiB'))),
                  ...Object.entries(node.tcp_ports).map(([role,state])=>h('div',{key:role},h('dt',null,'TCP '+role),
                    h('dd',null,states[state]??state)))),
                node.rdma&&h('p',null,T('选定 RDMA 设备')+' · '+(node.rdma.inventory_known&&node.rdma.all_requested_active
                  ?T('全部活跃'):T('待核验')))))))))
      }
      const trialStages=localizedMap({request_not_observed:'没有请求回执',runtime_dependency_missing:'运行时缺少依赖',request_rank_mapping_required:'缺少请求与并行组的映射',route_binding_missing:'未关联两端路由',prefill_transfer_incomplete:'Prefill 传输记录不完整',parallel_transfer_incomplete:'参与本请求的并行组记录不完整',extra_state_transfer_incomplete:'额外状态传输未确认',auxiliary_transfer_incomplete:'辅助数据传输未确认',decode_commit_missing:'未确认 Decode 提交',generation_unverified:'未确认模型输出',request_identity_inconsistent:'请求标识不一致',request_kv_observed:'已关联请求、KV 传输和 Decode 提交'})
      const nativeStages=localizedMap({engine_native_crash:'引擎发生原生崩溃',native_crash_with_pending_extra_state:'Prefill 原生崩溃，同一请求的额外状态调用缺少返回'})
      const nativeChecks=localizedMap({inspect_native_engine_stack_and_exit:'核对任务容器的退出信号和原生调用栈',
        compare_state_transfer_layout_and_transport_in_isolation:'在隔离容器中核对两端的状态类型、布局与传输实现，单独验证失败环节',
        verify_single_node_then_same_request_pd:'用健康检查核对原服务恢复，用单节点推理验证模型输出，再核对双机同一请求的 KV、额外状态、辅助传输和 Decode 提交'})
      function nativeFailureDetails(failure){
        if(!failure)return null
        return h('div',null,h('p',null,failure.signal,' · ',Object.entries(failure.records_by_role??{}).map(([role,n])=>role+' × '+n).join(', ')),
          failure.pending_extra_logical_gpus?.length>0&&h('p',null,T('缺少额外状态返回的逻辑 GPU'),' · ',failure.pending_extra_logical_gpus.join(', ')))
      }
      const historicalLoad=item=>item.workload_match==='unverified'&&h('p',null,T('历史记录未核对本次输入和输出长度。'))
      function singleBaselineCard(item,openDraft,singleNodeOnly=false){
        const limits=item.requested_limits??{},samples=item.sample_outcome
        return h('section',{key:'baseline-'+item.run_id,className:'infra-evidence'},h('strong',null,T('匹配资产的历史单机基线')),
          historicalLoad(item),h('p',null,item.server_id,' · GPU ',item.gpu_ids.join(', '),' · ',item.image_asset),
          h('p',null,'HTTP ',item.http_status,' · ',item.output,' · ',item.context_length,' tokens'),
          h('code',null,item.run_id),
          Number.isFinite(item.engine_startup_seconds)&&h('p',null,T('引擎从启动到就绪')+' · '+item.engine_startup_seconds+' s'),
          Number.isFinite(item.first_probe_seconds)&&h('p',null,T('首次生成请求耗时 (s)')+' · '+item.first_probe_seconds),
          item.tuning_settings&&h('p',null,['loader_threads','gemv_autotune_max_tokens'].map(key=>key+' = '+
            (item.tuning_settings[key]??T('未显式设置'))).join(' · ')),
          Number.isFinite(limits.memory_gib)&&h('p',null,T('本次申请的容器配额'),' · ',limits.cpu_cores,' CPU · ',limits.memory_gib,' GiB RAM · ',limits.disk_gib,' GiB'),
          samples&&h('p',null,T('通过输出核验的请求')+' · '+samples.successful+' / '+samples.attempted+' · '+T('并发')+' '+samples.concurrency),
          item.metrics&&h('p',null,'P95 ',item.metrics.latency_p95_ms,' ms',
            Number.isFinite(item.metrics.ttft_p95_ms)&&' · TTFT P95 '+item.metrics.ttft_p95_ms+' ms',
            Number.isFinite(item.metrics.output_tokens_per_second)&&' · '+item.metrics.output_tokens_per_second.toFixed(2)+' tokens/s'),
          item.runtime_binding==='run_overlay'&&h('p',null,T('复用前需重新核对本次运行的临时依赖层')),
          !singleNodeOnly&&h('p',null,T('下一步在双机上核对同一请求的 KV、额外状态、辅助传输和 Decode 提交')),
          openDraft&&btn(T('查看方案准备状态'),()=>openDraft(item.source_task_id),false))
      }
      function peerCounters(path){
        if(!path)return null
        const issue=localizedMap({timed_out:'读取终态超时',missing_round:'缺少一轮终态回执',
          receipt_rejected:'终态回执校验失败',collector_error:'终态采集器未返回完整结果'})
        return h('details',null,h('summary',null,T('节点间通道回执')),
          path.request_window&&h('section',null,h('strong',null,T('首请求时间窗的通道字节')),
            h('code',null,path.request_window.probe_id),
            h('p',null,T(path.request_window.state==='reconciled'?'两端字节增量一致': '两端字节增量尚未核实')),
            ...Object.entries(path.request_window.endpoints??{}).map(([role,v])=>h('p',{key:role},
              role+' · '+T('发送字节')+' '+v.bytes_sent+' · '+T('接收字节')+' '+v.bytes_received))),
          (!path.rounds.length||path.collection==='incomplete')&&h('p',null,T('两端的最终计数尚未收齐')),
          path.collection_issue&&h('p',null,issue[path.collection_issue]),
          ...path.rounds.map(round=>h('div',{key:round.challenge},
            h('code',null,round.challenge),
            round.state==='recorded'?h('div',null,
              ...Object.entries(round.endpoints).map(([role,row])=>h('p',{key:role},role+' · '+T('发送字节')+' '+row.bytes_sent+
                ' · '+T('接收字节')+' '+row.bytes_received+' · '+T('正常关闭的连接')+' '+row.streams_completed+'/'+row.streams_opened+
                (row.streams_aborted?' · '+T('中止的连接')+' '+row.streams_aborted:''))),
              h('p',null,T(round.clean_completion?'两端字节已对账且连接全部正常关闭':'通道仍有未核实的字节或连接'))):
              h('p',null,T('两端的最终计数尚未收齐')))))
      }
      const transportActions=localizedMap({check_single_native_transfer:'先复核单路数据写入与接收端读回',
        check_concurrent_data_path:'先用相同负载复测并发传输',test_registered_peer_link:'在登记节点间先验证直连通道的并发传输',
        reconcile_peer_data_counters:'复核同一轮节点间通道的双端字节和关闭状态',
        verify_model_request_on_pair:'用同一条真实模型请求核对双端传输和输出',
        retest_target_workload:'按目标上下文和并发复测工作负载',
        inspect_model_request_stage:'先排查上次模型请求未通过的阶段'})
      function transportBenchmark(item,openDraft){
        return h('details',{key:'benchmark-'+item.run_id},
          h('summary',null,T('双机 GPU 传输基准')+' · '+(item.bytes_per_rank/1048576)+' MiB / rank'),
          historicalLoad(item),h('p',null,T('此基准只运行传输程序')),
          h('code',null,item.run_id),
          item.data_path==='peer_ssh_stdio'&&h('p',null,T('冻结的数据通道')+' · '+T('节点间 SSH')),
          Number.isInteger(item.relay_window_frames)&&h('p',null,T('每连接中继窗口（帧）')+' · '+item.relay_window_frames),
          h('table',null,h('thead',null,h('tr',null,...['并发 rank 数','原生写入成功','目标端读回匹配','最慢 rank 耗时（秒）'].map(k=>h('th',{key:k,scope:'col'},T(k))))),
            h('tbody',null,...item.rounds.map(row=>h('tr',{key:row.rank_count},
              h('td',null,String(row.rank_count)),h('td',null,row.native_successes+' / '+row.rank_count),
              h('td',null,row.receiver_matches+' / '+row.rank_count),h('td',null,row.max_rank_seconds.toFixed(3)))))),
          h('p',null,transportActions[item.next_check]),h('code',null,'SHA256 '+item.evidence_sha256),
          peerCounters(item.peer_path),
          btn(T('下载传输测量摘要'),()=>saveComparisonJSON(item,'pilot-transport-'+item.run_id+'.json')),
          openDraft&&btn(T('查看方案准备状态'),()=>openDraft(item.source_task_id),false))
      }
      const runtimeStages=localizedMap({runtime_threads_exhausted:'运行时无法创建线程',cpu_affinity_ineligible:'容器 CPU 集与引擎绑核不匹配',model_manifest_mismatch:'试跑的模型文件清单不一致'})
      const checks=localizedMap({
          measure_transfer_bytes_and_time_per_batch:'按批次核对传输字节、用时和接收端状态，再复测一个变量',
          inspect_engine_exit_and_router_readiness:'核对两端引擎退出原因与路由就绪记录',
          verify_model_class_in_frozen_image:'在固定镜像和依赖中重新导入所选模型类',
          check_pid_and_cpu_budget_then_limit_loader_threads:'核对 CPU 和进程额度；若异常来自权重加载器，减少每个 rank 的加载线程后复测',
          check_each_rank_cpu_group_against_container_cpuset:'逐个核对 TP rank 的绑核范围，调整容器 CPU 集后复测',
          verify_matching_model_manifests_on_both_nodes:'核对 Prefill 和 Decode 的模型文件清单，以及本次试跑引用的模型摘要',
          inspect_and_bind_runtime_dp_groups:'采集两端实际并行组并绑定到本次审阅',
          match_probe_marker_and_bootstrap_room_on_both_nodes:'在两端匹配同一个请求标识和 bootstrap room',
          check_final_kv_return_on_each_prefill_device:'逐卡检查最后一段 KV 传输的返回值',
          check_transfers_and_commits_for_dispatched_groups:'检查本请求实际调度组的传输与提交',
          check_extra_state_start_and_return_per_device:'逐卡检查额外状态传输的调用与返回',
          check_auxiliary_start_and_return_per_device:'逐卡检查辅助数据传输的调用与返回',
          check_decode_metadata_and_commit_for_probe_room:'核对该 room 的 Decode 元数据与提交事件',
          verify_router_http_status_model_and_output:'核对路由响应状态、模型别名和预期输出',
          review_request_channel_before_resubmitting:'重试前核对通道中断时刻、服务日志和原请求结果',
          verify_request_identity_within_each_role:'检查同一角色各 rank 的请求标识是否一致',
          reconcile_containers_directories_and_baseline_on_both_nodes:'逐端复核试跑容器、专属目录和原服务状态'})
      function draftTransportAdvice(advice,openDraft){
        if(!advice)return null
        return h('div',null,h('p',null,transportActions[advice.action]),historicalLoad(advice),
          h('p',null,T('传输基准运行')+' · '+advice.successful_ranks+'/'+advice.rank_count+' rank · '+advice.source_run_id),
          advice.model_run_id&&h('div',null,
            h('p',null,nativeStages[advice.request_stage]??runtimeStages[advice.request_stage]??trialStages[advice.request_stage]??advice.request_stage),
            ...(advice.request_checks??[]).map(key=>h('p',{key},nativeChecks[key]??checks[key]??key)),
            h('p',null,T('模型请求运行')+' · '+advice.model_run_id+' · Probe '+advice.probe_id),
            Object.hasOwn(advice,'whole_path_clean_completion')&&advice.whole_path_clean_completion!==true&&
              h('p',null,T(advice.whole_path_clean_completion===false
                ?'已收到全程计数，部分连接未正常关闭':'全程连接关闭计数尚待核对')),
            ...(advice.workload_observation_ids??[]).map(id=>h('p',{key:id},T('工作负载观察编号')+' · '+id)),
            h('details',null,h('summary',null,T(advice.settings_basis==='draft_freeze'?'该草稿上次冻结的条件':'复用这条建议所需的冻结条件')),
              h('dl',{className:'infra-readiness'},...Object.entries({...advice.frozen_model_settings,...advice.frozen_transfer_settings}).map(([k,v])=>
                h('div',{key:k},h('dt',null,k),h('dd',null,h('code',null,String(v))))))),
            btn(T('查看来源请求记录'),()=>openDraft(advice.model_task_id),false)))
      }
      const pairPreviewErrors=localizedMap({
        'A settled model pair with an observed request in this Owner workspace is required':'需要本工作区已恢复的双机试跑和对应的请求回执',
        'The archived trial is missing the matching managed response':'归档的试跑缺少对应的受管请求响应',
        'Requested lifetime exceeds the plan or is below 120 seconds':'时限须在 120 秒与当前方案上限之间',
        'Attach the original frozen role materials to this run with attach-transfer-material':'请先用 attach-transfer-material 归档这次试跑的原始两端配方',
        'Stored role configuration differs from the executed model pair':'归档角色配置与本次实际启动的配方不符',
        'The current planner cannot reproduce the archived role configuration':'当前规划器无法重建归档的角色配方',
        'The original roles disagree on shared retest settings':'两端配方中的共享复测设置不一致'})
      function PairRetestPreview({taskId,trial,maxSeconds}){
        useLocale()
        const [duration,setDuration]=useState(''),[preview,setPreview]=useState(null)
        const [busy,setBusy]=useState(false),[error,setError]=useState('')
        const epoch=useRef(0)
        const source=taskId+'/'+trial.run_id+'/'+trial.probe_id+'/'+trial.owner_request.response_sha256
        useEffect(()=>{
          epoch.current++;setDuration('');setPreview(null);setBusy(false);setError('')
          return ()=>{epoch.current++}
        },[source,maxSeconds])
        const seconds=Number(duration),valid=Number.isSafeInteger(seconds)&&seconds>=120&&seconds<=maxSeconds
        const current=preview?.source===source&&preview.duration===duration?preview.value:null
        function changeDuration(next){
          epoch.current++;setDuration(next);setPreview(null);setError('');setBusy(false)
        }
        async function prepare(){
          if(!valid||busy)return
          const ticket=++epoch.current
          setPreview(null);setBusy(true);setError('')
          try{
            const value=await rpc('distributed-paired-settings',{task_id:taskId,run_id:trial.run_id,duration_seconds:seconds})
            if(ticket!==epoch.current)return
            const settings=value.settings,record=value.source_result
            if(value.source_task_id!==taskId||value.source_run_id!==trial.run_id||value.source_probe_id!==trial.probe_id
              ||record?.response_sha256!==trial.owner_request.response_sha256||record.stage!==trial.stage||record.http_status!==trial.http_status
              ||record.generation_observed!==trial.generation_observed||value.requires_current_admission!==true||value.execution_started!==false
              ||!settings||![settings.run_id,settings.probe_id].every(id=>typeof id==='string'&&/^[a-f0-9]{32}$/.test(id))
              ||new Set([settings.run_id,settings.probe_id,trial.run_id,trial.probe_id]).size!==4||!Number.isSafeInteger(settings.deadline))
              throw new Error('复测预览与所选来源回执不一致')
            if(settings.deadline*1000<=Date.now())throw new Error('复测预览已到期，请重新生成')
            setPreview({source,duration,value})
          }catch(e){if(ticket===epoch.current)setError(e.message)}
          finally{if(ticket===epoch.current)setBusy(false)}
        }
        function download(){
          if(!current)return
          if(current.settings.deadline*1000<=Date.now()){
            setPreview(null);setError('复测预览已到期，请重新生成');return
          }
          saveComparisonJSON(current.settings,'pilot-pair-retest-'+current.settings.run_id+'.json')
        }
        return h('details',null,h('summary',null,T('双机复测设置')),
          h('label',null,T('复测时限（秒）')+' · 120–'+maxSeconds,
            h('input',{type:'number',min:120,max:maxSeconds,step:1,value:duration,onChange:e=>changeDuration(e.target.value)})),
          btn(T('预览双机复测设置'),prepare,busy||!valid),
          error&&h('p',{role:'alert'},pairPreviewErrors[error]??domainDiagnostic(error)),
          current&&h('div',null,
            h('p',null,T('来源请求')+' · '+current.source_probe_id+' · HTTP '+current.source_result.http_status),
            h('p',null,T('新运行编号')+' · '+current.settings.run_id+' · Probe '+current.settings.probe_id),
            h('p',null,T('预览有效期至')+' '+new Date(current.settings.deadline*1000).toISOString()),
            h('p',null,T('本次只生成配置。启动时将重新核对当前节点授权。')),
            btn(T('下载复测设置'),download,false)))
      }
      function trialDetails(trial,taskId,peerPath,retest){
        const returns=localizedMap({observed_success:'返回成功',unobserved:'未观测',incomplete:'记录不完整',failed:'返回失败'})
        return h('section',{className:'infra-card',key:'trial-'+trial.run_id},h('h4',null,T('双机试跑记录')),
          h('p',null,nativeStages[trial.stage]??runtimeStages[trial.stage]??trialStages[trial.stage]??trial.stage),h('code',null,trial.run_id),
          nativeFailureDetails(trial.native_failure),
          trial.affected_roles?.length>0&&h('p',null,T('受影响角色'),' · ',trial.affected_roles.join(', ')),
          Number.isInteger(trial.http_status)&&h('p',null,'HTTP '+trial.http_status),
          trial.owner_request?.response_sha256&&h('p',null,T('已核对路由响应 SHA-256')+' · ',h('code',null,trial.owner_request.response_sha256)),
          trial.owner_request?.http_error&&h('p',null,T('错误响应摘要')+' · '+trial.owner_request.http_error.observed_bytes+' B · ',
            h('code',null,trial.owner_request.http_error.sha256),trial.owner_request.http_error.truncated&&' · '+T('仅前 64 KiB'),
            trial.owner_request.http_error.reported_code&&' · '+trial.owner_request.http_error.reported_code),
          Number.isInteger(trial.http_status)&&typeof trial.generation_observed==='boolean'&&h('p',null,T(trial.generation_observed?'模型已生成预期输出':'未收到预期模型输出')),
          trial.probe_id&&trial.http_status==null&&h('p',null,T('请求的 HTTP 终态未知')),
          trial.extra_state_returns&&h('p',null,T('额外状态')+' · '+(returns[trial.extra_state_returns]??trial.extra_state_returns)),
          trial.aux_returns&&h('p',null,T('辅助数据')+' · '+(returns[trial.aux_returns]??trial.aux_returns)),
          ...Object.entries(trial.request_transfer_failures??{}).map(([kind,rows])=>h('p',{key:'failed-'+kind},
            T(kind==='extra'?'额外状态':'辅助数据')+' · '+rows.map(r=>'rank '+r.rank+' → '+r.return_code).join(', '))),
          ...Object.entries(trial.request_transfer_pending??{}).map(([kind,ranks])=>h('p',{key:'pending-'+kind},
            T(kind==='extra'?'额外状态':'辅助数据')+' · '+T('已调用、未见返回的 rank')+' '+ranks.join(', '))),
          trial.prefill_timeout_log&&h('p',null,T('Prefill 进程日志中的传输超时（未带请求编号）')+' · '+trial.prefill_timeout_log.records+' × '+
            (trial.prefill_timeout_log.min_wait_ns/1e9).toFixed(2)+'–'+(trial.prefill_timeout_log.max_wait_ns/1e9).toFixed(2)+' s'),
          ...(trial.prefill_timeout_log?.incomplete_batches??[]).map(b=>h('p',{key:[b.rank,b.batch_blocks,b.total_blocks,b.completed_blocks].join('-')},
            'rank '+b.rank+' · '+T('已完成的传输块')+' '+b.completed_blocks+' / '+b.total_blocks+' · '+T('每批块数')+' '+b.batch_blocks)),
          ...Object.entries(trial.partial_state_returned_ranks??{}).map(([kind,ids])=>h('p',{key:'partial-'+kind},
            T(kind==='extra'?'额外状态':'辅助数据')+' · '+T('已成功返回的 Prefill rank')+' '+ids.join(', '))),
          ...(trial.prefill_ranks??[]).map(r=>h('p',{key:r.rank},'Prefill rank '+r.rank+' · '+r.bytes+' B')),
          trial.decode_ranks?.length>0&&h('p',null,'Decode rank · '+trial.decode_ranks.join(', ')),
          ...Object.entries(trial.kv_bytes_by_gpu??{}).map(([gpu,bytes])=>h('p',{key:'gpu-'+gpu},'Prefill GPU '+gpu+' · '+bytes+' B')),
          ...Object.entries(trial.runtime_manifests??{}).map(([role,hash])=>h('p',{key:role+'-manifest'},role+' · SHA256 ',h('code',null,hash))),
          ...Object.entries(trial.missing_modules??{}).map(([role,names])=>h('p',{key:role},role+' · '+names.join(', '))),
          h('p',null,T(trial.cleanup_confirmed?'两端均记录了环境恢复':'两端环境恢复待核对')),
          taskId&&btn(T('下载本次请求诊断'),()=>saveComparisonJSON(
            {schema:1,task_id:taskId,run_id:trial.run_id,trial,...(peerPath?{peer_path:peerPath}:{})},
            'pilot-pd-request-'+trial.run_id+'.json')),
          ...(trial.next_checks??[]).map(key=>h('p',{key},nativeChecks[key]??checks[key]??key)),
          retest&&trial.cleanup_confirmed===true&&trial.owner_request?.dispatch_basis==='owner_response'&&
            /^[a-f0-9]{64}$/.test(trial.owner_request.response_sha256)&&/^[a-f0-9]{32}$/.test(trial.probe_id)&&
            (retest.materials_retained
              ?h(PairRetestPreview,{key:taskId+'/'+trial.run_id+'/'+trial.probe_id,taskId,trial,maxSeconds:retest.max_duration_seconds})
              :h('p',null,T('归档这次 Prefill 和 Decode 的原始冻结配方后，可生成复测设置。'))))
      }
      function workloadCard(item,inspect){
        const stats=item.metrics,comparison=item.comparison
        const labels=localizedMap({latency_p95_ms:'请求延迟 P95 (ms)',ttft_p95_ms:'首 token 延迟 P95 (ms)',output_tokens_per_second:'输出 token/s'})
        const times=localizedMap({pair_route_ready_seconds:'双机数据端口核验用时 (s)',first_probe_seconds:'首次生成请求用时 (s)'})
        const states=localizedMap({single_factor_observation:'单因素实测对比',repeat_observation:'同配置复测',not_comparable:'不满足对照条件',
          owner_reported_pair:'Owner 提供的批次对照',
          different_conditions:'环境、负载或输入不同',multiple_settings_changed:'多个设置同时变化',same_frozen_run:'同次冻结运行的配置不一致',
          single_sample:'每组仅一个样本',quality_gate_failed:'有请求未通过输出核验',
          batch_material_missing:'缺少批宽对照的引擎清单',batch_material_invalid:'批宽对照证据未通过校验',
          batch_launch_conditions_unverified:'未能核实原始启动条件',batch_launch_conditions_changed:'两轮启动条件不同',
          batch_weights_unverified:'权重清单尚未核实',batch_weights_changed:'两轮权重内容不同',
          batch_runtime_unverified:'运行依赖清单尚未核实',batch_runtime_changed:'两轮运行依赖不同',
          batch_engine_changed:'除批宽外还有引擎源码差异',batch_sampler_unverified:'两轮受管采样无法配对'})
        const number=value=>Number.isFinite(value)?value.toFixed(2):'—'
        return h('section',{className:'infra-card',key:item.observation_id},h('h4',null,T('推理负载实测')),
          h('p',null,item.source==='pilot_router_channel'?T('由已核对的路由容器采集'):T(item.run_id?'关联 Pilot 试跑':'既有服务测量'),' · ',T(item.phase==='warm'?'热态':'冷态'),' · ',T('并发'),' ',String(item.concurrency)),
          h('p',null,T('输出核验通过'),' ',stats.successful+' / '+stats.attempted),h('code',null,item.observation_id),
          item.transfer_timing?.next_check==='compare_state_transfer_path'&&h('p',null,
            T('优先比较相同负载下的状态传输路径')+' · '+T('完整记录的请求')+' '+
            item.transfer_timing.complete_requests+'/'+item.transfer_timing.total_requests),
          h('dl',{className:'infra-readiness'},...Object.entries(labels).map(([key,label])=>h('div',{key},h('dt',null,label),h('dd',null,number(stats[key]))))),
          comparison&&h('div',null,h('strong',null,states[comparison.status]),h('p',null,T('基线批次'),' ',h('code',null,comparison.baseline)),
            comparison.reason&&h('p',null,states[comparison.reason]??comparison.reason),(comparison.changed_settings??[]).length>0&&h('code',null,comparison.changed_settings.join(', ')),
            comparison.transfer_batch_proof?.verified&&h('p',null,T('每次传输的分段数')+' · '+
              comparison.transfer_batch_proof.baseline.width+' → '+comparison.transfer_batch_proof.candidate.width),
            comparison.gemv_setting&&h('p',null,'gemv_autotune_max_tokens · '+
              ['baseline','candidate'].map(side=>comparison.gemv_setting[side].source==='engine_default'
                ?T('未显式设置'):String(comparison.gemv_setting[side].value)).join(' → ')),
            ...Object.entries(comparison.metrics??{}).map(([key,v])=>{
              const retest=comparison.retest_by_objective?.[key]
              return h('p',{key},labels[key]??times[key]??key,' ',number(v.baseline),' → ',number(v.candidate),
                retest?.preferred&&' · '+T('按所选目标建议复测')+' '+T(retest.preferred==='baseline'?'基线':'候选'))
            }),comparison.retest_by_objective&&h('p',null,T('每组仅启动一次引擎，建议在目标负载下复测。'))),
          btn(T('逐请求核查'),()=>inspect(item.observation_id)))
      }
      const objectiveLabels=localizedMap({engine_ready_seconds:'引擎就绪时间 (s)',latency_p95_ms:'请求延迟 P95 (ms)',
        ttft_p95_ms:'首 token 延迟 P95 (ms)',output_tokens_per_second:'输出 token/s'})
      function saveComparisonJSON(documentValue,filename){
        const blob=new Blob([JSON.stringify(documentValue,null,2)],{type:'application/json'})
        const url=URL.createObjectURL(blob),link=document.createElement('a')
        link.href=url;link.download=filename;link.click()
        setTimeout(()=>URL.revokeObjectURL(url),1000)
      }
      function statePoolLog(log){
        if(log?.schema!==1||log.source!=='sglang_mamba_allocation_log'||!/^[a-f0-9]{64}$/.test(log.log_sha256)||
           !Array.isArray(log.rows)||!log.rows.length||log.rows.length>128)return null
        const count=value=>Number.isSafeInteger(value)&&value>=0
        if(!log.rows.every(row=>row&&(row.tp_label===null||count(row.tp_label))&&count(row.slots)&&row.slots>0&&
          count(row.conv_gb_x100)&&count(row.ssm_gb_x100)&&
          ((row.intermediate_ssm_gb_x100===undefined&&row.intermediate_conv_window_gb_x100===undefined)||
            (count(row.intermediate_ssm_gb_x100)&&count(row.intermediate_conv_window_gb_x100)))))return null
        const gb=value=>(value/100).toFixed(2)+' GB'
        return h('details',null,h('summary',null,T('引擎启动时的状态池')),
          ...log.rows.map((row,i)=>h('p',{key:i},(row.tp_label==null?T('日志未打印 TP 标签'):'TP '+row.tp_label)+
            ' · '+T('槽数')+' '+row.slots+' · Conv '+gb(row.conv_gb_x100)+' · SSM '+gb(row.ssm_gb_x100),
            Number.isInteger(row.intermediate_ssm_gb_x100)&&h('span',null,' · '+T('中间缓存')+
              ' SSM '+gb(row.intermediate_ssm_gb_x100)+' / Conv '+gb(row.intermediate_conv_window_gb_x100)))),
          h('p',null,T('分配量按引擎日志的精度显示。')),
          h('code',null,'SHA256 '+log.log_sha256))
      }
      function singleComparison(report){
        const result=report.comparison, paired=result.status==='single_factor_observation'
        const reasons=localizedMap({frozen_conditions_differ:'两次冻结的运行条件不同',asset_evidence_missing:'缺少实际挂载资产的证据',
          asset_identity_differ:'模型、镜像或运行材料不一致',weight_content_unconfirmed:'权重内容尚未核实',
          sandbox_or_devices_differ:'设备或沙箱配额不同',warmup_incomplete:'预热请求不完整',
          measured_quality_or_timing_incomplete:'实测请求缺少正确输出或计时',request_inputs_or_outputs_differ:'两组请求的输入或输出不同',
          startup_timing_missing:'缺少引擎就绪时间',expected_one_changed_setting:'需要恰好改变一个调优参数'})
        const labels={...objectiveLabels,first_probe_seconds:T('首次生成请求耗时 (s)'),latency_p50_ms:T('请求延迟 P50 (ms)')}
        const value=n=>Number.isFinite(n)?n.toFixed(2):'—'
        const firstA=report.baseline.first_probe_seconds,firstB=report.candidate.first_probe_seconds
        const firstProbe=Number.isFinite(firstA)&&Number.isFinite(firstB)?{baseline:firstA,candidate:firstB,delta:firstB-firstA}:null
        const rows={engine_ready_seconds:result.engine_ready_seconds,first_probe_seconds:firstProbe,...result.warm_metrics}
        return h('section',{className:'infra-card','aria-label':T('单机运行对照')},
          h('strong',null,T(paired?'单因素实测对比':'不满足对照条件')),
          result.reason&&h('p',null,reasons[result.reason]??result.reason),
          ...(result.changed_settings??[]).map(s=>h('p',{key:s.key},h('code',null,s.key),' · ',String(s.baseline??T('未显式设置')),' → ',String(s.candidate??T('未显式设置')))),
          paired&&h('table',null,h('thead',null,h('tr',null,...['指标','基线','候选','变化量'].map(t=>h('th',{key:t,scope:'col'},T(t))))),
            h('tbody',null,...Object.entries(rows).filter(([,row])=>row).map(([key,row])=>h('tr',{key},
              h('th',{scope:'row'},labels[key]??key),h('td',null,value(row.baseline)),h('td',null,value(row.candidate)),h('td',null,value(row.delta)))))),
          report.retest?.status==='observed_tie'&&h('p',null,T('两组在所选指标上的实测值相同。')),
          report.retest?.status==='retest_observed_setting'&&h('div',null,
            h('p',null,T('按所选目标建议复测'), ' · ',T(report.retest.preferred==='candidate'?'候选':'基线'),' · ',h('code',null,report.retest.source_run_id)),
            h('p',null,T('复测来源任务'),' · ',h('code',null,report.retest.source_task_id)),
            report.retest.worse_metrics?.length>0&&h('p',null,T('这组设置实测较差的指标'),' · ',report.retest.worse_metrics.map(key=>labels[key]).join(' / ')),
            h('p',null,T('每组仅启动一次引擎，建议在目标负载下复测。')),
            report.retest.sampler?.changed&&h('p',null,T('采样器已更新。使用新版复测时，两组都需要重新测量。'))),
          h('details',null,h('summary',null,T('查看对照回执')),h('pre',null,JSON.stringify(report,null,2))),
          report.sha256&&btn(T('下载对照回执'),()=>saveComparisonJSON(report,
            'pilot-comparison-'+report.baseline.run_id+'-'+report.candidate.run_id+'.json')))
      }
      function DistributedPreparation({taskId}) {useLocale();
        const [inspection,setInspection]=useState(null),[revision,setRevision]=useState(0)
        const current=inspection?.revision===revision&&inspection.taskId===taskId?inspection:null
        const data=current?.data,error=current?.error
        const rayRun=data?.mode==='vllm_ray'&&formalRayRun(data.ray_model_run)
        const [importing,setImporting]=useState(false),[importError,setImportError]=useState('')
        const [sampleReport,setSampleReport]=useState(null)
        const [compareRun,setCompareRun]=useState(''),[baselineRun,setBaselineRun]=useState('')
        const [comparison,setComparison]=useState(null),[comparing,setComparing]=useState(false)
        const [objective,setObjective]=useState(''),[retestDuration,setRetestDuration]=useState('')
        const compareRequest=useRef(0)
        const sampleRequest=useRef(0)
        const heading=useRef(null)
        useEffect(()=>{heading.current?.focus();setImportError('');setCompareRun('');setBaselineRun('');setComparison(null);setComparing(false);setObjective('');setRetestDuration('')
          return ()=>{compareRequest.current++;sampleRequest.current++}
        },[taskId])
        function chooseCandidate(runId){
          compareRequest.current++;setCompareRun(runId);setComparison(null);setComparing(false);setImportError('')
        }
        async function compareRuns(withMaterial=false){
          if(!/^[a-f0-9]{32}$/.test(baselineRun)||baselineRun===compareRun||!compareRun)return
          const token=++compareRequest.current
          setComparing(true);if(!withMaterial)setComparison(null);setImportError('')
          try{
            const payload={task_id:taskId,run_id:compareRun,baseline_run_id:baselineRun}
            if(objective)payload.objective=objective
            if(withMaterial){
              payload.retest_duration_seconds=Number(retestDuration)
              if(comparison.retest.sampler?.changed)payload.retest_sampler_sha256=comparison.retest.sampler.installed_sha256
            }
            const result=await rpc('distributed-workload-result',payload)
            if(token===compareRequest.current&&result.candidate?.task_id===taskId&&result.candidate.run_id===compareRun
              &&result.baseline?.run_id===baselineRun&&result.comparison&&(!objective||result.retest?.objective===objective))setComparison(result)
          }catch(err){if(token===compareRequest.current)setImportError(err.message)}
          finally{if(token===compareRequest.current)setComparing(false)}
        }
        async function importReceipt(e,workload=false){
          const file=e.target.files?.[0]
          e.target.value=''
          if(!file||importing)return
          setImportError('')
          setImporting(true)
          try{
            if(file.size>4*1024*1024)throw new Error(T('回执文件超过 4 MiB'))
            let receipt
            try{receipt=JSON.parse(await file.text())}catch{throw new Error(T('请选择有效的 JSON 回执文件'))}
            if(receipt?.task_id!==taskId)throw new Error(T('回执属于其他任务'))
            await rpc(workload?'distributed-record-workload':'distributed-record-trial',receipt)
            setRevision(v=>v+1)
          }catch(err){setImportError(err.message)}finally{setImporting(false)}
        }
        async function inspectSamples(id,single=false){
          const token=++sampleRequest.current
          const field=single?'run_id':'observation_id'
          setSampleReport(null);setImportError('')
          try{
            const value=await rpc('distributed-workload-result',{task_id:taskId,[field]:id})
            if(token!==sampleRequest.current)return
            if(value?.receipt?.task_id!==taskId||value.receipt[field]!==id)throw new Error('返回的测量回执与当前选择不一致。请重新读取。')
            setSampleReport(value)
          }catch(err){if(token===sampleRequest.current)setImportError(err.message)}
        }
        useEffect(()=>{
          let active=true
          rpc('distributed-inspect',{task_id:taskId}).then(value=>{
            if(!active)return
            const last=value?.last_site_review
            if(value?.task_id!==taskId||last!==undefined&&(!last||value.mode!=='sglang_pd'||value.status!=='draft'||
              !Number.isSafeInteger(last.review_revision)||last.review_revision<1||!Number.isFinite(last.checked_at)||
              last.checked_at<=0||last.checked_at>8.64e12||
              !validSiteRows(last.site_checks,value.nodes)))throw new Error('返回的准备状态与当前方案不一致。请重新读取。')
            setInspection({taskId,revision,data:value})
          }).catch(e=>{if(active)setInspection({taskId,revision,error:e.message})})
          return ()=>{active=false}
        },[taskId,revision])
        return h('section',{'aria-label':T('方案准备状态'),'aria-busy':!current,className:'infra-preparation'},
          h('div',{className:'infra-heading'},h('h3',{ref:heading,tabIndex:-1},T('方案准备状态')),btn(T('重新读取'),()=>setRevision(v=>v+1),!current)),
          !current?h('p',{role:'status'},T('正在读取方案…')):!data?h('p',{role:'alert'},domainDiagnostic(error||'请求失败')):
          data.integrity!==true?h('p',{role:'alert'},T('方案内容与保存的摘要不一致')):h('div',null,
            h('strong',null,data.title),
            data.last_site_review&&siteReviewDetails(data.last_site_review.site_checks,data.last_site_review.checked_at),
            rayCapacity(data.mode,data.ray_capacity),
            shardDetails(data.kv_shard_layout),
            crossDPDetails(data.cross_dp_review),
            !rayRun&&(data.formal_execution_blocker||!data.formal_run)&&h('p',{className:'infra-meta'},T(data.formal_execution_blocker??'正式跨机推理待验收')),
            rayRun,
            data.mode==='sglang_pd'&&formalPDRun(data.formal_run,data.pd_decode_radix_cache,data.pd_transport,data.pd_aux_protocol,data.pd_dp_protocol),
            data.mode==='sglang_pd'&&h('label',null,T('导入试跑回执'),h('input',{type:'file',accept:'.json,application/json',disabled:importing,onChange:importReceipt})),
            data.mode==='sglang_pd'&&h('label',null,T('导入推理负载测量'),h('input',{type:'file',accept:'.json,application/json',disabled:importing,onChange:e=>importReceipt(e,true)})),
            importError&&h('p',{role:'alert'},domainDiagnostic(importError)),
            ...(data.workload_observations??[]).map(item=>workloadCard(item,inspectSamples)),
            sampleReport?.receipt?.task_id===taskId&&h('details',{open:true},h('summary',null,T('逐请求核查')),
              h('code',null,'SHA256 '+sampleReport.sha256),h('pre',null,JSON.stringify(sampleReport.receipt,null,2)),
              sampleReport.transfer_timing&&h('section',null,h('h4',null,T('Prefill 混合状态传输计时')),
                h('p',null,T('完整记录的请求')+' · '+sampleReport.transfer_timing.complete_requests+'/'+sampleReport.transfer_timing.total_requests),
                ...sampleReport.transfer_timing.samples.map(row=>h('p',{key:row.request_id},h('code',null,row.request_id),' · ',
                  row.state==='observed'?row.longest_rank_ms+' ms / TTFT '+row.ttft_ms.toFixed(1)+' ms':T('记录不完整'))),
                sampleReport.transfer_timing.next_check==='compare_state_transfer_path'&&h('p',null,T('优先比较相同负载下的状态传输路径'))),
              btn(T('下载逐请求测量'),()=>saveComparisonJSON(sampleReport,
                'pilot-workload-'+(sampleReport.receipt.observation_id??sampleReport.receipt.run_id)+'.json')),
              sampleReport.warmup&&h('details',null,h('summary',null,T('预热请求')),h('pre',null,JSON.stringify(sampleReport.warmup,null,2)))),
            ...(data.rehearsal_runs??[]).map(run=>{
              const single=run.execution_mode==='single_node_baseline'
              const stages=localizedMap({claimed:'已保留运行资源',containers_verified:single?'已核对任务容器':'已核对两端容器',start_engines:single?'正在启动单机引擎':'正在启动两端引擎',test_native_transfer:'正在核验传输协议和目标缓冲',native_transfer_fixtures_verified:'双端缓冲写入已核验',native_transfer_verified:'已核对运行进程加载的传输库',engine_ready:'单机引擎就绪',verify_devices:'已验证容器实际占卡',start_router:'正在启动路由',send_probe:'正在提交验证请求',probe_dispatched:'已提交验证请求',generation_observed:'模型已生成预期输出',generation_failed:'未收到预期模型输出',interrupted:'试跑已中断',workload_measured:'已采集推理负载',workload_incomplete:'推理负载采集不完整'})
              const diagnosticStages=localizedMap({test_transport_batch:'正在测试多卡批量传输',transport_benchmark_measured:'已测量多卡批量传输',
                verify_model_peer_route:'正在核验各 rank 的模型数据端口',model_peer_route_verified:'双端模型数据端口归属已核验'})
              return h('div',{className:'infra-evidence',key:run.run_id},h('strong',null,stages[run.stage]??diagnosticStages[run.stage]??run.stage),
                single&&h('span',null,T('单节点推理基线')+' · '+run.server_id+' · GPU '+(run.gpu_ids??[]).join(', ')),
                h('code',null,run.run_id),typeof run.elapsed_s==='number'&&h('span',null,run.elapsed_s+' s'),
                ...Object.entries(run.transfer_fixtures??{}).map(([kind,proof])=>h('p',{key:kind},
                  T('双端缓冲写入已核验')+' · '+kind.toUpperCase()+' · TCP v'+proof.write_protocol+' · '+proof.bytes+' B · '+
                  T('目标端状态回执')+' '+proof.native_status_bytes+' B',h('code',null,'SHA256 '+proof.payload_sha256))),
                run.transport_benchmark&&transportBenchmark(run.transport_benchmark),
                peerCounters(run.peer_path),
                single&&statePoolLog(run.state_pool_log),
                single&&run.probe?.http_status&&h('p',null,'HTTP '+run.probe.http_status+' · '+run.probe.output),
                single&&run.metrics&&h('p',null,T('成功请求')+' '+run.metrics.successful+'/'+run.metrics.attempted+
                  (Number.isFinite(run.metrics.ttft_p95_ms)?' · TTFT P95 '+run.metrics.ttft_p95_ms.toFixed(1)+' ms':'')+
                  (Number.isFinite(run.metrics.output_tokens_per_second)?' · '+run.metrics.output_tokens_per_second.toFixed(2)+' token/s':'')),
                single&&run.metrics&&btn(T('逐请求核查'),()=>inspectSamples(run.run_id,true)),
                single&&run.metrics&&btn(T('对照另一轮单机运行'),()=>chooseCandidate(run.run_id),compareRun===run.run_id),
                single&&compareRun===run.run_id&&h('div',null,
                  h('label',null,T('基线运行编号'),h('input',{value:baselineRun,maxLength:32,list:'baseline-runs-'+taskId,
                    onChange:e=>{setBaselineRun(e.target.value.trim());setComparison(null);compareRequest.current++;setComparing(false)}})),
                  h('datalist',{id:'baseline-runs-'+taskId},...[...new Set([...(data.rehearsal_runs??[]).filter(r=>r.execution_mode==='single_node_baseline'&&r.metrics),
                    ...(data.prior_single_node_baselines??[])].map(r=>r.run_id))].filter(id=>id&&id!==compareRun).map(id=>h('option',{key:id,value:id}))),
                  h('label',null,T('复测目标'),h('select',{value:objective,onChange:e=>{
                    setObjective(e.target.value);compareRequest.current++;setComparison(null);setComparing(false);setImportError('')}},
                    h('option',{value:''},T('仅查看对照')), ...Object.entries(objectiveLabels).map(([key,label])=>h('option',{key,value:key},label)))),
                  btn(T('比较两次运行'),()=>compareRuns(),comparing||baselineRun===compareRun||!/^[a-f0-9]{32}$/.test(baselineRun)),
                  comparison&&singleComparison(comparison),
                  comparison?.retest?.status==='retest_observed_setting'&&h('div',null,
                    h('label',null,T('复测时限（秒）'),h('input',{type:'number',min:120,max:comparison.retest.max_retest_duration_seconds,value:retestDuration,
                      disabled:comparing,onChange:e=>{setRetestDuration(e.target.value)
                        if(comparison.retest.material)setComparison({...comparison,retest:{...comparison.retest,material:null}})}})),
                    btn(T(comparison.retest.sampler?.changed?'用当前采样器生成复测设置':'生成复测设置'),()=>compareRuns(true),
                      comparing||!Number.isInteger(Number(retestDuration))||Number(retestDuration)<120||Number(retestDuration)>comparison.retest.max_retest_duration_seconds),
                    comparison.retest.material&&btn(T('下载复测设置'),()=>saveComparisonJSON(comparison.retest.material.settings,
                      'pilot-retest-'+comparison.retest.material.settings.run_id+'.json')))),
                run.frozen_memory_fractions&&h('p',null,T('此试跑冻结的显存比例')+' · Prefill '+run.frozen_memory_fractions.prefill+' · Decode '+run.frozen_memory_fractions.decode),
                run.failed_stage&&h('span',null,stages[run.failed_stage]??diagnosticStages[run.failed_stage]??run.failed_stage),
                h('span',null,T(run.container_cleanup_confirmed?'试跑容器已清理，资源锁已释放':'本次运行仍保留 GPU 和端口锁')),
                run.workspace_cleanup&&h('span',null,localizedMap({verified_absent:single?'宿主任务目录已清理':'两端宿主任务目录已清理',remaining:'宿主任务目录仍有残留',
                  unconfirmed:'宿主任务目录尚未核实'})[run.workspace_cleanup]))
            }),
            ...(data.trial_observations??[]).map(trial=>{
              const run=data.rehearsal_runs?.find(item=>item.run_id===trial.run_id)
              return trialDetails(trial,data.task_id,run?.peer_path,run?.paired_retest)
            }),
            ...(data.prior_single_node_baselines??[]).map(item=>singleBaselineCard(item)),
            data.mode==='sglang_pd'&&h(DistributedLiveProbe,{key:taskId,taskId,rdmaNodes:data.pd_transport==='rdma'?data.nodes:null}),
            ...(data.nodes??[]).map(node=>h('section',{key:node.role},h('h4',null,node.role+' · '+node.server_id+(node.gpu_ids?.length?' · GPU '+node.gpu_ids.join(', '):'')),
              data.mode==='sglang_pd'&&node.authority?.registered&&h(PDSiteCheck,{key:node.server_id,serverId:node.server_id}),
              h('dl',{className:'infra-readiness'},...(node.preparation??[]).map(row=>{
                const details=[...missingDependencies(row),...(row.missing_flags??[])]
                if(row.busy_gpu_ids?.length)details.push(T('占用中的 GPU')+' '+row.busy_gpu_ids.join(', '))
                if(row.missing_gpu_ids?.length)details.push(T('观测中缺少的 GPU')+' '+row.missing_gpu_ids.join(', '))
                if(row.check==='authority'){
                  if(node.authority?.missing_gpu_ids?.length)details.push(T('待授权 GPU')+' '+node.authority.missing_gpu_ids.join(', '))
                  if(node.authority?.missing_port_roles?.length)details.push(T('待授权端口角色')+' '+node.authority.missing_port_roles.join(', '))
                }
                return h('div',{key:row.check},h('dt',null,prepChecks[row.check]??row.check),h('dd',null,h('strong',null,prepStates[row.status]??row.status),
                  row.action&&' · '+(prepActions[row.action]??row.action),details.length>0&&h('code',null,details.join(', '))))
              })),capacityDetails(node.capacity_advice),historicalProbeDetails(node.historical_image_probe)))))
      }
      const pdPlanningSteps=localizedMap({no_available_devices:'等待已授权且未保留的空闲 GPU',verify_peer_model:'在另一个节点核验内容相同的模型',verify_pd_image:'核对匹配该模型和平台的 PD 镜像',wait_for_resource_release:'等待任务释放端口',verify_cpu_capacity:'核对当前可用 CPU 与申请核数',verify_host_memory:'核对宿主可用内存与申请额度',verify_workspace_space:'核对工作区可用磁盘与申请额度',select_registered_model:'选择已登记模型资产',compose_pair_draft:'用匹配资产制定新双机草稿',inspect_saved_plan:'核对草稿准备状态'})
      const deploymentObjectives=localizedMap({resource_efficiency:'节省 GPU',latency:'降低延迟',throughput:'提高吞吐'})
      const deploymentTopologies=localizedMap({single_gpu:'单卡推理',single_node_tp:'单机张量并行',prefill_decode:'跨机 Prefill / Decode',vllm_ray:'跨机 Ray 张量并行',
        single_node_pp:'单机流水线并行',single_node_pcp:'单机 Prefill 上下文并行',single_node_dcp:'单机 Decode 上下文并行',
        single_node_ep:'单机专家并行',single_node_mixed:'单机混合并行'})
      const pdBackendChecks={review_musa_tcp_site:'核验两端 MUSA SSH/TCP 站点、独立观察服务和本次授权。',
        verify_rdma_site_backend:'核对两端已登记的 VF、受管模型运行库和逐请求采集能力。',
        verify_pd_platform_backend:'为这组设备核验支持所选传输的 PD 站点后端。',select_pd_transport:'选择与两端设备及接入方式匹配的 PD 传输。'}
      const rayReviewStep='审阅 Ray 草稿，核验两端的专用网络与 GPU'
      const pidChecks={review_pid_limit:'核对设备链接失败原件和节点允许的 PID 上限',
        review_collector_replay:'请核对同版本采集器已有的复测结果和回收记录。',
        review_pending_collector_replay:'另一版本的采集器复测尚待结束或确认回收，请核对原复测作业。',
        review_deployment_pid_limit:'正式部署需要节点明确允许经过校准的 640 PID 配额',
        review_pid_headroom:'核验宿主机和原容器各父级的 PID 余量',
        review_pid_comparison:'查看已获批的 PID 配额对照任务与回执'}
      const deploymentExperiments=localizedMap({...pdBackendChecks,review_ray_site:rayReviewStep,
        compose_pair_draft:'用匹配资产制定新双机草稿',
        verify_capacity:'核验设备容量与模型占用',measure_baseline:'用目标负载测量基线',
        measure_state_pool:'核对线性状态池的实际槽数和数据类型',
        review_weight_loading_retry:'同条件的串行加载已尝试，请核对原作业后再调整方案',
        ...pidChecks,
        compare_ttft:'在相同负载下比较首 token 延迟',compare_goodput:'在相同延迟目标下比较有效吞吐'})
      const additionalDeploymentChecks=localizedMap({...pdBackendChecks,verify_serving_image:'核验兼容的推理镜像',verify_capacity:'核验设备容量与模型占用',
        workload_context_exceeded:'目标负载超过此引擎的可用上下文。',distributed_output_limit:'目标输出超过双机配方的上限。',
        measure_distributed_workload:'在两端用目标输入和输出长度实测。',
        review_ray_site:rayReviewStep,prepare_ray_site:'为目标负载登记 Ray 双机草稿并配置专用网络',
        wait_ray_reservation:'等待其他任务释放 Ray 所需的设备、端口或专用网络',
        verify_ray_assets:'重新核验 Ray 两端的模型与镜像',inspect_ray_draft:'核对 Ray 草稿的节点权限、容量与运行环境',
        observe_deployment_pid_parent:'刷新宿主机与 Docker 父级的 PID 余量',verify_host_limits:'核对主机配额与可用资源',check_context_limit:'核对模型支持的上下文上限',verify_state_pool_collector:'核验引擎的状态池采集能力'})
      const calibrationMeasurements=localizedMap({linear_state_pool:'线性状态池槽数与数据类型',rank_device_mapping:'Rank 与物理设备的对应关系',runtime_peak_memory:'分阶段显存峰值'})
      const calibrationPhases=localizedMap({load:'模型加载',warmup:'预热',request:'请求处理'})
      const schedulerHooks=localizedMap({matched:'镜像已匹配调度器接口。各 rank 所在的物理卡由作业实测。',unmatched:'镜像调度器接口与采集器不匹配。本次可测生成和整卡占用，逐 rank 驻卡还需适配。',unverified:'镜像尚缺调度器接口核验。镜像检查可在加载权重前核对该接口。'})
      const calibrationBlockers=localizedMap({managed_calibration_sandbox:'受管校准沙箱',phase_peak_collector:'分阶段显存采集器',verify_calibration_executor:'核验节点执行器与校准配方',
        verify_local_asset:'核验本地资产',verify_serving_image:'核验兼容的推理镜像',verify_rank_capacity:'核对所选 TP 组的显存与模型容量',
        verify_rank_state_pool:'核对各 rank 的状态池分配和并发槽数',verify_phase_samples:'补齐加载、预热和请求阶段的显存采样',
        review_weight_loading_retry:'同条件的串行加载已尝试，请核对原作业后再调整方案',
        ...pidChecks})
      const knowledgeSteps=localizedMap({
        verify_environment:'核对当前节点的设备、驱动、模型和镜像，运行最小导入验证。',
        check_model_dependency:'按回执核对缺失依赖或不兼容的接口，再用同一模型复测导入。',
        check_runtime_dependency:'按引擎入口的错误核对依赖，然后复测服务启动入口。',
        repeat_runtime_probe:'在同一镜像与依赖环境中核验服务启动入口。',
        repeat_import_probe:'在当前镜像和设备上重新验证模型类导入。',
        measure_baseline:'用固定的请求和并发测量服务质量、延迟与吞吐。'})
      const importOutcomes=localizedMap({
        observed_failure:'已观测到模型类导入失败',observed_success:'已观测到模型类导入成功',needs_revalidation:'历史导入结果待复验'})
      const importFindings=localizedMap({missing_modules:'缺少的模块',missing_distributions:'缺少的 Python 发行包',
        missing_libraries:'缺少的动态库',incompatible_imports:'不兼容的导入接口'})
      const runtimeImports=localizedMap({observed_success:'引擎入口导入通过',observed_failure:'引擎入口导入失败',unknown:'引擎入口待核验'})
      const findingRows=record=>Object.entries(importFindings).map(([key,label])=>
        Array.isArray(record[key])&&record[key].length>0&&h('p',{key},label+' · '+record[key].join(', ')))
      const revalidationReasons=localizedMap({
        image_changed:'镜像已变更',environment_changed:'运行环境已变更',node_changed:'节点身份已变更',
        asset_unverified:'当前资产尚未核验',probe_inconclusive:'本次导入核验没有确定结果'})
      const platformGuidance=localizedMap({
        cuda_driver_and_topology:'核对 CUDA 驱动与引擎的兼容性，测量卡间拓扑和目标负载。',
        musa_stack_and_device_mapping:'核对 MUSA、torch_musa 和引擎版本，验证容器设备映射和模型类导入。'})
      const measurementLimits=localizedMap({
        single_node_only:'仅在该单机上测量。',one_engine_start_per_setting:'每组仅启动一次引擎，建议在目标负载下复测。',
        small_sample_descriptive_only:'样本较少，分位数仅描述本批请求。',
        unset_is_not_a_verified_engine_default:'配方省略的参数仍需核对引擎的实际默认值。',
        engine_ready_excludes_first_inference_and_jit:'引擎就绪耗时不含首次推理和 JIT 编译。'})
      function isHttpsReference(url){
        try{
          const source=new URL(url)
          return source.protocol==='https:'&&!source.username&&!source.password
        }catch{return false}
      }
      function kernelOrigin(kernel){
        if(kernel?.schema!==1)return null
        const source=localizedMap({image:'基础镜像',pilot_packages:'本次冻结的依赖'})
        const identified=entry=>entry&&Object.hasOwn(source,entry.source)&&/^[a-f0-9]{64}$/.test(entry.sha256)
        return h('details',null,h('summary',null,T('已加载的 sgl_kernel')),
          identified(kernel.package)?h('p',null,'sgl_kernel · '+source[kernel.package.source],h('code',null,kernel.package.sha256)):
            h('p',null,T('包的实际来源尚未核实')),
          typeof kernel.gelu_and_mul==='boolean'&&h('p',null,'gelu_and_mul · '+T(kernel.gelu_and_mul?'已找到导出符号':'未找到导出符号')),
          Array.isArray(kernel.native_modules)&&kernel.native_modules.filter(identified).map(entry=>
            h('p',{key:entry.name},entry.name+' · '+source[entry.source],h('code',null,entry.sha256))))
      }
      function deploymentKnowledge(advice, scope){
        const knowledge=advice.knowledge
        if(!knowledge)return null
        const platformName=key=>({cuda:'NVIDIA CUDA',musa:T('摩尔线程 MUSA')})[key]??key
        const rows=key=>Array.isArray(knowledge[key])?knowledge[key]:[]
        const inScope=row=>row&&['cuda','musa'].includes(row.platform)&&typeof row.image_asset==='string'&&scope.has(row.server_id)
        const sha=value=>typeof value==='string'&&/^[a-f0-9]{64}$/.test(value)
        const runId=value=>typeof value==='string'&&/^[a-f0-9]{32}$/.test(value)
        const observations=rows('experience').filter(row=>inScope(row)&&row.check==='model_class_import'&&
          Object.hasOwn(importOutcomes,row.status)&&runId(row.operation_id)&&sha(row.evidence_sha256))
        const paired=pair=>Number.isFinite(pair?.baseline)&&pair.baseline>=0&&Number.isFinite(pair.candidate)&&pair.candidate>=0&&Number.isFinite(pair.delta)
        const scalar=value=>value===null||typeof value==='boolean'||Number.isFinite(value)||typeof value==='string'&&value.length<=100
        const settingValue=value=>value===null?T('未显式设置'):String(value)
        const comparisons=rows('performance').filter(row=>inScope(row)&&typeof row.setting==='string'&&scalar(row.baseline_value)&&scalar(row.candidate_value)&&
          runId(row.baseline_run_id)&&runId(row.candidate_run_id)&&row.baseline_run_id!==row.candidate_run_id&&sha(row.evidence_sha256)&&
          (advice.single_node_gpu_count==null||Array.isArray(row.gpu_ids)&&row.gpu_ids.length===advice.single_node_gpu_count&&
            row.gpu_ids.every(id=>Number.isSafeInteger(id)&&id>=0)&&new Set(row.gpu_ids).size===row.gpu_ids.length)&&
          row.context_length===advice.context_length&&row.concurrency===advice.concurrency&&
          (advice.input_tokens==null||row.input_tokens===advice.input_tokens)&&(advice.output_tokens==null||row.output_tokens===advice.output_tokens)&&
          Number.isInteger(row.requests_per_setting)&&row.requests_per_setting>0&&
          paired(row.metrics?.ttft_p95_ms)&&paired(row.metrics.output_tokens_per_second)).slice(0,2)
        const platforms=rows('platforms')
        const references=rows('references').filter(row=>row&&platforms.includes(row.platform)&&
          Object.hasOwn(platformGuidance,row.guidance)&&typeof row.title==='string'&&typeof row.url==='string'&&isHttpsReference(row.url))
        const versionScopes=rows('version_scopes').filter(row=>row&&scope.has(row.server_id)&&platforms.includes(row.platform)&&['cuda','musa'].includes(row.platform))
        function versionDetails(row){
          const toolkit=row.platform==='cuda'?'CUDA Toolkit':'MUSA Toolkit'
          const source=row.platform==='cuda'?'cuda_version_json':'musa_toolkit_package'
          const observed=row.toolkit_source===source&&typeof row.toolkit_version==='string'&&/^\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(row.toolkit_version)&&runId(row.operation_id)&&sha(row.evidence_sha256)
          const origin=row.platform==='cuda'?'https://docs.nvidia.com/cuda/archive/':'https://docs.mthreads.com/musa-sdk/version-'
          const match=observed&&(row.guide_version===row.toolkit_version||(row.platform==='musa'&&row.guide_version==='4.3.x'&&row.toolkit_version.startsWith('4.3.')))
          const url=row.platform==='cuda'?origin+row.guide_version+'/':origin+row.guide_version+'/introduction/'
          return h('div',{key:row.server_id+'/'+(row.image_asset??'')},
            h('strong',null,[row.server_id,row.image_asset].filter(Boolean).join(' · ')),
            h('p',null,T('GPU 驱动')+' · '+(Array.isArray(row.drivers)&&row.drivers.length?row.drivers.join(', '):T('待核对'))+' · '+toolkit+' · '+(observed?row.toolkit_version:T('待核对'))+
              ' · '+T('引擎版本')+' · '+(row.engine_version&&runId(row.operation_id)&&sha(row.evidence_sha256)?row.engine+' '+row.engine_version:T('待核对'))),
            observed&&(match&&row.guide_url===url?h('a',{href:url,target:'_blank',rel:'noopener noreferrer'},toolkit+' '+row.guide_version):
              h('span',null,T('此版本暂无收录的专版资料。'))))
        }
        const next=Object.hasOwn(knowledgeSteps,knowledge.next_step)?knowledgeSteps[knowledge.next_step]:knowledgeSteps.verify_environment
        const failure=observations.find(row=>row.status==='observed_failure'||row.status==='observed_success'&&row.runtime_import?.status==='observed_failure')
        return h('details',{'aria-label':T('部署知识与实测经验')},
          h('summary',null,T('部署知识与实测经验'),failure&&' · '+(failure.status==='observed_failure'?importOutcomes.observed_failure:runtimeImports.observed_failure)),
          !observations.length&&!comparisons.length&&h('p',null,T('当前条件下暂无可复用的实测记录。')),
          ...observations.map(row=>h('div',{key:row.operation_id},
            h('strong',null,importOutcomes[row.status]),
            h('p',null,[row.server_id,platformName(row.platform),row.engine,row.image_asset].filter(Boolean).join(' · ')),
            row.status==='needs_revalidation'&&Object.hasOwn(revalidationReasons,row.reason)&&h('p',null,revalidationReasons[row.reason]),
            row.status==='observed_failure'&&findingRows(row),
            row.status!=='needs_revalidation'&&row.runtime_import&&Object.hasOwn(runtimeImports,row.runtime_import.status)&&
              h('div',null,h('strong',null,runtimeImports[row.runtime_import.status]),
                row.runtime_import.status==='observed_failure'&&findingRows(row.runtime_import)),
            row.next_step!==knowledge.next_step&&Object.hasOwn(knowledgeSteps,row.next_step)&&h('p',null,knowledgeSteps[row.next_step]),
            row.status!=='needs_revalidation'&&kernelOrigin(row.loaded_kernel),
            h('details',null,h('summary',null,T('导入核验回执')),h('dl',{className:'infra-readiness'},
              h('div',null,h('dt',null,T('操作编号')),h('dd',null,row.operation_id)),
              h('div',null,h('dt',null,'SHA-256'),h('dd',null,row.evidence_sha256)))))),
          ...comparisons.map(row=>h('details',{key:row.evidence_sha256},h('summary',null,T('历史同负载 A/B')+' · '+row.setting),
            h('p',null,[row.server_id,platformName(row.platform),row.image_asset].join(' · ')),
            h('p',null,row.setting+' '+settingValue(row.baseline_value)+' → '+settingValue(row.candidate_value),' · '+row.context_length+' tokens · '+T('目标并发')+' '+row.concurrency,
              ' · '+T('每组请求数')+' '+row.requests_per_setting),
            h('p',null,T('热态')+' · TTFT P95 '+row.metrics.ttft_p95_ms.baseline+' → '+row.metrics.ttft_p95_ms.candidate+' ms'),
            h('p',null,T('热态')+' · '+T('输出 token/s')+' '+row.metrics.output_tokens_per_second.baseline+' → '+row.metrics.output_tokens_per_second.candidate),
            row.current_image_prepared===false&&h('p',null,T('历史镜像匹配。复测前请重新核验当前镜像、权重和运行依赖。')),
            ...(Array.isArray(row.limitations)?row.limitations:[]).filter(key=>Object.hasOwn(measurementLimits,key)).map(key=>
              h('p',{key},measurementLimits[key])),
            row.weight_evidence==='registered_manifest_and_matching_launch_metadata'&&
              h('p',null,T('权重依据为登记清单和启动时匹配的元数据，尚缺启动权重的完整内容核验。')),
            h('dl',{className:'infra-readiness'},
              h('div',null,h('dt',null,T('基线运行编号')),h('dd',null,row.baseline_run_id)),
              h('div',null,h('dt',null,T('候选运行编号')),h('dd',null,row.candidate_run_id)),
              h('div',null,h('dt',null,'SHA-256'),h('dd',null,row.evidence_sha256))))),
          h('p',null,next),
          knowledge.method==='controlled_baseline'&&h('details',null,h('summary',null,T('通用验证流程')),
            h('p',null,T('核验资源与环境，固定模型和负载测量基线。根据观测一次只调整一个因素，复测质量和性能，归档结果并核对现场恢复。'))),
          references.length>0&&h('details',null,h('summary',null,T('厂商参考资料')),
            ...versionScopes.map(versionDetails),
            ...references.map(row=>h('p',{key:row.url},h('a',{href:row.url,target:'_blank',rel:'noopener noreferrer'},row.title),
              ' · '+platformGuidance[row.guidance]))))
      }
      function hybridCapacity(advice, modelDigest){
        const capacity=advice.hybrid_capacity
        if(!capacity||!/^[a-f0-9]{64}$/.test(modelDigest)||capacity.model_manifest_sha256!==modelDigest||
           capacity.context_length!==advice.context_length||capacity.concurrency!==advice.concurrency)return null
        const {weights_bytes,full_attention_layers,linear_attention_layers,full_attention_kv_bytes_per_token_fp16:perToken,
          full_attention_kv_bytes_at_load_fp16:atLoad,context_length,concurrency}=capacity
        if(![weights_bytes,full_attention_layers,linear_attention_layers,perToken,atLoad,context_length,concurrency].every(n=>Number.isSafeInteger(n)&&n>0)||
           atLoad!==perToken*context_length*concurrency||capacity.next_check!=='measure_state_pool'||!Array.isArray(capacity.unknown)||
           !['linear_state_pool','runtime_peak_memory'].every(field=>capacity.unknown.includes(field)))return null
        const size=bytes=>{
          if(bytes>=1024**3)return (bytes/1024**3).toFixed(2)+' GiB'
          if(bytes>=1024**2)return (bytes/1024**2).toFixed(2)+' MiB'
          return bytes+' B'
        }
        return h('details',{'aria-label':T('混合注意力模型容量')},h('summary',null,T('混合注意力模型容量')),
          h('p',null,T('权重分片文件总大小')+' · '+size(weights_bytes)),
          h('p',null,T('完整注意力层')+' '+full_attention_layers+' · '+T('线性注意力层')+' '+linear_attention_layers),
          h('p',null,T('完整注意力 KV（FP16/BF16，分片前）')+' · '+perToken+' B/token × '+context_length+' tokens × '+concurrency+
            ' = '+atLoad+' B ('+size(atLoad)+')'),
          h('p',null,T('以上 KV 按所有并发请求占满上下文估算。线性状态池和运行时显存峰值须在目标设备上测量。')))
      }
      function observedDeployment(row){
        const observed=row.observed_baseline,proposal=row.proposal_template
        if(!observed||!proposal||!['sglang','vllm'].includes(row.engine)||row.nodes.length!==1)return null
        const node=row.nodes[0],evidence=proposal.recommendation_evidence,workload=proposal.plan.workload
        const jobId=id=>typeof id==='string'&&/^[a-f0-9]{32}$/.test(id)
        const sha=id=>typeof id==='string'&&/^[a-f0-9]{64}$/.test(id)
        if(observed.server_id!==node.server_id||JSON.stringify(observed.gpu_ids)!==JSON.stringify(node.gpu_ids)||
           observed.model_manifest_sha256!==evidence.model_manifest_sha256||observed.image_digest!==evidence.image_digest||
           !['launch','test'].includes(observed.action)||!jobId(observed.task_id)||!jobId(observed.job_id))return null
        const receipt=h('p',null,T('作业编号')+' ',h('code',null,observed.job_id),
          sha(observed.evidence_sha256)&&h('code',null,observed.evidence_sha256))
        if(observed.status==='incomplete'){
          const reason=observed.reason==='job_failed'?T('作业执行失败'):observed.reason==='test_required'?T('启动后尚待独立验收'):
            Object.hasOwn(deploymentComparisonReasons,observed.reason)?deploymentComparisonReasons[observed.reason]:null
          return h('details',null,h('summary',null,T('最近同配置作业缺少完整测量')),reason&&h('p',null,reason),receipt)
        }
        const layout=proposal.plan.serving?.parallel
        if(layout&&(!evidenceSha(row.layout_sha256)||observed.layout_sha256!==row.layout_sha256||!evidenceSha(observed.rank_evidence_sha256)||
           !sameFields(layout,observed.parallel)||observed.tp_size!==layout.tensor_parallel_size))return null
        const sample=observed.cases?.[0],quality=observed.quality,target=proposal.plan.ttft_slo_ms??null
        const qualityCount=workload?.quality_cases?.length??4
        if(workload?.quality_cases?(quality?.quality_scope!=='frozen_exact_chat_v1'||quality.quality_case_count!==qualityCount||
           !evidenceSha(quality.quality_set_sha256)):quality?.quality_set_sha256)return null
        if(observed.status!=='measured'||observed.action!=='test'||!sha(observed.evidence_sha256)||!jobId(observed.launch_job_id)||!sha(observed.launch_evidence_sha256)||
           (observed.ttft_slo_ms??null)!==target||observed.tp_size!==(row.tensor_parallel_size??row.total_gpus)||!Array.isArray(observed.cases)||observed.cases.length!==1||!sample||
           workload?.input_lengths?.length!==1||sample.input_length!==workload.input_lengths[0]||
           workload.concurrency?.length!==1||sample.concurrency!==workload.concurrency[0]||sample.expected_output_tokens!==workload.max_new_tokens||
           !Number.isSafeInteger(sample.successful)||sample.successful<2||sample.successful>32||sample.attempted!==sample.successful||
           sample.attempted!==(workload.requests_per_case??4)||sample.warmup_attempted!==2||sample.gpu_count!==row.total_gpus||
           quality?.passed!==qualityCount||quality.attempted!==qualityCount||!Number.isFinite(sample.elapsed_seconds)||sample.elapsed_seconds<=0||sample.ttft_p95_ms>sample.latency_p95_ms||
           ![sample.ttft_p95_ms,sample.latency_p95_ms,sample.output_tokens_per_second,sample.gpu_seconds_per_success].every(v=>Number.isFinite(v)&&v>=0))return null
        const goodput=sample.ttft_goodput
        if(target!==null){
          if(!Number.isFinite(target)||target<=0||target>600000||observed.ttft_target_met!==(sample.ttft_p95_ms<=target)||goodput?.ttft_slo_ms!==target||
             !Number.isSafeInteger(goodput.met)||goodput.met<0||goodput.met>sample.successful||goodput.exceeded!==sample.successful-goodput.met||
             goodput.failed!==0||goodput.unmeasured!==0||!Number.isFinite(goodput.requests_per_second)||
             Math.abs(goodput.requests_per_second-goodput.met/sample.elapsed_seconds)>1e-9)return null
        }else if(goodput!=null||observed.ttft_target_met!=null)return null
        return h('details',null,h('summary',null,T('同配置部署实测')),
          h('p',null,T('输入 / 输出 token')+' '+sample.input_length+' / '+sample.expected_output_tokens+' · '+T('目标并发')+' '+sample.concurrency),
          Number.isSafeInteger(sample.peak_client_concurrency)&&sample.peak_client_concurrency>0&&h('p',null,T('客户端在途请求峰值')+' '+sample.peak_client_concurrency),
          h('p',null,T('质量检查')+' '+quality.passed+'/'+quality.attempted+' · '+T('计时请求')+' '+sample.successful+'/'+sample.attempted),
          h('p',null,'TTFT P95 '+measurementNumber(sample.ttft_p95_ms)+' ms · E2E P95 '+measurementNumber(sample.latency_p95_ms)+' ms'),
          goodput&&h('p',null,T('首 token 目标 (ms)')+' '+target+' · P95 '+T(observed.ttft_target_met?'目标内完成':'超过目标')+' · '+
            T('目标内完成')+' '+goodput.met+'/'+sample.attempted+' · '+T('每秒达标请求')+' '+measurementNumber(goodput.requests_per_second)),
          h('p',null,T('输出 token/s')+' '+measurementNumber(sample.output_tokens_per_second)+' · '+T('每个成功请求的 GPU·秒')+' '+measurementNumber(sample.gpu_seconds_per_success)),receipt)
      }
      function matchesProposal(proposal,node,kind,modelDigest){
        const plan=proposal?.plan,evidence=proposal?.recommendation_evidence
        return !!plan&&Object.keys(proposal).sort().join(',')==='limits,plan,reason,recommendation_evidence'&&
          typeof proposal.reason==='string'&&proposal.limits&&typeof proposal.limits==='object'&&plan.kind===kind&&
          evidence&&/^[a-f0-9]{64}$/.test(modelDigest)&&evidence.model_manifest_sha256===modelDigest&&
          /^sha256:[a-f0-9]{64}$/.test(evidence.image_digest)&&/^[a-f0-9]{64}$/.test(evidence.observation_digest)&&
          [evidence.model_revision,evidence.image_revision].every(r=>r==null||Number.isSafeInteger(r)&&r>0)&&
          !plan.authorization_id&&plan.machine_id===node.server_id&&plan.model_asset===node.model_asset&&plan.image_asset===node.image_asset&&
          JSON.stringify(plan.gpu_ids)===JSON.stringify(node.gpu_ids)
      }
      const jobId=value=>typeof value==='string'&&/^[a-f0-9]{32}$/.test(value)
      const evidenceSha=value=>typeof value==='string'&&/^[a-f0-9]{64}$/.test(value)
      const calibrationSource=value=>value&&jobId(value.task_id)&&jobId(value.job_id)&&evidenceSha(value.evidence_sha256)
      const replayReference=value=>calibrationSource(value)&&evidenceSha(value.approval_sha256)&&Object.keys(value).length===4
      const replaySettlement=(after,replay)=>jobId(after?.task_id)&&jobId(after.job_id)&&evidenceSha(after.settlement_sha256)&&
        Object.keys(after).length===3&&after.task_id!==replay?.task_id&&after.job_id!==replay?.job_id
      function sameReplayScope(left,right){
        return (left?.collector_sha256??null)===(right?.collector_sha256??null)&&
          ['calibration_replay','calibration_replay_after'].every(key=>
            sameFields(left?.[key]??null,right?.[key]??null)&&sameFields(right?.[key]??null,left?.[key]??null))
      }
      function replayScopeMatches({plan,limits,recommendation_evidence:evidence}){
        const replay=evidence?.calibration_replay,after=evidence?.calibration_replay_after,sequential=plan?.serving?.weight_load_mode==='sequential'
        if(replay==null)return evidence?.collector_sha256==null&&after==null&&(plan?.kind!=='capacity_calibration'||!sequential||
          calibrationSource(evidence?.calibration_failure)&&evidenceSha(evidence.calibration_failure.failure_log_sha256))
        return replayReference(replay)&&(after==null||replaySettlement(after,replay))&&plan?.kind==='capacity_calibration'&&sequential&&
          evidence.calibration==null&&evidence.calibration_failure==null&&evidence.pid_limit_failure==null&&
          Number.isSafeInteger(limits?.pid_limit)&&limits.pid_limit>=64&&limits.pid_limit<=1024&&limits.pid_limit===evidence.single_node_pid_limit&&
          evidenceSha(evidence.pid_parent_sha256)&&evidenceSha(evidence.executor_binding_sha256)&&evidenceSha(evidence.collector_sha256)
      }
      const sameFields=(sent,frozen)=>sent===frozen||(sent!==null&&typeof sent==='object'&&frozen!==null&&typeof frozen==='object'&&
        Array.isArray(sent)===Array.isArray(frozen)&&(!Array.isArray(sent)||sent.length===frozen.length)&&
        Object.keys(sent).every(k=>Object.hasOwn(frozen,k)&&sameFields(sent[k],frozen[k])))
      function matchesWorkload(scope,engine,input,output,evidence){
        const available=scope.context_length-(engine==='sglang'?2:0)
        const bound=evidence?.input_tokens!==undefined||evidence?.output_tokens!==undefined
        return Number.isSafeInteger(input)&&input>=16&&input<=16384&&Number.isSafeInteger(output)&&output>=8&&output<=512&&
          input+output<=available&&output===(scope.output_tokens??48)&&input===(scope.input_tokens??Math.min(1024,available-output))&&
          (!evidence||(bound?evidence.input_tokens===input&&evidence.output_tokens===output:output===48&&input===Math.min(1024,available-48)))
      }
      function pipelineMemoryMatches(plan,geometry,memory){
        const layout=plan?.serving?.parallel,ids=plan?.gpu_ids,layers=layout?.pipeline_layers,values=memory?.static_mib_by_rank
        const width=layout?.tensor_parallel_size*(layout?.prefill_context_parallel_size??1)
        if(!Number.isSafeInteger(width)||width<1||!Array.isArray(layers)||layers.length<2||layers.length!==layout.pipeline_parallel_size||
           !layers.every(n=>Number.isSafeInteger(n)&&n>0)||!Array.isArray(ids)||ids.length!==layers.length*width||
           ids.some(gpu=>!Number.isSafeInteger(gpu)||gpu<0)||new Set(ids).size!==ids.length||
           !Array.isArray(values)||values.length!==ids.length||!values.every(n=>Number.isFinite(n)&&n>0)||
           geometry?.placement!=='planned'||geometry.world_size!==ids.length||!sameFields(layers,geometry.pipeline_layers)||
           !Array.isArray(geometry.ranks)||geometry.ranks.length!==ids.length)return false
        if(memory.basis==='dense_safetensors_v1'){
          if(!evidenceSha(memory.profile_sha256))return false
        }else if(memory.basis!=='whole_model_fallback'||memory.profile_sha256!=null||values.some(n=>n!==values[0]))return false
        const boundaries=[0]
        for(const count of layers)boundaries.push(boundaries.at(-1)+count)
        return geometry.ranks.every((r,i)=>{
          const stage=Math.floor(i/width)
          return r?.rank===i&&r.gpu_id===ids[i]&&r.server_id===plan.machine_id&&r.pipeline_rank===stage&&
            r.layer_start===boundaries[stage]&&r.layer_end===boundaries[stage+1]
        })
      }
      function pipelineMemoryDetails(plan,geometry,memory){
        if(!(plan?.serving?.parallel?.pipeline_parallel_size>1))return null
        const valid=pipelineMemoryMatches(plan,geometry,memory)
        return h('details',null,h('summary',null,T('流水线逐卡显存预算')),
          valid?h('div',null,h('p',null,T(memory.basis==='dense_safetensors_v1'?'依据权重张量头和流水线分层估算。':'缺少逐层权重记录，沿用整模型的保守估算。')),
            h('p',{className:'infra-meta'},T('下列数值包含权重、KV 和静态余量，工作区另计。')),
            ...geometry.ranks.map(r=>h('p',{key:r.rank},'Rank '+r.rank+' · GPU '+r.gpu_id+' · PP '+r.pipeline_rank+' · '+
              memory.static_mib_by_rank[r.rank].toFixed(2)+' MiB'))):
          h('p',{className:'infra-meta'},T(memory==null?'此记录未保存逐卡预算。':'预算与当前卡序或分层无法核对。')))
      }
      function hasMlaPcpBudget(plan,capacity,placement){
        return capacity!=null||placement!=null||plan?.serving?.parallel?.prefill_context_parallel_size>1&&plan.serving.attention_backend==='flashmla'
      }
      function mlaPcpBudgetMatches(plan,geometry,capacity,placement,modelDigest,imageDigest){
        const serving=plan?.serving,layout=serving?.parallel,ids=plan?.gpu_ids,devices=placement?.devices,ranks=geometry?.ranks
        const load=plan?.workload?.concurrency
        if(!capacity||serving?.disable_cuda_graph!==true||serving.attention_backend!=='flashmla'||!Number.isSafeInteger(serving.context_length)||
           serving.context_length<1||layout?.tensor_parallel_size!==1||
           layout.prefill_context_parallel_size!==2||(layout.pipeline_parallel_size??1)!==1||(layout.decode_context_parallel_size??1)!==1||
           layout.enable_expert_parallel||geometry?.placement!=='planned'||geometry.world_size!==2||!Array.isArray(ranks)||ranks.length!==2||
           !Array.isArray(ids)||ids.length!==2||new Set(ids).size!==2||!ids.every(n=>Number.isSafeInteger(n)&&n>=0)||
           !evidenceSha(placement?.machine_fingerprint)||!Array.isArray(devices)||devices.length!==2||
           !Array.isArray(load)||!load.length||!load.every(n=>Number.isSafeInteger(n)&&n>=1&&n<=16))return false
        const physical=devices.every((card,i)=>card?.gpu_id===ids[i]&&typeof card.uuid==='string'&&/^GPU-[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i.test(card.uuid)&&
          Array.isArray(card.compute_capability)&&card.compute_capability.length===2&&card.compute_capability[0]===9&&
          Number.isInteger(card.compute_capability[1])&&card.compute_capability[1]>=0&&card.compute_capability[1]<=9&&
          ranks[i]?.rank===i&&ranks[i].prefill_context_rank===i&&ranks[i].gpu_id===ids[i]&&ranks[i].server_id===plan.machine_id)
        const c=capacity,blocks=Math.ceil(serving.context_length/64)*Math.max(...load)+1
        return physical&&devices[0].uuid.toLowerCase()!==devices[1].uuid.toLowerCase()&&evidenceSha(modelDigest)&&/^sha256:[a-f0-9]{64}$/.test(imageDigest)&&
          c.model_manifest_sha256===modelDigest&&c.image_digest===imageDigest&&c.context_length===serving.context_length&&c.concurrency===Math.max(...load)&&
          c.tensor_parallel_size===1&&c.prefill_context_parallel_size===2&&c.cache_dtype==='torch.bfloat16'&&c.cache_block_size===64&&
          Number.isSafeInteger(c.layers)&&c.layers>=1&&c.layers<=256&&c.required_cache_blocks===blocks&&
          c.cache_bytes_per_block_per_rank===c.layers*64*1152&&c.required_kv_bytes_per_rank===blocks*c.cache_bytes_per_block_per_rank&&
          Number.isFinite(c.planning_static_mib_per_rank)&&c.planning_static_mib_per_rank>=c.required_kv_bytes_per_rank/1024**2&&
          c.planning_instance_mib_per_rank===c.planning_static_mib_per_rank+2048
      }
      function frozenMlaPcpMatches(p){
        const c=p.mla_pcp_capacity,placement=p.mla_pcp_placement,image=p.assets?.image
        const fixed=image?.engine==='vllm'&&image.platform==='cuda'&&image.environment?.packages?.vllm==='0.35.0'
        if(!hasMlaPcpBudget(p.plan,c,placement)&&!(fixed&&p.plan?.serving?.parallel?.prefill_context_parallel_size>1)&&
           p.capacity_rule!=='vllm-035-mla-pcp-budget-v1')return true
        return fixed&&p.capacity_rule==='vllm-035-mla-pcp-budget-v1'&&
          mlaPcpBudgetMatches(p.plan,p.assets.parallel_layout,c,placement,p.assets.model?.manifest_digest,image.digest)
      }
      function mlaPcpBudgetDetails(plan,capacity,placement,valid){
        if(!hasMlaPcpBudget(plan,capacity,placement))return null
        return h('details',null,h('summary',null,T('MLA PCP 逐卡预算与算力')),
          valid?placement.devices.map((card,rank)=>h('p',{key:card.uuid},'Rank '+rank+' · GPU '+card.gpu_id+' · SM '+card.compute_capability.join('.')+' · ',
            h('code',null,card.uuid),h('br'),T('负载所需 KV')+' '+(capacity.required_kv_bytes_per_rank/1024**2).toFixed(2)+' MiB · '+
            T('计划实例预算下限')+' '+capacity.planning_instance_mib_per_rank.toFixed(2)+' MiB')):
          h('p',{className:'infra-meta'},T('无法核对两张卡的身份、算力或逐卡预算。')))
      }
      function capacityTrial(row,advice,modelDigest,proposal){
        if(row.basis!=='capacity_estimate'||row.nodes.length!==1||row.nodes[0].role!=='serve'||
           !['sglang','vllm'].includes(row.engine)||!matchesProposal(proposal,row.nodes[0],'deploy_verify',modelDigest))return false
        const {plan,limits,recommendation_evidence:evidence}=proposal,{serving,workload}=plan
        if(advice.concurrency<1||advice.concurrency>8||advice.context_length<512||advice.context_length>32768||
           typeof plan.title!=='string'||plan.title.length<2||plan.title.length>80||typeof plan.goal!=='string'||plan.goal.length<5||plan.goal.length>2400||
           proposal.reason.length<5||proposal.reason.length>1600||plan.target_task_id||plan.engine_source_profile||plan.candidate_ids?.length||
           ![undefined,'single','auto'].includes(plan.strategy)||(plan.performance_required??true)!==true||
           evidence.calibration||evidence.calibration_failure||evidence.pid_limit_failure||evidence.executor_binding_sha256||!reviewLimits(plan,limits)||
           serving?.context_length!==advice.context_length||
           !validMemoryFraction(row.mem_fraction_static)||serving.mem_fraction_static!==row.mem_fraction_static||
           !/^[a-z0-9_]{1,40}$/.test(serving.attention_backend??'')||
           row.memory_parameter!==(row.engine==='vllm'?'--gpu-memory-utilization':'--mem-fraction-static')||
           !sameFields([advice.concurrency],workload?.concurrency)||workload.input_lengths?.length!==1||
           !matchesWorkload(advice,row.engine,workload.input_lengths[0],workload.max_new_tokens,evidence)||
           workload.requests_per_case!==Math.max(4,advice.concurrency)||
           (plan.ttft_slo_ms??null)!==(advice.experiment_protocol?.ttft_slo_ms??null))return false
        const layout=serving.parallel,ranks=row.parallel_layout?.ranks
        if(!layout)return !row.parallel_layout&&row.tensor_parallel_size===row.total_gpus&&
          row.topology===(row.total_gpus===1?'single_gpu':'single_node_tp')
        const {tensor_parallel_size:tp,pipeline_parallel_size:pp=1,prefill_context_parallel_size:pcp=1,decode_context_parallel_size:dcp=1}=layout
        const modes=[pp>1&&'pp',pcp>1&&'pcp',dcp>1&&'dcp',layout.enable_expert_parallel&&'ep'].filter(Boolean)
        const topology=modes.length?'single_node_'+(modes.length>1?'mixed':modes[0]):row.total_gpus===1?'single_gpu':'single_node_tp'
        return row.engine==='vllm'&&row.topology===topology&&tp===row.tensor_parallel_size&&
          [tp,pp,pcp,dcp].every(n=>Number.isSafeInteger(n)&&n>=1&&n<=row.total_gpus)&&tp*pp*pcp===row.total_gpus&&
          row.parallel_layout?.placement==='planned'&&row.parallel_layout.world_size===row.total_gpus&&Array.isArray(ranks)&&ranks.length===row.total_gpus&&
          ranks.every((r,i)=>r?.rank===i&&r.server_id===plan.machine_id&&r.gpu_id===plan.gpu_ids[i])&&
          (!layout.pipeline_layers?.length||sameFields(layout.pipeline_layers,row.parallel_layout.pipeline_layers))&&
          (!hasMlaPcpBudget(plan,row.mla_pcp_capacity,row.mla_pcp_placement)||
           mlaPcpBudgetMatches(plan,row.parallel_layout,row.mla_pcp_capacity,row.mla_pcp_placement,modelDigest,evidence.image_digest))&&
          (row.pipeline_memory==null||pipelineMemoryMatches(plan,row.parallel_layout,row.pipeline_memory))
      }
      function calibratedTrial(row,advice,modelDigest){
        const proposal=row.proposal_template,plan=proposal?.plan,source=proposal?.recommendation_evidence?.calibration
        if(!calibrationSource(source)||row.engine!=='sglang'||row.nodes.length!==1||row.tensor_parallel_size!==row.total_gpus||
           proposal.recommendation_evidence.calibration_failure||proposal.recommendation_evidence.pid_limit_failure||!replayScopeMatches(proposal)||
           !matchesProposal(proposal,row.nodes[0],'deploy_verify',modelDigest)||!evidenceSha(proposal.recommendation_evidence.executor_binding_sha256)||
           plan.strategy!=='single'||plan.performance_required!==true||plan.serving?.context_length!==advice.context_length||
           row.mem_fraction_static!=null&&(!validMemoryFraction(row.mem_fraction_static)||row.mem_fraction_static!==(plan.serving.mem_fraction_static??.18))||
           !calibrationGpuReadings(row.required_free_mib,row.nodes[0].gpu_ids)||!row.required_free_mib.every(n=>n>0)||
           !reviewLimits(plan,proposal.limits)||plan.workload?.concurrency?.length!==1||
           plan.workload.concurrency[0]!==advice.concurrency||plan.workload.input_lengths?.length!==1||
           !matchesWorkload(advice,row.engine,plan.workload.input_lengths[0],plan.workload.max_new_tokens,proposal.recommendation_evidence)||
           plan.workload.requests_per_case!==Math.max(4,2*advice.concurrency)||
           (plan.ttft_slo_ms??null)!==(advice.experiment_protocol?.ttft_slo_ms??null))return false
        return true
      }
      function reviewLimits(plan,limits){
        const positive=value=>Number.isFinite(value)&&value>0
        return Number.isSafeInteger(limits.cpu_cores)&&[limits.cpu_cores,limits.memory_gib,limits.disk_gib,limits.duration_seconds].every(positive)&&
          limits.cpu_cores<=256&&limits.memory_gib>=0.5&&limits.memory_gib<=4096&&limits.disk_gib>=0.1&&limits.disk_gib<=100000&&
          Number.isSafeInteger(limits.duration_seconds)&&limits.duration_seconds>=120&&limits.duration_seconds<=14400&&plan.deadline_seconds===limits.duration_seconds&&
          (limits.pid_limit==null||Number.isSafeInteger(limits.pid_limit)&&limits.pid_limit>=64&&limits.pid_limit<=1024)&&
          (limits.cpu_ids==null||Array.isArray(limits.cpu_ids)&&limits.cpu_ids.length>0&&limits.cpu_ids.length<=limits.cpu_cores&&
           new Set(limits.cpu_ids).size===limits.cpu_ids.length&&limits.cpu_ids.every(n=>Number.isSafeInteger(n)&&n>=0&&n<=8191))
      }
      function calibrationTemplate(target){
        const proposal=target.proposal_template
        if(!matchesProposal(proposal,target,'capacity_calibration',target.model_manifest_sha256))return null
        const {plan,limits,recommendation_evidence:evidence}=proposal,load=plan.workload
        const failure=evidence.calibration_failure,pid=evidence.pid_limit_failure,replay=evidence.calibration_replay
        if(!replayScopeMatches(proposal)||!sameReplayScope(evidence,target))return null
        if(pid&&(!failure||!validPidFailure(pid)||pid.task_id===failure.task_id||limits.pid_limit!==640||
          !sameFields(pid,target.pid_limit_failure)))return null
        if(failure||plan.serving?.weight_load_mode&&replay==null){
          if(plan.serving?.weight_load_mode!=='sequential'||!calibrationSource(failure)||!evidenceSha(failure.failure_log_sha256))return null
        }
        const single=(values,n)=>Array.isArray(values)&&values.length===1&&values[0]===n
        if(!/^[a-f0-9]{64}$/.test(evidence.executor_binding_sha256)||evidence.image_digest!==target.image_digest||evidence.observation_digest!==target.observation_digest||
          ![evidence.model_revision,evidence.image_revision].every(r=>Number.isSafeInteger(r)&&r>0)||plan.strategy!=='single'||plan.performance_required!==false||
          plan.serving?.context_length!==target.context_length||!single(load?.concurrency,target.concurrency)||
          load.input_lengths?.length!==1||!matchesWorkload(target,target.engine,load.input_lengths[0],load.max_new_tokens,evidence)||
          load.requests_per_case!==target.concurrency||!reviewLimits(plan,limits))return null
        return proposal
      }
      function validPidFailure(row){
        return calibrationSource(row)&&evidenceSha(row.failure_log_sha256)&&row.pid_limit===512&&
          ['pids.events.local.max','pids.events.max'].includes(row.counter)&&Number.isSafeInteger(row.first)&&row.first>=0&&
          Number.isSafeInteger(row.last)&&row.last>row.first&&Number.isSafeInteger(row.sample_count)&&row.sample_count>=2
      }
      function pidFailureScope(row,limit){
        return validPidFailure(row)&&h('p',null,T('设备链接失败的原作业')+' ',h('code',null,row.job_id),
          ' · PID '+row.pid_limit+(limit?' → '+limit:'')+' · '+row.counter+' '+row.first+' → '+row.last+' · '+T('样本数')+' '+row.sample_count)
      }
      function replayDetails({calibration_replay:replay,collector_sha256:collector,calibration_replay_after:after}={}){
        return replayReference(replay)&&evidenceSha(collector)&&h('details',null,h('summary',null,T('采集器复测的原校准')),
          h('p',null,T('原任务')+' ',h('code',null,replay.task_id),' · '+T('校准作业')+' ',h('code',null,replay.job_id)),
          h('p',null,T('原测量回执摘要')+' ',h('code',null,replay.evidence_sha256)),
          h('p',null,T('原审批摘要')+' ',h('code',null,replay.approval_sha256)),
          h('p',null,T('本次采集器摘要')+' ',h('code',null,collector)),
          replaySettlement(after,replay)&&h('p',null,T('上次失败或取消的复测')+' · '+T('原任务')+' ',h('code',null,after.task_id),
            ' · '+T('校准作业')+' ',h('code',null,after.job_id),h('br'),T('上次复测结算摘要')+' ',h('code',null,after.settlement_sha256)))
      }
      function proposalScope(plan,limits,showSandbox=true,evidence){
        if(!Array.isArray(plan?.workload?.input_lengths)||!Array.isArray(plan.workload.concurrency))return null
        const failure=evidence?.calibration_failure
        return h('div',null,h('p',null,T('输入 / 输出 token')+' · '+plan.workload.input_lengths.join(', ')+' / '+plan.workload.max_new_tokens+' · '+T('目标并发')+' '+plan.workload.concurrency.join(', ')),
          plan.serving?.weight_load_mode==='sequential'&&h('p',null,T('逐个加载权重分片'),calibrationSource(failure)&&evidenceSha(failure.failure_log_sha256)&&
            h('span',null,' · '+T('线程创建失败的原作业')+' ',h('code',null,failure.job_id))),
          pidFailureScope(evidence?.pid_limit_failure,limits?.pid_limit),
          replayDetails(evidence??{}),
          plan.kind==='deploy_verify'&&h('p',null,T('计时请求')+' '+plan.workload.requests_per_case,
            Number.isFinite(plan.ttft_slo_ms)&&' · TTFT ≤ '+plan.ttft_slo_ms+' ms'),
          limits&&h('p',null,T('CPU核心')+' '+limits.cpu_cores+' · '+T('内存 GiB')+' '+limits.memory_gib+' · '+T('工作区磁盘 GiB')+' '+limits.disk_gib+
            ' · PID '+(limits.pid_limit??512)+' · '+T('授权时限 秒')+' '+limits.duration_seconds),
          showSandbox&&plan.kind==='capacity_calibration'&&h('p',{className:'infra-meta'},T('校准使用无网络的临时容器。结束后回收该容器，保留测量回执。')))
      }
      function calibrationGpuReadings(values,gpus){
        if(!Array.isArray(values)||values.length!==gpus.length||!values.every(v=>Number.isSafeInteger(v)&&v>=0))return null
        return values.map((v,i)=>'GPU '+gpus[i]+' '+v+' MiB').join(' / ')
      }
      function calibrationMemoryWindows(windows,gpus){
        const phases=localizedMap({loaded:'模型加载',warmed:'预热',generated:'生成'})
        if(!windows||!Object.keys(phases).some(key=>Object.hasOwn(windows,key)))return null
        const duration=value=>Number.isFinite(value)&&value>=0
        const count=value=>Number.isSafeInteger(value)&&value>=0
        const rows=Object.entries(phases).map(([key,label])=>{
          const row=windows[key],usage=calibrationGpuReadings(row?.sampled_max_used_mib,gpus)
          const valid=row&&count(row.sample_count)&&count(row.failed_samples)&&duration(row.window_ms)&&
            (row.max_gap_ms===null||duration(row.max_gap_ms)&&row.max_gap_ms<=row.window_ms)&&
            (row.sample_count===0?row.sampled_max_used_mib===null:usage!==null)
          if(!valid)return h('div',{key},h('dt',null,label),h('dd',null,T('缺测')))
          return h('div',{key},h('dt',null,label),h('dd',null,usage??T('无有效样本'),
            h('p',{className:'infra-meta'},T('采样窗口')+' '+measurementNumber(row.window_ms)+' ms · '+T('有效样本')+' '+row.sample_count,
              row.failed_samples>0&&' · '+T('采样失败')+' '+row.failed_samples,
              ' · '+T('最长采样空档')+' '+(row.max_gap_ms===null?T('缺测'):measurementNumber(row.max_gap_ms)+' ms'))))
        })
        return h('details',null,h('summary',null,T('阶段内采到的最大已用显存')),h('p',null,T('读数来自整张 GPU。采样间隔内可能出现更高的占用。')),
          h('dl',{className:'infra-readiness'},...rows))
      }
      function allocatorHighWater(value,gpus){
        if(!['torch_cuda_native_allocator','torch_musa_native_allocator'].includes(value?.source)||value.scope!=='process_since_init_or_last_reset'||
          !Array.isArray(value.ranks)||value.ranks.length!==gpus.length)return null
        const musa=value.source==='torch_musa_native_allocator',runtime=value.allocator
        if(musa){
          if(runtime?.backend!=='native')return null
          const upstream=runtime.torch_musa==='2.13.0.post1'&&runtime.torch_musa_runtime===undefined&&runtime.sglang==='0.5.17'&&
            typeof runtime.torch==='string'&&/^2\.13\.\d+[A-Za-z0-9.+-]{0,40}$/.test(runtime.torch)&&
            runtime.memory_sha256==='e23e7cca09209771069586452f1edae5233ca0ebc873b29ec85a5c6bbde400ba'
          const vendor=runtime.torch==='2.9.0.post1'&&runtime.torch_musa===runtime.torch&&runtime.torch_musa_runtime==='2.9.0.post1+0217ad8'&&
            runtime.sglang==='0.0.0.dev15644+gba75c5389.d20261021'&&runtime.memory_sha256==='ca19fa2b5416e5314e53678b65cc4a6613ab615a8851c76a3b254dbf29c4b4ba'
          if(!upstream&&!vendor)return null
        }
        const phases=localizedMap({loaded:'加载后',warmed:'预热后',generated:'生成后'})
        const rows=[]
        for(const [i,rank] of value.ranks.entries()){
          if(rank?.rank!==i||rank.gpu_id!==gpus[i])return null
          for(const [phase,label] of Object.entries(phases)){
            const reading=rank.checkpoints?.[phase]
            if(!reading||![reading.allocated_peak_bytes,reading.reserved_peak_bytes].every(n=>Number.isSafeInteger(n)&&n>=0)||
              reading.allocated_peak_bytes>reading.reserved_peak_bytes)return null
            rows.push(h('div',{key:i+'-'+phase},h('dt',null,'Rank '+i+' · GPU '+rank.gpu_id+' · '+label),
              h('dd',null,T('已分配峰值')+' '+measurementNumber(reading.allocated_peak_bytes/1048576)+' MiB · '+
                T('已预留峰值')+' '+measurementNumber(reading.reserved_peak_bytes/1048576)+' MiB')))
          }
        }
        return h('details',null,h('summary',null,T('PyTorch 进程显存高水位')),
          musa&&h('p',null,'MUSA · torch_musa '+(runtime.torch_musa_runtime||runtime.torch_musa)+' · PyTorch '+runtime.torch+' · SGLang '+runtime.sglang),
          h('p',null,T('各检查点读取本进程分配器自初始化或上次重置以来的峰值。')),
          h('dl',{className:'infra-readiness'},...rows))
      }
      function driverHighWater(value,gpus){
        if(value?.source!=='nvidia_smi_accounting'||value.scope!=='process_lifetime_to_checkpoint'||
          !Array.isArray(value.ranks)||value.ranks.length!==gpus.length)return null
        const phases=localizedMap({loaded:'加载后',warmed:'预热后',generated:'生成后'})
        const rows=[]
        for(const [i,rank] of value.ranks.entries()){
          if(rank?.rank!==i||rank.gpu_id!==gpus[i])return null
          let previous=0
          for(const [phase,label] of Object.entries(phases)){
            const peak=rank.checkpoints?.[phase]?.max_used_mib
            if(!Number.isSafeInteger(peak)||peak<=0||peak<previous)return null
            previous=peak
            rows.push(h('div',{key:i+'-'+phase},h('dt',null,'Rank '+i+' · GPU '+rank.gpu_id+' · '+label),h('dd',null,peak+' MiB')))
          }
        }
        return h('details',null,h('summary',null,T('NVIDIA 驱动记录的进程显存高水位')),
          h('p',null,T('各检查点显示驱动从该进程启动以来在对应物理卡上记录的最大显存占用。')),
          h('dl',{className:'infra-readiness'},...rows))
      }
      function calibrationMeasurementsView(observations,missing,gpus,diagnostic){
        const gaps=localizedMap({rank_device_mapping:'Rank 与物理设备的对应关系',phase_memory_peaks:'分阶段显存峰值',phase_memory_samples:'阶段内显存采样不完整',
          state_pool_allocation:'状态池分配量',rank_state_pool:'各 rank 的状态池分配',device_memory_samples:'设备剩余显存采样',
          rank_allocator_high_water:'PyTorch 进程显存高水位',rank_driver_high_water:'NVIDIA 驱动记录的进程显存高水位'})
        const stages=localizedMap({before_start:'启动前',loaded:'加载后',warmed:'预热后',generated:'生成后'})
        const unmeasured=Array.isArray(missing)?missing.filter(key=>Object.hasOwn(gaps,key)):[]
        const mapping=observations?.rank_device_mapping
        const mapped=Array.isArray(mapping)&&mapping.length===gpus.length&&new Set(gpus).size===gpus.length&&
          mapping.every((row,i)=>row?.rank===i&&row.gpu_id===gpus[i])&&!unmeasured.includes('rank_device_mapping')
        const pools=observations?.rank_state_pool
        const dtype=value=>typeof value==='string'&&/^[a-z][a-z0-9_]{0,30}$/.test(value)
        const pooled=mapped&&!unmeasured.includes('rank_state_pool')&&Array.isArray(pools)&&pools.length===gpus.length&&pools.every((row,i)=>
          row?.rank===i&&row.gpu_id===gpus[i]&&[row.slots,row.layers,row.conv_bytes,row.ssm_bytes,row.storage_bytes].every(v=>Number.isSafeInteger(v)&&v>0)&&
          dtype(row.ssm_dtype)&&Array.isArray(row.conv_dtypes)&&row.conv_dtypes.length>0&&row.conv_dtypes.every(dtype))
        const samples=Object.entries(stages).map(([key,label])=>{
          const reading=calibrationGpuReadings(observations?.device_free_mib?.[key],gpus)
          return reading&&h('p',{key},label+' · '+reading)
        }).filter(Boolean)
        const reasons=localizedMap({container_identity:'容器身份无法核验',container_inventory:'容器进程清单无法核验',
          device_inventory:'设备清单无法核验',resident_count:'驻卡进程数超出采集范围',scheduler_markers:'调度器标记不齐或不匹配',
          unattributed_resident:'存在无法归属的驻卡进程',scheduler_residency:'部分已标记的调度器缺少驻卡记录',
          process_generation:'进程身份不一致',process_visibility:'进程设备可见性无法核验',
          visibility_absent:'调度进程缺少可见设备声明',visibility_duplicate:'调度进程的可见设备声明重复',
          visibility_limit:'调度进程的环境大小超出读取上限',visibility_invalid:'调度进程的可见设备声明无效',
          visibility_denied:'无权读取调度进程的可见设备声明',
          sampled:'已采到驻卡进程',inspection_denied:'进程检查权限不足'})
        const phases=['loaded','warmed'],checks=diagnostic?.checkpoints
        const showDiagnostic=!mapped&&unmeasured.includes('rank_device_mapping')&&diagnostic?.expected_ranks===gpus.length&&
          Number.isSafeInteger(diagnostic.marker_count)&&diagnostic.marker_count>=0&&diagnostic.marker_count<=1048576&&typeof diagnostic.markers_match==='boolean'&&
          (!diagnostic.markers_match||diagnostic.marker_count===gpus.length)&&phases.every(p=>Object.hasOwn(reasons,checks?.[p]?.reason)&&
            (checks[p].marker_count===undefined||Number.isSafeInteger(checks[p].marker_count)&&checks[p].marker_count>=0&&checks[p].marker_count<=1048576)&&
            (checks[p].residents===undefined||Number.isSafeInteger(checks[p].residents)&&checks[p].residents>=0&&checks[p].residents<=8192)&&
            (checks[p].reason!=='sampled'||checks[p].marker_count===gpus.length&&checks[p].residents>=gpus.length&&checks[p].residents<=256))
        return h('div',null,unmeasured.length>0&&h('p',null,T('仍缺测')+' · '+unmeasured.map(key=>gaps[key]).join(' / ')),
          showDiagnostic&&h('details',null,h('summary',null,T('调度器身份核验')),
            h('p',null,T('实收 / 预期标记')+' · '+diagnostic.marker_count+' / '+gpus.length+' · '+T(diagnostic.markers_match?'标记匹配':'标记未核实')),
            diagnostic.markers_match&&phases.every(p=>checks[p].reason==='sampled')&&h('p',null,T('两个阶段均有采样，调度器身份与物理设备的对应关系未通过交叉核验。')),
            ...phases.map(p=>h('p',{key:p},stages[p]+' · '+reasons[checks[p].reason]+(checks[p].residents===undefined?'':' · '+T('驻卡进程数')+' '+checks[p].residents)+
              (checks[p].marker_count===undefined?'':' · '+T('实收 / 预期标记')+' '+checks[p].marker_count+' / '+gpus.length)))),
          mapped&&h('p',null,T('已核验的 TP 设备')+' · '+mapping.map(row=>'Rank '+row.rank+' → GPU '+row.gpu_id).join(' / ')),
          pooled&&h('details',null,h('summary',null,T('各 rank 的状态池分配')),
            ...pools.map(row=>h('p',{key:row.rank},'Rank '+row.rank+' → GPU '+row.gpu_id+' · '+T('槽数')+' '+row.slots+' · '+T('层数')+' '+row.layers,
              h('br'),T('实际存储')+' '+row.storage_bytes+' B · Conv '+row.conv_bytes+' B ('+row.conv_dtypes.join(', ')+') · SSM '+row.ssm_bytes+' B ('+row.ssm_dtype+')'))),
          calibrationMemoryWindows(observations?.phase_memory_samples,gpus),
          mapped&&!unmeasured.includes('rank_driver_high_water')&&driverHighWater(observations?.rank_driver_high_water,gpus),
          mapped&&!unmeasured.includes('rank_allocator_high_water')&&allocatorHighWater(observations?.rank_allocator_high_water,gpus),
          samples.length>0&&h('details',null,h('summary',null,T('阶段结束时的剩余显存')),...samples),
          observations?.state_pool_log&&statePoolLog(observations.state_pool_log))
      }
      function calibrationDetails(advice,scope,modelDigest,requestControl,reviewPid){
        const plan=advice.calibration
        if(!plan||plan.ready_for_execution!==false||!Number.isSafeInteger(plan.target_count)||plan.target_count<1||
          !Array.isArray(plan.targets)||plan.targets.length!==Math.min(plan.target_count,8)||!/^[a-f0-9]{64}$/.test(modelDigest))return null
        const labels=(keys,map)=>Array.isArray(keys)&&keys.length>0&&keys.every(k=>Object.hasOwn(map,k))?keys.map(k=>map[k]).join(' / '):null
        const required=labels(plan.required_measurements,calibrationMeasurements),phases=labels(plan.phases,calibrationPhases)
        const blockers=plan.execution_blockers?.length===0&&Array.isArray(plan.execution_blockers)?'':labels(plan.execution_blockers,calibrationBlockers)
        if(!required||!phases||blockers===null||!plan.targets.every(target=>target&&scope.has(target.server_id)&&target.engine==='sglang'&&
          typeof target.model_asset==='string'&&target.model_asset&&target.model_manifest_sha256===modelDigest&&typeof target.image_asset==='string'&&target.image_asset&&
          /^sha256:[a-f0-9]{64}$/.test(target.image_digest)&&/^[a-f0-9]{64}$/.test(target.observation_digest)&&
          target.context_length===advice.context_length&&target.concurrency===advice.concurrency&&
          target.input_tokens===advice.input_tokens&&target.output_tokens===advice.output_tokens&&Array.isArray(target.gpu_ids)&&target.gpu_ids.length>0&&
          target.gpu_ids.every(gpu=>Number.isSafeInteger(gpu)&&gpu>=0)&&new Set(target.gpu_ids).size===target.gpu_ids.length))return null
        return h('details',{'aria-label':T('容量校准计划')},h('summary',null,T('容量校准计划')),
          blockers&&h('p',null,T('执行校准还需准备')+' · '+blockers),
          h('dl',{className:'infra-readiness'},
            h('div',null,h('dt',null,T('待核验的测量项')),h('dd',null,required)),
            h('div',null,h('dt',null,T('测量阶段')),h('dd',null,phases))),
          plan.targets.length<plan.target_count&&h('p',null,T('已展示的校准目标')+' '+plan.targets.length+' / '+plan.target_count),
          ...plan.targets.map(target=>{
            const receipt=target.state_pool_observation,proposal=!blockers&&!target.review_blocker&&calibrationTemplate(target),prior=target.calibration_observation
            const archived=prior&&prior.cleanup_confirmed===true&&prior.capacity_verified===false&&/^[a-f0-9]{32}$/.test(prior.task_id)&&
              /^[a-f0-9]{32}$/.test(prior.job_id)&&/^[a-f0-9]{64}$/.test(prior.evidence_sha256)&&prior.server_id===target.server_id&&
              prior.model_manifest_sha256===target.model_manifest_sha256&&prior.image_digest===target.image_digest&&
              JSON.stringify(prior.gpu_ids)===JSON.stringify(target.gpu_ids)&&prior.workload?.concurrency===target.concurrency&&
              matchesWorkload(target,target.engine,prior.workload.input_tokens,prior.workload.output_tokens)
            const log=receipt&&/^[a-f0-9]{32}$/.test(receipt.source_task_id)&&/^[a-f0-9]{32}$/.test(receipt.run_id)&&
              /^[a-f0-9]{64}$/.test(receipt.recipe_sha256)&&statePoolLog(receipt.state_pool_log)
            return h('section',{key:JSON.stringify([target.server_id,target.image_asset,target.gpu_ids])},h('h5',null,target.server_id+' · GPU '+target.gpu_ids.join(', ')),
              h('p',null,target.engine+' · '+T('模型资产')+' '+target.model_asset+' · '+T('镜像资产')+' '+target.image_asset),
              h('p',null,target.context_length+' tokens · '+T('目标并发')+' '+target.concurrency),
              Object.hasOwn(schedulerHooks,target.scheduler_hook)&&h('p',{className:'infra-meta'},schedulerHooks[target.scheduler_hook]),
              !blockers&&target.review_blocker&&Object.hasOwn(calibrationBlockers,target.review_blocker)&&h('p',null,T('执行校准还需准备')+' · '+calibrationBlockers[target.review_blocker]),
              ['review_collector_replay','review_pending_collector_replay'].includes(target.review_blocker)&&replayDetails(target),
              !blockers&&!target.review_blocker&&!proposal&&(target.calibration_replay!=null||target.proposal_template?.recommendation_evidence?.calibration_replay!=null)&&
                h('p',{role:'alert'},T('采集器复测来源或配额不符，请重新比较。')),
              !proposal&&pidFailureScope(target.pid_limit_failure),
              target.pid_limit_review_available===true&&['review_pid_limit','review_pid_headroom'].includes(target.review_blocker)&&
                validPidFailure(target.pid_limit_failure)&&btn(T('核验余量并审阅一次 640 PID 校准'),()=>reviewPid(target),false),
              archived&&Object.hasOwn(calibrationBlockers,target.trial_blocker)&&h('p',null,T('部署试跑还需准备')+' · '+calibrationBlockers[target.trial_blocker]),
              log&&h('div',null,h('p',null,T('历史运行编号')+' ',h('code',null,receipt.run_id)),log),
              archived&&h('details',null,h('summary',null,T('匹配本次负载的校准回执')),h('p',null,T('校准作业')+' · ',h('code',null,prior.job_id)),
                calibrationMeasurementsView(prior.observations,prior.missing_measurements,target.gpu_ids,prior.rank_diagnostic),h('p',null,'SHA-256 · ',h('code',null,prior.evidence_sha256))),
              proposal&&requestControl(target,proposal))
          }))
      }
      const layoutMetrics={resource_efficiency:['gpu_seconds_per_success','每个成功请求的 GPU·秒'],
        latency:['ttft_p95_ms','首 token 延迟 P95 (ms)'],throughput:['ttft_goodput.requests_per_second','每秒达标请求']}
      const layoutReasons=localizedMap({needs_ttft_slo:'请设置首 token 延迟目标，以测量每秒达标请求。',awaiting_tests:'请完成其余布局的独立验收后再次比较。',
        engine_protocol_mismatch:'计时接口不同。请选择同一引擎比较服务器。',measurement_origin_missing:'缺少客户端计时来源或精度回执，请重新测量。',
        measurement_origin_mismatch:'计时客户端或连接方式不同，请用同一客户端和连接方式重新测量。',
        candidate_limit:'候选过多。请缩小节点范围后再次比较。',tied:'本批测量的最优值并列。',slo_unmet:'本批布局都未满足首 token 延迟目标。'})
      function layoutLabel(row){
        const layout=row.parallel
        if(!layout)return 'TP '+row.gpu_ids.length
        return ['TP '+layout.tensor_parallel_size,layout.pipeline_parallel_size>1&&'PP '+layout.pipeline_parallel_size,
          layout.prefill_context_parallel_size>1&&'Prefill CP '+layout.prefill_context_parallel_size,
          layout.decode_context_parallel_size>1&&'Decode CP '+layout.decode_context_parallel_size,layout.enable_expert_parallel&&'EP'].filter(Boolean).join(' · ')
      }
      function layoutReceipt(row){
        const count=row.gpu_ids?.length
        if(row.topology===undefined&&row.layout_sha256===undefined)return row.parallel==null&&row.rank_evidence_sha256==null
        if(!evidenceSha(row.layout_sha256))return false
        if(!row.parallel)return row.rank_evidence_sha256==null&&row.topology===(count===1?'single_gpu':'single_node_tp')
        const {tensor_parallel_size:tp,pipeline_parallel_size:pp=1,prefill_context_parallel_size:pcp=1,decode_context_parallel_size:dcp=1,
          enable_expert_parallel:ep=false,pipeline_layers:layers=[]}=row.parallel
        const modes=[pp>1&&'pp',pcp>1&&'pcp',dcp>1&&'dcp',ep&&'ep'].filter(Boolean)
        return row.engine==='vllm'&&row.platform==='cuda'&&evidenceSha(row.rank_evidence_sha256)&&typeof ep==='boolean'&&
          [tp,pp,pcp,dcp].every(n=>Number.isSafeInteger(n)&&n>=1&&n<=count)&&tp*pp*pcp===count&&tp%dcp===0&&
          Array.isArray(layers)&&(!layers.length||layers.length===pp&&layers.every(n=>Number.isSafeInteger(n)&&n>=1))&&
          row.topology===(modes.length?'single_node_'+(modes.length===1?modes[0]:'mixed'):count===1?'single_gpu':'single_node_tp')
      }
      function layoutEvidence(report,candidates){
        const rows=report.results
        const count=report.single_node_gpu_count
        if((count!=null&&(!Number.isInteger(count)||count<1||count>8))||!evidenceSha(report.evidence_sha256)||report.tested_layouts!==report.total_layouts||
           !Array.isArray(rows)||rows.length!==report.total_layouts||new Set(rows.map(row=>row?.job_id)).size!==rows.length)return false
        const sites=report.comparison_scope==='across_servers'
        const within=report.comparison_scope==='within_server'
        const withOrigin=sites||within
        if(report.comparison_scope!=null&&!withOrigin)return false
        if(sites&&(!Array.isArray(report.server_ids)||report.server_ids.length<2||JSON.stringify(report.server_ids)!==JSON.stringify([...new Set(rows.map(r=>r?.server_id))].sort())))return false
        if(withOrigin&&(report.timing_scope!=='host_client_end_to_end'||report.cost_scope!=='timed_gpu_seconds_only'||report.precision!=='bfloat16'||
           !['local','ssh','ssh_chain','existing_tunnel'].includes(report.transport)))return false
        if(!rows.every(row=>row&&layoutReceipt(row)&&jobId(row.job_id)&&jobId(row.task_id)&&evidenceSha(row.evidence_sha256)&&jobId(row.launch_job_id)&&
          evidenceSha(row.launch_evidence_sha256)&&evidenceSha(row.model_manifest_sha256)&&/^sha256:[a-f0-9]{64}$/.test(row.image_digest)&&
          (!row.calibration||calibrationSource(row.calibration))&&typeof row.server_id==='string'&&
          (sites||row.server_id===rows[0].server_id)&&(!within||row.engine==='vllm'&&row.platform==='cuda'&&row.image_digest===rows[0].image_digest)&&
          (!withOrigin||row.model_manifest_sha256===rows[0].model_manifest_sha256&&['sglang','vllm'].includes(row.engine)&&row.engine===rows[0].engine&&
            (!report.comparison_engine||row.engine===report.comparison_engine)&&
            ['cuda','musa'].includes(row.platform)&&Number.isFinite(row.gpu_seconds_per_success)&&row.gpu_seconds_per_success>=0)&&
          Number.isSafeInteger(row.input_tokens)&&row.input_tokens>0&&Number.isSafeInteger(row.output_tokens)&&row.output_tokens>0&&
          (report.input_tokens==null||row.input_tokens===report.input_tokens)&&(report.output_tokens==null||row.output_tokens===report.output_tokens)&&
          (row.peak_client_concurrency===undefined||Number.isSafeInteger(row.peak_client_concurrency)&&row.peak_client_concurrency===report.concurrency)&&
          Array.isArray(row.gpu_ids)&&row.gpu_ids.length>0&&(count==null||row.gpu_ids.length===count)&&new Set(row.gpu_ids).size===row.gpu_ids.length&&row.gpu_ids.every(n=>Number.isSafeInteger(n)&&n>=0)&&
          Number.isFinite(row.value)&&row.value>=0&&Number.isSafeInteger(row.attempted)&&row.attempted>0&&row.successful===row.attempted&&
          (!candidates||candidates.some(candidate=>{
            const obs=candidate?.observed_baseline
            const sample=obs?.cases?.[0]
            const value=report.objective==='throughput'?sample?.ttft_goodput?.requests_per_second:sample?.[report.metric]
            return candidate?.nodes.length===1&&candidate.nodes[0].server_id===row.server_id&&JSON.stringify(candidate.nodes[0].gpu_ids)===JSON.stringify(row.gpu_ids)&&
              (!row.topology||candidate.topology===row.topology)&&(!row.parallel||candidate.layout_sha256===row.layout_sha256&&
                obs?.layout_sha256===row.layout_sha256&&obs.rank_evidence_sha256===row.rank_evidence_sha256&&
                sameFields(row.parallel,obs.parallel)&&sameFields(obs.parallel,row.parallel))&&
              (!withOrigin||candidate.engine===row.engine&&candidate.nodes[0].model_asset===row.model_asset&&candidate.nodes[0].image_asset===row.image_asset&&
                sample?.gpu_seconds_per_success===row.gpu_seconds_per_success)&&
              obs?.status==='measured'&&obs.task_id===row.task_id&&obs.job_id===row.job_id&&obs.evidence_sha256===row.evidence_sha256&&
              obs.launch_job_id===row.launch_job_id&&obs.launch_evidence_sha256===row.launch_evidence_sha256&&
              obs.model_manifest_sha256===row.model_manifest_sha256&&obs.image_digest===row.image_digest&&
              sample?.successful===row.successful&&sample.attempted===row.attempted&&sample.input_length===row.input_tokens&&
              sample.expected_output_tokens===row.output_tokens&&sample.peak_client_concurrency===row.peak_client_concurrency&&value===row.value
          }))))return false
        const winner=report.winner
        if(winner===null)return ['tied','slo_unmet'].includes(report.reason)
        return rows.some(row=>row.job_id===winner?.job_id&&row.task_id===winner.task_id&&row.server_id===winner.server_id&&
          row.topology===winner.topology&&row.layout_sha256===winner.layout_sha256&&row.rank_evidence_sha256===winner.rank_evidence_sha256&&
          sameFields(row.parallel,winner.parallel)&&sameFields(winner.parallel,row.parallel)&&JSON.stringify(row.gpu_ids)===JSON.stringify(winner.gpu_ids)&&row.value===winner.value)
      }
      function layoutDecision(report,{candidates,openTask,saveControl}={}){
        if(!report||!Object.hasOwn(layoutMetrics,report.objective)||report.metric!==layoutMetrics[report.objective][0]||
          !Number.isSafeInteger(report.tested_layouts)||!Number.isSafeInteger(report.total_layouts)||report.total_layouts<2||
          report.tested_layouts<0||report.tested_layouts>report.total_layouts)return null
        const metric=T(layoutMetrics[report.objective][1])
        const heading=T(report.comparison_scope==='across_servers'?'同负载跨服务器比较':'同负载布局比较'),measured=report.status==='measured'
        if(measured&&!layoutEvidence(report,candidates))return h('p',{role:'alert'},T('比较结论与本次实测作业不一致。'))
        const reason=layoutReasons[report.reason]??deploymentComparisonReasons[report.reason]
        const outside=report.unmeasured_topologies
        const omitted=Array.isArray(outside)&&outside.length>0&&outside.every(k=>Object.hasOwn(deploymentTopologies,k))&&
          h('p',null,T('未参与本次实测排名的布局')+' · '+outside.map(k=>deploymentTopologies[k]).join(' / '))
        if(!measured)return ['not_comparable','awaiting_tests'].includes(report.status)&&h('section',{'aria-label':heading},h('h5',null,heading),
          h('p',null,T('已测布局')+' '+report.tested_layouts+' / '+report.total_layouts+' · '+(reason??T('不满足对照条件'))),omitted)
        const winner=report.winner
        return h('section',{'aria-label':heading},h('h5',null,heading),h('p',null,winner?
          T('本批实测优选')+' · '+winner.server_id+' · '+layoutLabel(winner)+' · '+metric+' '+measurementNumber(winner.value):reason),omitted,
          report.comparison_scope==='across_servers'&&h('p',null,T('从同一客户端测量端到端请求，包含到各服务器的网络耗时。成本按计时批次的 GPU 秒计。')+' · '+report.precision+' · '+report.transport),
          h('details',null,h('summary',null,T('已测布局')+' '+report.tested_layouts+' / '+report.total_layouts),
            ...report.results.map(row=>h('div',{key:row.job_id},h('p',null,row.server_id+' · GPU '+row.gpu_ids.join(', ')+' · '+metric+' '+measurementNumber(row.value)),
              row.parallel&&h('p',null,layoutLabel(row)+' · '+T('独立请求的 rank 记录')+' · ',h('code',null,row.rank_evidence_sha256)),
              row.engine&&h('p',null,[row.engine+' '+(row.engine_version??''),row.gpu_model,row.driver,
                T('每个成功请求的 GPU·秒')+' '+measurementNumber(row.gpu_seconds_per_success)].filter(Boolean).join(' · ')),
              h('p',null,T('输入 / 输出 token')+' '+row.input_tokens+' / '+row.output_tokens+' · '+T('计时请求')+' '+row.successful+'/'+row.attempted,
                Number.isFinite(row.mem_fraction_static)&&' · '+T(row.engine==='vllm'?'vLLM 总显存使用比例':'静态显存比例')+' '+row.mem_fraction_static),
              row.peak_client_concurrency!==undefined&&h('p',null,T('客户端在途请求峰值')+' '+row.peak_client_concurrency),
              row.model_asset&&row.image_asset&&h('p',null,T('模型资产')+' '+row.model_asset+' · '+T('镜像资产')+' '+row.image_asset),
              h('p',null,T('验收作业')+' · ',h('code',null,row.job_id)),
              h('p',null,T('启动作业')+' · ',h('code',null,row.launch_job_id)),
              row.calibration&&h('p',null,T('校准作业')+' · ',h('code',null,row.calibration.job_id)),
              openTask&&btn(T('查看验收任务'),()=>openTask(row.task_id),false)))),
          saveControl&&saveControl(report))
      }
      function SavedLayoutDecisions({openTask,updated,conversation}){
        const [opened,setOpened]=useState(false),[entries,setEntries]=useState(null),[chosen,setChosen]=useState(null),[error,setError]=useState('')
        const [sharing,setSharing]=useState(false),pending=useRef(false),listing=useRef(0),selection=useRef(0)
        const session=conversation?.id
        async function list(){
          const ticket=++listing.current
          setError('')
          try{
            const reply=await rpc('layout-decision-list',{})
            if(ticket!==listing.current)return
            if(!Array.isArray(reply?.decisions)||!reply.decisions.every(d=>evidenceSha(d?.id)&&typeof d.model_asset==='string'&&Object.hasOwn(layoutMetrics,d.objective)))
              throw new Error(T('未能核对已保存的比较结论。'))
            setEntries(reply.decisions)
          }catch(e){if(ticket===listing.current)setError(e.message)}
        }
        useEffect(()=>{setChosen(null);setEntries(null);if(opened)list();return ()=>{listing.current++;selection.current++}},[opened,updated,session])
        async function read(entry){
          const ticket=++selection.current
          setError('');setChosen(null)
          try{
            const item=await rpc('layout-decision-get',{id:entry.id,...(session?{session_id:session}:{})})
            if(ticket!==selection.current)return
            if(item?.id!==entry.id||item.report?.evidence_sha256!==entry.id||item.report.model_asset!==entry.model_asset||
              item.report.objective!==entry.objective||item.report.status!=='measured'||!['verified','changed_or_missing'].includes(item.source_status)||
              !layoutEvidence(item.report)||session&&typeof item.shared!=='boolean')throw new Error(T('未能核对已保存的比较结论。'))
            setChosen({...item,session})
          }catch(e){if(ticket===selection.current)setError(e.message)}
        }
        async function setAccess(){
          if(pending.current||!chosen||!session||chosen.session!==session||!chosen.shared&&chosen.source_status!=='verified')return
          const ticket=selection.current,shared=!chosen.shared,id=chosen.id
          pending.current=true;setSharing(true);setError('')
          try{
            const receipt=await rpc(shared?'layout-decision-share':'layout-decision-unshare',{id,session_id:session})
            if(ticket!==selection.current)return
            if(receipt?.id!==id||receipt.session_id!==session||receipt.shared!==shared)throw new Error(T('请重新核对结论与目标对话。'))
            setChosen({...chosen,shared})
          }catch(e){if(ticket===selection.current)setError(e.message)}
          finally{pending.current=false;setSharing(false)}
        }
        const date=value=>{const d=new Date(typeof value==='number'?value*1000:value);return Number.isFinite(d.getTime())?d.toLocaleString(locale?.getSnapshot().active??'zh-CN'):''}
        return h('details',{onToggle:e=>setOpened(e.currentTarget.open)},h('summary',null,T('已保存的部署比较')),
          error&&h('p',{role:'alert'},domainDiagnostic(error)),entries?.length===0&&h('p',null,T('尚无已保存的比较结论。')),
          entries?.map(entry=>btn(entry.model_asset+' · '+deploymentObjectives[entry.objective]+' · '+date(entry.created),()=>read(entry),false,false,
            {key:entry.id,'aria-pressed':entry.id===chosen?.id})),
          chosen&&h('div',null,h('p',null,chosen.report.context_length+' tokens · '+T('目标并发')+' '+chosen.report.concurrency+' · '+
              (chosen.report.single_node_gpu_count!=null?T('单机 GPU 数')+' '+chosen.report.single_node_gpu_count+' · ':'')+
              (chosen.report.single_node_pid_limit!=null?'PID '+chosen.report.single_node_pid_limit+' · ':'')+
              T(chosen.source_status==='verified'?'验收原件已核对':'验收原件已变更或缺失。以下为保存时的结论。')),
            layoutDecision(chosen.report,{openTask}),
            session&&chosen.session===session&&(chosen.shared||chosen.source_status==='verified')&&h('div',null,
              h('p',null,T('目标任务对话')+' · '+conversation.title+' · ',h('code',null,session)),
              btn(T(chosen.shared?'撤销对话引用':'供此任务对话引用'),setAccess,sharing))))
      }
      function deploymentAdviceView(advice,label,openDraft,scope,modelDigest,requestControl,openTask,saveControl,reviewPid){
        const report=advice.layout_comparison
        const pcpChecks=Array.isArray(advice.prefill_context_checks)?advice.prefill_context_checks.filter(row=>row&&scope.has(row.server_id)&&
          typeof row.image_asset==='string'&&typeof row.model_asset==='string'&&Object.hasOwn(pcpDiagnostics,row.reason)):[]
        const sameLoad=report?.objective===advice.objective&&report.context_length===advice.context_length&&report.concurrency===advice.concurrency&&
          report.input_tokens===advice.input_tokens&&report.output_tokens===advice.output_tokens&&
          (report.comparison_engine??null)===(advice.comparison_engine??null)&&
          (report.ttft_slo_ms??null)===(advice.experiment_protocol?.ttft_slo_ms??null)
        const card=(row,index)=>h('section',{key:index},h('h5',null,deploymentTopologies[row.topology]+' · '+row.engine),
          h('p',null,T(row.basis==='calibrated_trial'?'按本次负载完成校准':row.basis==='reviewed_draft'?'草稿已通过静态预检':'根据容量估算'),' · GPU '+row.total_gpus,
            Number.isInteger(row.tensor_parallel_size)&&' · TP '+row.tensor_parallel_size),
          ...row.nodes.map(n=>h('p',{key:n.server_id},n.server_id+' · GPU '+n.gpu_ids.join(', '),
            n.role==='prefill'?' · Prefill':n.role==='decode'?' · Decode':n.role==='head'?' · '+T('Ray 头节点'):n.role==='worker'?' · '+T('Ray 工作节点'):'')),
          row.required_checks?.length>0&&h('p',null,T('仍需核验')+' · '+row.required_checks.map(label).join(' / ')),
          row.basis==='calibrated_trial'&&h('div',null,h('p',null,T('校准作业')+' · ',h('code',null,row.proposal_template.recommendation_evidence.calibration.job_id)),
            h('p',null,T('试跑前每张卡所需空闲显存')+' · '+calibrationGpuReadings(row.required_free_mib,row.nodes[0].gpu_ids)),
            openTask&&btn(T('查看校准任务'),()=>openTask(row.proposal_template.recommendation_evidence.calibration.task_id),false),
            requestControl({...row.nodes[0],model_manifest_sha256:modelDigest},row.proposal_template)),
          row.proposal_template&&row.basis!=='calibrated_trial'&&btn(T('下载资源申请草案'),()=>saveComparisonJSON(row.proposal_template,'pilot-deployment-proposal.json'),false),
          capacityTrial(row,advice,modelDigest,row.proposal_template)&&requestControl({...row.nodes[0],model_manifest_sha256:modelDigest},
            row.proposal_template,saved=>capacityTrial(row,advice,modelDigest,{plan:saved.plan,limits:saved.limits,reason:row.proposal_template.reason,recommendation_evidence:saved.recommendation_evidence})&&
              (row.pipeline_memory==null||sameFields(row.pipeline_memory,saved.pipeline_memory)&&pipelineMemoryMatches(saved.plan,saved.assets?.parallel_layout,saved.pipeline_memory))&&
              frozenMlaPcpMatches(saved)&&['mla_pcp_capacity','mla_pcp_placement'].every(k=>sameFields(row[k],saved[k])&&sameFields(saved[k],row[k]))),
          typeof row.source_task_id==='string'&&/^[0-9a-f]{32}$/.test(row.source_task_id)&&
            btn(T('查看方案准备状态'),()=>openDraft(row.source_task_id),false),
          observedDeployment(row),
          row.optimization_history?.length>0&&h('details',null,h('summary',null,T('同一基线的调优记录')),
            ...row.optimization_history.map(entry=>h('details',{key:entry.experiment_id},h('summary',null,
              entry.factor+' · '+String(entry.value)+' · '+operationState(entry.status)),h('pre',null,JSON.stringify(entry,null,2))))),
          h('details',null,h('summary',null,T('部署参数与资产')),
            row.topology==='vllm_ray'&&h('p',null,row.context_length+' tokens · '+T('最大并发')+' '+row.max_concurrency),
            (Number.isFinite(row.mem_fraction_static)||row.memory_parameter)&&h('p',null,
              Number.isFinite(row.mem_fraction_static)&&T(row.engine==='vllm'?'设备总显存使用比例':'静态显存比例')+' '+row.mem_fraction_static,
              row.memory_parameter&&h('code',null,' '+row.memory_parameter)),
            ...row.nodes.map(n=>h('p',{key:n.server_id},n.server_id+' · '+T('模型资产')+' '+n.model_asset+' · '+T('镜像资产')+' '+n.image_asset,
              !Number.isFinite(row.mem_fraction_static)&&Number.isFinite(n.mem_fraction_static)&&' · '+T('静态显存比例')+' '+n.mem_fraction_static)),
            pipelineMemoryDetails(row.proposal_template?.plan,row.parallel_layout,row.pipeline_memory),
            mlaPcpBudgetDetails(row.proposal_template?.plan,row.mla_pcp_capacity,row.mla_pcp_placement,
              mlaPcpBudgetMatches(row.proposal_template?.plan,row.parallel_layout,row.mla_pcp_capacity,row.mla_pcp_placement,modelDigest,row.proposal_template?.recommendation_evidence?.image_digest)),
            row.parallel_layout&&h('details',null,h('summary',null,T('各 rank 的计划分组与层段')),h('pre',null,JSON.stringify(row.parallel_layout,null,2))),
            row.proposal_template&&h('details',null,h('summary',null,T('资源申请草案')),h('pre',null,JSON.stringify(row.proposal_template,null,2)))))
        return h('section',{className:'infra-advice','aria-label':T('部署建议')},h('h4',null,T('部署建议')),
          h('p',null,deploymentObjectives[advice.objective],' · '+advice.context_length+' tokens · '+T('目标并发')+' '+advice.concurrency,
            advice.single_node_gpu_count!=null&&' · '+T('单机 GPU 数')+' '+advice.single_node_gpu_count,
            advice.single_node_pid_limit!=null&&' · PID '+advice.single_node_pid_limit,
            advice.input_tokens!=null&&' · '+T('每请求输入 token')+' '+advice.input_tokens,
            advice.output_tokens!=null&&' · '+T('每请求输出上限')+' '+advice.output_tokens,
            Number.isFinite(advice.experiment_protocol?.ttft_slo_ms)&&' · '+T('首 token 延迟目标（毫秒）')+' '+advice.experiment_protocol.ttft_slo_ms),
          sameLoad&&layoutDecision(report,{candidates:[advice.preferred,...advice.alternatives].filter(Boolean),openTask,saveControl}),
          pcpChecks.length>0&&h('details',null,h('summary',null,T('Prefill 上下文并行适用范围')),
            ...pcpChecks.map(row=>h('p',{key:row.server_id+'-'+row.image_asset},[row.server_id,row.model_asset,row.image_asset,
              typeof row.engine_version==='string'&&'vLLM '+row.engine_version,domainDiagnostic(row.reason)].filter(Boolean).join(' · ')))),
          advice.preferred?h('div',null,h('strong',null,T(sameLoad&&report.winner?.job_id&&report.winner.job_id===advice.preferred.observed_baseline?.job_id?'已测部署方案':'建议先测的方案')),card(advice.preferred,'preferred')):
            h('p',null,T('现有证据不足以选择部署方案。')),
          advice.blocking_checks.length>0&&h('div',null,h('strong',null,T('仍需核验')),h('ul',null,
            ...advice.blocking_checks.map(key=>h('li',{key},label(key))))),
          evidenceSha(modelDigest)&&advice.checkpoint_capacity?.model_manifest_sha256===modelDigest&&
            Array.isArray(advice.checkpoint_capacity.nodes)&&advice.checkpoint_capacity.nodes.filter(n=>n&&scope.has(n.server_id)&&
              evidenceSha(n.observation_sha256)&&['historical','current'].includes(n.manifest_basis)&&Number.isSafeInteger(n.gpu_count)&&n.gpu_count>0&&
              Number.isSafeInteger(n.nominal_bytes)&&n.nominal_bytes>0&&Number.isSafeInteger(n.weight_bytes)&&n.weight_bytes>n.nominal_bytes)
              .map(n=>h('p',{key:'checkpoint-'+n.server_id},n.server_id+' · '+T(n.manifest_basis==='historical'?'历史清单权重文件':'当前清单权重文件')+
                ' '+(n.weight_bytes/1024**3).toFixed(2)+' GiB · '+T('策略内物理显存')+' '+(n.nominal_bytes/1024**3).toFixed(2)+
                ' GiB ('+n.gpu_count+' GPU) · '+T('权重显存差额')+' '+((n.weight_bytes-n.nominal_bytes)/1024**3).toFixed(2)+' GiB · '+
                T('按一份原精度权重整卡驻留估算，KV 和运行时另计。'),wholeNodeWeightEstimate(n))),
          advice.ray_preparation?.length>0&&h('p',null,deploymentTopologies.vllm_ray+' · '+advice.ray_preparation.map(label).join(' / ')),
          advice.ray_scan_truncated===true&&h('p',{className:'infra-meta'},T('仅比较了最近匹配的 Ray 草稿。选择目标节点可缩小查询范围。')),
          h('p',null,T('下一项优化实验')+' · '+deploymentExperiments[advice.next_experiment]),
          calibrationDetails(advice,scope,modelDigest,requestControl,reviewPid),
          advice.experiment_protocol?.needs_ttft_slo&&h('p',null,T('请设置首 token 延迟目标，以测量每秒达标请求。')),
          advice.alternatives.length>0&&h('details',null,h('summary',null,T('其他可比较方案')), ...advice.alternatives.map(card)),
          hybridCapacity(advice,modelDigest),deploymentKnowledge(advice,scope))
      }
      function wholeNodeWeightEstimate(row){
        const node=row.whole_node
        if(!node||!Number.isSafeInteger(node.gpu_count)||node.gpu_count<row.gpu_count||
           !Number.isSafeInteger(node.nominal_bytes)||node.nominal_bytes<row.nominal_bytes)return null
        const count=node.minimum_weight_gpu_count
        if(node.nominal_bytes<row.weight_bytes?count!==null:
           !Number.isSafeInteger(count)||count<1||count>node.gpu_count)return null
        const widths=node.attention_tp_widths
        const checked=count!==null&&Array.isArray(widths)&&widths.length<=8&&widths.every((w,i)=>
          Number.isInteger(w)&&w>=count&&w<=Math.min(8,node.gpu_count)&&(i===0||w>widths[i-1]))
        return h('small',{className:'infra-meta'},' · '+T('整机物理显存')+' '+(node.nominal_bytes/1024**3).toFixed(2)+' GiB ('+
          node.gpu_count+' GPU) · '+(count===null?T('全节点显存仍低于权重文件大小')+' '+((row.weight_bytes-node.nominal_bytes)/1024**3).toFixed(2)+' GiB':
          T('存放权重至少需要的卡数')+' '+count+' · '+(checked?
            (widths.length?T('通过权重总量和注意力头数初筛的 TP 宽度')+' '+widths.join(', '):T('TP1–TP8 中没有宽度同时满足权重总量和注意力头数。'))+
              ' · '+T('部署前仍需核验各卡显存、引擎与授权。'):T('可用并行布局须另行核验。'))))
      }
      function validPairWidths(pair){
        const widths=pair.tensor_ranks_by_role,shared=pair.tensor_ranks_per_node,protocol=pair.pd_aux_protocol
        if(widths===undefined){
          if(protocol!==undefined||!Number.isInteger(shared)||shared<1||shared>8)return false
        }else{
          if(shared!==undefined||pair.proposed_transport!=='ssh_tcp'||!widths||Object.keys(widths).length!==2||
            !Number.isInteger(widths.prefill)||!Number.isInteger(widths.decode)||pair.pd_online_serving===true||pair.pd_decode_radix_cache===true)return false
          if(protocol===undefined){
            if(widths.prefill<1||widths.prefill>=widths.decode||widths.decode>8||widths.decode%widths.prefill!==0)return false
          }else if(protocol!=='source_rank_v1'||widths.prefill!==4||widths.decode!==2||(pair.pd_page_size??1)!==1||pair.pd_parallel||pair.pd_runtime)return false
        }
        return Array.isArray(pair.roles)&&pair.roles.length===2&&pair.roles.every((row,i)=>row?.role===['prefill','decode'][i]&&
          Array.isArray(row.gpu_ids)&&row.gpu_ids.length===(widths?widths[row.role]:shared)&&
          row.gpu_ids.every((gpu,j)=>Number.isInteger(gpu)&&gpu>=0&&gpu<=127&&(!widths||j===0||gpu>row.gpu_ids[j-1]))&&
          new Set(row.gpu_ids).size===row.gpu_ids.length)
      }
      function kvPageSizeField(value,change,disabled){
        return h('label',null,T('每个 KV 页的 token 数'),h('select',{value,disabled,onChange:e=>change(Number(e.target.value))},
          ...[1,2,4].map(size=>h('option',{key:size,value:size},String(size)))))
      }
      function PairDraftAdoption({proposal,query,onSaved}){
        const [title,setTitle]=useState(T('双节点推理方案')),[model,setModel]=useState('')
        const [prefix,setPrefix]=useState(false),[online,setOnline]=useState(false)
        const [concurrentEvidence,setConcurrentEvidence]=useState(false)
        const [pageSize,setPageSize]=useState(1)
        const [site,setSite]=useState({prefill:{},decode:{}}),[busy,setBusy]=useState(false),[error,setError]=useState(''),[saved,setSaved]=useState(null)
        const submission=useRef({}),current=useRef(true)
        useEffect(()=>{current.current=true;return ()=>{current.current=false}},[])
        const limits=proposal.limits_per_node,rdma=proposal.proposed_transport==='rdma'
        const tunable=!rdma&&proposal.tensor_ranks_by_role===undefined
        const canCapture=tunable&&online&&!prefix&&proposal.next_checks.includes('review_musa_tcp_site')&&
          Number.isInteger(proposal.max_concurrency)&&proposal.max_concurrency>=2&&proposal.max_concurrency<=8
        useEffect(()=>{if(!canCapture)setConcurrentEvidence(false)},[canCapture])
        const ports=role=>role==='prefill'?['api','bootstrap','router']:['api']
        const field=(role,name,label,type='text')=>h('label',{key:name},label,h('input',{type,required:true,disabled:busy||Boolean(saved),
          value:site[role][name]??'',...(type==='number'?{min:1024,max:65535,step:1}:{}),
          onChange:e=>{const value=e.target.value;setError('');setSite(prev=>({...prev,[role]:{...prev[role],[name]:value}}))}}))
        async function submit(event){
          event.preventDefault()
          if(submission.current.busy||saved||!validPairWidths(proposal))return
          const nodes=proposal.roles.map(row=>{
            const values=site[row.role],devices=rdma?(values.rdma??'').split(/[,，]/).map(s=>s.trim()).filter(Boolean):[]
            return {...row,address:(values.address??'').trim(),limits,rdma_device:devices.length===1?devices[0]:null,
              rdma_devices:devices.length>1?devices:[],ports:Object.fromEntries(ports(row.role).map(k=>[k,Number(values[k])]))}
          })
          if(title.trim().length<2||!/^[a-zA-Z0-9_.-]{1,80}$/.test(model.trim())||nodes.some(n=>!n.address||
            Object.values(n.ports).some(v=>!Number.isInteger(v)||v<1024||v>65535)||rdma&&!n.rdma_device&&!n.rdma_devices.length)){
            setError(T('请补齐方案名称、服务模型名及两端接口和端口。'));return
          }
          const plan={title:title.trim(),served_model_name:model.trim(),mode:'sglang_pd',nodes,pd_transport:proposal.proposed_transport,
            context_length:proposal.context_length,max_concurrency:proposal.max_concurrency,pd_memory_fraction:proposal.mem_fraction_static,
            duration_seconds:limits.duration_seconds,...(proposal.max_new_tokens!=null?{max_new_tokens:proposal.max_new_tokens}:{})}
          if(tunable&&prefix)plan.pd_decode_radix_cache=true
          if(proposal.pd_aux_protocol)plan.pd_aux_protocol=proposal.pd_aux_protocol
          else if(!rdma&&proposal.tensor_ranks_by_role&&pageSize!==1)plan.pd_page_size=pageSize
          if(tunable&&online)Object.assign(plan,{pd_online_serving:true,max_new_tokens:proposal.max_new_tokens??32})
          if(canCapture&&concurrentEvidence)plan.pd_online_protocol='pd-sse-v3'
          const key=JSON.stringify(plan)
          if(submission.current.key!==key)submission.current={key,id:crypto.randomUUID()}
          plan.request_id=submission.current.id;submission.current.busy=true;setBusy(true);setError('')
          try{
            const task=await rpc('distributed-adopt',{query,expected_digest:proposal.adoption_sha256,plan})
            if(!current.current)return
            if(!jobId(task?.id)||!evidenceSha(task.plan_digest)||task.adoption?.sha256!==proposal.adoption_sha256||!sameFields(query,task.adoption.query)||
              task.plan?.request_id!==plan.request_id||!sameFields(plan,task.plan)||
              task.plan.pd_aux_protocol!==plan.pd_aux_protocol||
              !sameOnlineProtocol(plan,task.plan)||
              (task.plan.pd_page_size??1)!==(plan.pd_page_size??1)||
              ['pd_online_serving','pd_decode_radix_cache'].some(key=>(task.plan[key]===true)!==(plan[key]===true)))
              throw new Error(T('返回的准备状态与当前方案不一致。请重新读取。'))
            setSaved(task);await onSaved(task.id)
          }catch(e){if(current.current)setError(e.message)}
          finally{submission.current.busy=false;if(current.current)setBusy(false)}
        }
        return h('details',null,h('summary',null,T('采纳双机建议')),h('form',{onSubmit:submit},
          h('label',null,T('方案名称'),h('input',{required:true,maxLength:100,value:title,disabled:busy||Boolean(saved),onChange:e=>setTitle(e.target.value)})),
          h('label',null,T('统一服务模型名'),h('input',{required:true,maxLength:80,value:model,disabled:busy||Boolean(saved),onChange:e=>setModel(e.target.value)})),
          proposal.pd_aux_protocol?h('p',null,T('按来源核对两个 Prefill rank 写入同一 Decode rank 的数据')):
            !rdma&&proposal.tensor_ranks_by_role&&kvPageSizeField(pageSize,setPageSize,busy||Boolean(saved)),
          tunable&&h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:prefix,disabled:busy||Boolean(saved),onChange:e=>setPrefix(e.target.checked)}),T('启用 Decode 设备前缀缓存')),
          tunable&&h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:online,disabled:busy||Boolean(saved),onChange:e=>setOnline(e.target.checked)}),T('验收通过后允许在线请求')),
          canCapture&&concurrentCaptureField(concurrentEvidence,setConcurrentEvidence,busy||Boolean(saved)),
          tunable&&online&&onlineRunScope({pd_online_serving:true,max_concurrency:proposal.max_concurrency,max_new_tokens:proposal.max_new_tokens??32,duration_seconds:limits.duration_seconds}),
          ...proposal.roles.map(row=>h('fieldset',{key:row.role},h('legend',null,row.role+' · '+row.server_id),
            field(row.role,'address',T('节点专用 IPv4')),...ports(row.role).map(name=>field(row.role,name,T('端口')+' · '+name,'number')),
            rdma&&field(row.role,'rdma',T('RDMA 设备名')+' ('+T('逗号分隔')+')'))),
          error&&h('p',{role:'alert'},domainDiagnostic(error)),saved?h('p',{role:'status'},T(saved.status==='draft'?'已保存待审阅的双机草稿':'已找到原双机任务'),' · ',saved.id):
            h('button',{type:'submit',disabled:busy,className:'infra-primary'},T('核对资源并保存草稿'))))
      }
      function PDRecommendation({tasks,models,servers=[],openDraft,openProposal,openTask,onAdopted,conversation}){
        const [model,setModel]=useState(''),[transport,setTransport]=useState(''),[result,setResult]=useState(null),[busy,setBusy]=useState(false),[error,setError]=useState('')
        const [contextLength,setContextLength]=useState(''),[concurrency,setConcurrency]=useState(''),[ttftSlo,setTtftSlo]=useState('')
        const [inputTokens,setInputTokens]=useState(''),[outputTokens,setOutputTokens]=useState('')
        const [objective,setObjective]=useState('resource_efficiency'),[selected,setSelected]=useState([])
        const [comparisonEngine,setComparisonEngine]=useState('')
        const [gpuCount,setGpuCount]=useState('')
        const [hostLimits,setHostLimits]=useState(null),[pidLimit,setPidLimit]=useState('')
        const hostFields=[['cpu_cores','CPU 核数',1,256,1],['memory_gib','内存 GiB',0.5,4096,'any'],
          ['disk_gib','工作区磁盘 GiB',0.1,100000,'any'],['duration_seconds','授权时限 秒',120,14400,1]]
        const ticket=useRef(0),pending=useRef(false),requests=useRef(new Map()),currentServers=useRef(servers)
        currentServers.current=servers
        const [,refreshRequests]=useState(0)
        const [savedDecision,setSavedDecision]=useState(''),[saving,setSaving]=useState(false),savingRef=useRef(false)
        useEffect(()=>()=>{ticket.current++;requests.current.clear()},[])
        const validLimit=(value,min,max)=>value===''||(/^\d+$/.test(value)&&Number(value)>=min&&Number(value)<=max)
        const registered=new Set(servers.map(n=>n.id))
        const validModel=/^[a-zA-Z0-9_-]{1,80}$/.test(model),validContext=validLimit(contextLength,512,262144),validConcurrency=validLimit(concurrency,1,8)
        const validInput=validLimit(inputTokens,16,16384),validOutput=validLimit(outputTokens,8,512)
        const validCount=validLimit(gpuCount,1,8)
        const selectedPid=gpuCount&&pidLimit?Number(pidLimit):null
        const selectedHost=gpuCount&&hostLimits?Object.fromEntries(hostFields.map(([key])=>[key,Number(hostLimits[key])])):null
        const validHost=!selectedHost||hostFields.every(([key,,min,max,step])=>hostLimits[key]!==''&&
          Number.isFinite(selectedHost[key])&&selectedHost[key]>=min&&selectedHost[key]<=max&&(step!==1||Number.isInteger(selectedHost[key])))
        const minimumTokens=Number(inputTokens||16)+Number(outputTokens||48)
        const fitsContext=!contextLength||minimumTokens<=Number(contextLength)
        const fitsEngine=!contextLength||comparisonEngine!=='sglang'||minimumTokens+2<=Number(contextLength)
        const effectiveContext=contextLength?Number(contextLength):Math.max(1024,minimumTokens+2)
        const validTtft=ttftSlo===''||(Number.isFinite(Number(ttftSlo))&&Number(ttftSlo)>0&&Number(ttftSlo)<=600000)
        const issue=model&&!validModel?T('模型资产 ID 仅支持 1–80 个字母、数字、下划线或连字符。'):
          !validContext?T('上下文须为 512 到 262144 之间的整数。'):!validConcurrency?T('并发须为 1 到 8 之间的整数。'):
          !validCount?T('单机 GPU 数须为 1 到 8 之间的整数。'):
          !validHost?T('请核对单机主机配额的数值和单位。'):
          gpuCount&&!validLimit(pidLimit,64,1024)?T('PID 配额须为 64 到 1024 之间的整数。'):
          !validInput?T('每请求输入须为 16 到 16384 个 token。'):!validOutput?T('每请求输出上限须为 8 到 512 个 token。'):
          !fitsContext?T('输入与输出之和超过目标上下文，请调整负载或上下文。'):
          !fitsEngine?T('SGLang 还需要预留 2 个上下文 token。'):
          !validTtft?T('首 token 延迟目标须大于 0 且不超过 600000 毫秒。'):
          selected.length>50||selected.some(id=>!registered.has(id))?T('请重新选择已登记的候选节点。'):''
        const valid=validModel&&!issue
        const scope=selected.length?new Set(selected):registered
        const filters=[selected.length>0&&T('候选节点')+' '+selected.length,contextLength&&contextLength+' tokens',
          gpuCount&&T('单机 GPU 数')+' '+gpuCount,
          inputTokens&&T('每请求输入 token')+' '+inputTokens,outputTokens&&T('每请求输出上限')+' '+outputTokens,
          concurrency&&T('目标并发')+' '+concurrency,ttftSlo&&'TTFT ≤ '+ttftSlo+' ms',transport&&({rdma:'RDMA',ssh_tcp:'SSH/TCP'})[transport]].filter(Boolean)
        const registeredModels=servers.flatMap(n=>n.node_readiness?.registered_model_ids??[])
        const ids=[...new Set(servers.some(n=>Array.isArray(n.node_readiness?.registered_model_ids))?registeredModels:
          [...models.map(m=>m.id),...tasks.filter(t=>['sglang_pd','vllm_ray'].includes(t.plan?.mode)).flatMap(t=>t.plan.nodes.map(n=>n.model_asset))])].sort()
        function change(set,value){ticket.current++;set(value);setResult(null);setError('')}
        async function recommend(pidTarget){
          if(!valid||pending.current)return
          const current=++ticket.current
          pending.current=true;setBusy(true);setError('');setResult(null)
          try{
            const query={model_asset:model,server_ids:selected,objective,...(transport?{pd_transport:transport}:{}),
              ...(gpuCount?{single_node_gpu_count:Number(gpuCount)}:{}),
              ...(selectedHost?{single_node_host_limits:selectedHost}:{}),...(selectedPid?{single_node_pid_limit:selectedPid}:{}),
              ...(comparisonEngine?{comparison_engine:comparisonEngine}:{}),
              ...(contextLength?{context_length:Number(contextLength)}:{}),...(concurrency?{concurrency:Number(concurrency)}:{}),
              ...(inputTokens?{input_tokens:Number(inputTokens)}:{}),...(outputTokens?{output_tokens:Number(outputTokens)}:{}),
              ...(ttftSlo?{ttft_slo_ms:Number(ttftSlo)}:{})}
            if(pidTarget){
              const checked=await rpc('resource-observe',{server_id:pidTarget.server_id,pid_limit_failure_task_id:pidTarget.pid_limit_failure.task_id})
              if(current!==ticket.current)return
              if(checked?.ready!==true)throw new Error(T('核验宿主机和原容器各父级的 PID 余量'))
              if(selectedPid)throw new Error(T('部署建议与本次筛选条件不一致，请重新比较。'))
              query.calibration_pid_limit=640
            }
            let value=await rpc('distributed-readiness',query)
            if(current!==ticket.current)return
            if(selectedPid&&selected.length===1&&value?.deployment_advice?.blocking_checks?.includes('observe_deployment_pid_parent')){
              const observed=await rpc('resource-observe',{server_id:selected[0],deployment_pid_headroom:true})
              if(current!==ticket.current)return
              if(observed?.ready!==true)throw new Error(T('刷新宿主机与 Docker 父级的 PID 余量'))
              value=await rpc('distributed-readiness',query)
              if(current!==ticket.current)return
            }
            const advice=value?.deployment_advice
            const count=query.single_node_gpu_count,report=advice?.layout_comparison
            const matchesHost=value=>sameFields(selectedHost,value??null)&&sameFields(value??null,selectedHost)
            const matchesHostTemplate=template=>!template||matchesHost(template.recommendation_evidence?.single_node_host_limits)&&
              (!selectedHost||sameFields(selectedHost,template.limits))&&
              (template.recommendation_evidence?.single_node_pid_limit??null)===selectedPid&&
              (selectedPid===null?!template.recommendation_evidence?.pid_parent_sha256:
                template.limits?.pid_limit===selectedPid&&/^[a-f0-9]{64}$/.test(template.recommendation_evidence?.pid_parent_sha256))
            const sameCount=rows=>rows==null||Array.isArray(rows)&&rows.every(row=>Array.isArray(row?.gpu_ids)&&row.gpu_ids.length===count)
            const acceptable=row=>row&&Object.hasOwn(deploymentTopologies,row.topology)&&['reviewed_draft','capacity_estimate','calibrated_trial'].includes(row.basis)&&typeof row.engine==='string'&&
              Number.isInteger(row.total_gpus)&&row.total_gpus>0&&Array.isArray(row.nodes)&&row.nodes.length>0&&
              (count==null||row.nodes.length===1&&row.total_gpus===count&&!['prefill_decode','vllm_ray'].includes(row.topology))&&
              row.nodes.every(n=>n&&scope.has(n.server_id)&&
                typeof n.model_asset==='string'&&typeof n.image_asset==='string'&&Array.isArray(n.gpu_ids)&&n.gpu_ids.length>0&&
                n.gpu_ids.every(gpu=>Number.isInteger(gpu)&&gpu>=0)&&new Set(n.gpu_ids).size===n.gpu_ids.length)&&
              row.nodes.reduce((sum,n)=>sum+n.gpu_ids.length,0)===row.total_gpus&&
              (row.topology!=='vllm_ray'||row.engine==='vllm'&&row.basis==='reviewed_draft'&&row.static_review_passed===true&&
                row.ready_for_execution===false&&row.tensor_parallel_size===2&&row.nodes.length===2&&
                new Set(row.nodes.map(n=>n.server_id)).size===2&&['head','worker'].every(role=>row.nodes.some(n=>n.role===role&&n.gpu_ids.length===1))&&
                typeof row.source_task_id==='string'&&/^[0-9a-f]{32}$/.test(row.source_task_id)&&Number.isInteger(row.context_length)&&row.context_length>=advice.context_length&&
                Number.isInteger(row.max_concurrency)&&row.max_concurrency>=advice.concurrency&&Number.isFinite(row.mem_fraction_static)&&row.mem_fraction_static>0&&row.mem_fraction_static<1&&
                Array.isArray(row.required_checks)&&row.required_checks.every(v=>typeof v==='string')&&row.required_checks.includes('review_ray_site'))&&
              (row.basis!=='calibrated_trial'||calibratedTrial(row,advice,value.model_manifest_digest))&&
              (row.proposal_template==null||row.nodes.length===1&&row.topology!=='prefill_decode'&&matchesProposal(row.proposal_template,row.nodes[0],'deploy_verify',value.model_manifest_digest)&&
                (!(inputTokens||outputTokens)||row.proposal_template.plan.workload?.input_lengths?.length===1&&matchesWorkload(advice,row.engine,
                  row.proposal_template.plan.workload.input_lengths[0],row.proposal_template.plan.workload.max_new_tokens,row.proposal_template.recommendation_evidence)))
            const pair=value?.asset_proposal
            if(pair&&(pair.tensor_ranks_by_role!==undefined||pair.adoption_sha256!==undefined)&&!validPairWidths(pair))
              throw new Error(T('部署建议与本次筛选条件不一致，请重新比较。'))
            if(!matchesHost(advice?.single_node_host_limits)||(advice?.single_node_pid_limit??null)!==selectedPid||
              report&&(!matchesHost(report.single_node_host_limits)||(report.single_node_pid_limit??null)!==selectedPid)||
              [advice?.preferred,...(advice?.alternatives??[]),...(advice?.calibration?.targets??[])].some(row=>!matchesHostTemplate(row?.proposal_template))||
              (advice?.single_node_gpu_count??null)!==(count??null)||
              report&&((report.single_node_gpu_count??null)!==(count??null)||count!=null&&(!sameCount(report.results)||report.winner&&!sameCount([report.winner])))||
              count!=null&&(pair||value?.candidates?.length||!sameCount(advice?.calibration?.targets)||!sameCount(value?.prior_single_node_baselines)))
              throw new Error(T('部署建议与本次筛选条件不一致，请重新比较。'))
            if(pair?.adoption_sha256&&(!evidenceSha(pair.adoption_sha256)||!['ssh_tcp','rdma'].includes(pair.proposed_transport)||
              transport&&pair.proposed_transport!==transport||pair.context_length!==effectiveContext||pair.max_concurrency!==(query.concurrency??1)||
              (pair.input_tokens??null)!==(query.input_tokens??null)||(pair.output_tokens??null)!==(query.output_tokens??null)||
              ((inputTokens||outputTokens)?(pair.max_new_tokens!==(query.output_tokens??48)||pair.max_new_tokens>256):pair.max_new_tokens!=null&&pair.max_new_tokens!==32)||
              !Number.isFinite(pair.mem_fraction_static)||pair.mem_fraction_static<=0||pair.mem_fraction_static>=1||
              !['cpu_cores','memory_gib','disk_gib','duration_seconds'].every(k=>Number.isFinite(pair.limits_per_node?.[k])&&pair.limits_per_node[k]>0)||
              new Set(pair.roles.map(n=>n.server_id)).size!==2||
              !pair.roles.every(n=>scope.has(n.server_id)&&typeof n.model_asset==='string'&&typeof n.image_asset==='string')))
              throw new Error(T('部署建议与本次筛选条件不一致，请重新比较。'))
            if(!value||(value.model_asset!==undefined&&value.model_asset!==model)||((inputTokens||outputTokens)&&!advice)||(advice!==undefined&&
              (!advice||advice.objective!==objective||!Number.isInteger(advice.context_length)||!Number.isInteger(advice.concurrency)||
               ((contextLength||inputTokens||outputTokens)&&advice.context_length!==effectiveContext)||(concurrency&&advice.concurrency!==Number(concurrency))||
               (advice.input_tokens??null)!==(query.input_tokens??null)||(advice.output_tokens??null)!==(query.output_tokens??null)||
               (advice.experiment_protocol?.ttft_slo_ms??null)!==(ttftSlo?Number(ttftSlo):null)||(advice.comparison_engine??'')!==comparisonEngine||
               !['baseline_available','needs_evidence'].includes(advice.status)||!Object.hasOwn(deploymentExperiments,advice.next_experiment)||
               (advice.preferred!==null&&!acceptable(advice.preferred))||!Array.isArray(advice.alternatives)||!advice.alternatives.every(acceptable)||
               !Array.isArray(advice.blocking_checks)||!advice.blocking_checks.every(k=>typeof k==='string')||
               (advice.ray_preparation!==undefined&&(!Array.isArray(advice.ray_preparation)||!advice.ray_preparation.every(k=>typeof k==='string'))))))
              throw new Error(T('部署建议与本次筛选条件不一致，请重新比较。'))
            setResult({...value,query,pidTarget})
          }catch(e){if(current===ticket.current)setError(e.message)}finally{pending.current=false;setBusy(false)}
        }
        function requestControl(target,proposal,verifyFrozen){
          if(!replayScopeMatches(proposal)||verifyFrozen&&(!openProposal||result?.model_asset!==model))return null
          const pid=proposal.recommendation_evidence?.pid_limit_failure
          if(pid&&(result?.query?.calibration_pid_limit!==640||result.pidTarget?.server_id!==target.server_id||
            !sameFields(result.pidTarget.gpu_ids,target.gpu_ids)||result.pidTarget.image_asset!==target.image_asset||
            !sameFields(result.pidTarget.pid_limit_failure,pid)))return null
          const key=JSON.stringify(proposal),version=ticket.current,previous=requests.current.get(key)
          const calibration=proposal.plan.kind==='capacity_calibration'
          const memoryIssue=()=>memoryFractionIssue(proposal.plan.serving?.mem_fraction_static??.18,
            currentServers.current.find(server=>server.id===target.server_id),true)
          if(!previous?.saved&&memoryIssue())return h('p',{role:'alert'},memoryIssue())
          const mismatch=T(calibration?'请重新核对校准申请的会话与回执。':'请重新核对部署试跑申请的会话与回执。')
          async function submit(){
            if(version!==ticket.current||memoryIssue())return
            const request=requests.current.get(key)??{id:crypto.randomUUID()}
            if(request.busy||request.saved)return
            requests.current.set(key,request)
            request.busy=true;request.error='';refreshRequests(n=>n+1)
            try{
              if(!request.root)request.root=(await rpc('new-session',{}))?.sessionId
              if(version!==ticket.current||memoryIssue())return
              if(typeof request.root!=='string'||!/^[a-zA-Z0-9_-]{1,120}$/.test(request.root))throw new Error(mismatch)
              const saved=await rpc('resource-propose',{...proposal,session_id:request.root,request_id:request.id})
              if(saved?.root_session!==request.root||!/^[a-f0-9]{32}$/.test(saved.id)||!/^[a-f0-9]{64}$/.test(saved.digest)||
                saved.server_id!==target.server_id||!matchesProposal({...proposal,plan:saved.plan},target,proposal.plan.kind,target.model_manifest_sha256)||
                !sameFields(proposal.plan,saved.plan)||
                !sameFields(proposal.limits,saved.limits)||!sameFields(proposal.recommendation_evidence,saved.recommendation_evidence)||
                !replayScopeMatches(saved)||!sameReplayScope(saved.recommendation_evidence,proposal.recommendation_evidence)||
                (verifyFrozen&&(saved.reason!==proposal.reason||!verifyFrozen(saved)||!sameFields(saved.limits,proposal.limits)||!sameFields(saved.recommendation_evidence,proposal.recommendation_evidence))))
                throw new Error(mismatch)
              request.saved={id:saved.id,root_session:request.root}
            }catch(e){request.error=e.message}finally{request.busy=false;if(requests.current.get(key)===request)refreshRequests(n=>n+1)}
          }
          return h('div',null,proposalScope(proposal.plan,proposal.limits,true,proposal.recommendation_evidence),
            previous?.saved?btn(T(calibration?'查看这份校准申请':'查看这份部署试跑申请'),()=>{if(version===ticket.current)openProposal(previous.saved)},false):
              btn(T(calibration?'提交校准申请':'提交部署试跑申请'),submit,Boolean(previous?.busy)),
            previous?.error&&h('p',{role:'alert'},domainDiagnostic(previous.error)))
        }
        function saveControl(report){
          const version=ticket.current
          async function save(){
            if(savingRef.current||version!==ticket.current)return
            savingRef.current=true;setSaving(true);setError('')
            try{
              const item=await rpc('layout-decision-save',{query:result.query,expected_sha256:report.evidence_sha256})
              if(item?.id!==report.evidence_sha256||item.source_status!=='verified'||(item.report?.single_node_gpu_count??null)!==(report.single_node_gpu_count??null)||
                !sameFields(report,item.report))throw new Error(T('未能核对已保存的比较结论。'))
              if(version===ticket.current)setSavedDecision(item.id)
            }catch(e){if(version===ticket.current)setError(e.message)}finally{savingRef.current=false;setSaving(false)}
          }
          return savedDecision===report.evidence_sha256?h('p',{role:'status'},T('比较结论已保存。')):btn(T('保存比较结论'),save,saving)
        }
        const seedSteps=localizedMap({static_budget_below_weights:'当前静态比例与标称显存对应的预算低于权重参考值',review_peer_network:'核验两端通道、端口和传输隔离',review_runtime_limits:'核验引擎配额并发起静态预检',verify_matching_images:'核验两端镜像内容一致',verify_rank_capacity:'核对所选 TP 组的显存与模型容量'})
        const label=key=>key==='select_aligned_kv_shards'?T('该 TP 组合需要跨 rank 拆头，原版 Mooncake 切片覆盖了错误的头范围。请改选分片边界可对齐的宽度。'):key==='verify_unequal_tp_transfer'?T('非等宽 TP 需要站点逐请求核验各层 KV 头的发送 rank、接收内容与 Decode 提交。'):key==='shared_aux_slot_without_sender'?shardIssues.shared_aux_slot_without_sender:
          pdPlanningSteps[key]??seedSteps[key]??capacityChecks[key]??prepActions[key]??additionalDeploymentChecks[key]??calibrationBlockers[key]??key
        const hasPDChecks=result&&!gpuCount&&(result.nodes?.length>0||result.candidates?.length>0||result.asset_proposal||
          result.prior_pd_transfers?.length>0||result.prior_transport_benchmarks?.length>0||result.prior_native_failures?.length>0||
          (!result.deployment_advice&&result.next_checks?.length>0))
        return h('details',null,h('summary',null,T('按模型与资源比较部署方案')),
          h('div',{className:'infra-form-grid'},
            h('label',null,T('已登记模型资产 ID'),h('input',{value:model,list:'infra-pd-model-assets','aria-invalid':Boolean(model&&!validModel),onChange:e=>change(setModel,e.target.value)})),
            h('label',null,T('部署目标'),h('select',{'aria-label':T('部署目标'),value:objective,onChange:e=>change(setObjective,e.target.value)},
              ...Object.keys(deploymentObjectives).map(key=>h('option',{key,value:key},deploymentObjectives[key]))))),
          h('datalist',{id:'infra-pd-model-assets'},...ids.map(id=>h('option',{key:id,value:id}))),
          h('details',{'aria-label':T('节点、负载与传输')},h('summary',null,T('节点、负载与传输'),filters.length>0&&h('span',{className:'infra-meta'},' · '+filters.join(' · '))),
            servers.length>0&&h('fieldset',null,h('legend',null,T('候选节点')),h('p',{className:'infra-meta'},
              T(selected.length?'仅比较勾选的节点':'当前比较全部已登记节点')),
              ...servers.map(n=>h('label',{key:n.id,className:'infra-check'},h('input',{type:'checkbox',value:n.id,
                checked:selected.includes(n.id),disabled:!selected.includes(n.id)&&selected.length>=50,
                onChange:e=>change(setSelected,e.target.checked?[...selected,n.id]:selected.filter(id=>id!==n.id))}),n.label||n.id))),
            selected.length>0&&btn(T('比较全部节点'),()=>change(setSelected,[]),false),
            h('div',{className:'infra-form-grid'},
              h('label',null,T('目标上下文（可选）'),h('input',{type:'number',min:512,max:262144,step:1,placeholder:'512–262144',value:contextLength,
                'aria-invalid':!validContext,onChange:e=>change(setContextLength,e.target.value)})),
              h('label',null,T('目标并发（可选）'),h('input',{type:'number',min:1,max:8,step:1,placeholder:'1–8',value:concurrency,
                'aria-invalid':!validConcurrency,onChange:e=>change(setConcurrency,e.target.value)})),
              h('label',null,T('单机 GPU 数（可选）'),h('input',{type:'number',min:1,max:8,step:1,value:gpuCount,
                'aria-label':T('单机 GPU 数（可选）'),'aria-invalid':!validCount,onChange:e=>{change(setGpuCount,e.target.value);if(e.target.value)setTransport('');else{setHostLimits(null);setPidLimit('')}}})),
              gpuCount&&validCount&&h('label',null,T('本次单机 PID 配额（可选）'),h('input',{type:'number',min:64,max:1024,step:1,
                value:pidLimit,'aria-label':T('本次单机 PID 配额（可选）'),'aria-invalid':!validLimit(pidLimit,64,1024),onChange:e=>change(setPidLimit,e.target.value)})),
              gpuCount&&validCount&&h('fieldset',null,h('label',null,h('input',{type:'checkbox',checked:!!hostLimits,'aria-label':T('指定本次单机主机配额'),
                onChange:e=>change(setHostLimits,e.target.checked?{cpu_cores:'4',memory_gib:'16',disk_gib:'5',duration_seconds:'2400'}:null)}),T('指定本次单机主机配额')),
                hostLimits&&hostFields.map(([key,label,min,max,step])=>h('label',{key},T(label),h('input',{type:'number',min,max,step,
                  'aria-label':T(label),value:hostLimits[key],onChange:e=>change(setHostLimits,{...hostLimits,[key]:e.target.value})})))),
              h('label',null,T('每请求输入 token（可选）'),h('input',{type:'number',min:16,max:16384,step:1,value:inputTokens,
                'aria-invalid':!validInput||!fitsContext||!fitsEngine,onChange:e=>change(setInputTokens,e.target.value)})),
              h('label',null,T('每请求输出上限（可选）'),h('input',{type:'number',min:8,max:512,step:1,value:outputTokens,
                'aria-invalid':!validOutput||!fitsContext||!fitsEngine,onChange:e=>change(setOutputTokens,e.target.value)})),
              h('label',null,T('首 token 延迟目标（毫秒，可选）'),h('input',{type:'number',min:0,max:600000,step:'any',value:ttftSlo,
                'aria-invalid':!validTtft,onChange:e=>change(setTtftSlo,e.target.value)})),
              h('label',null,T('实测比较使用的引擎'),h('select',{'aria-label':T('实测比较使用的引擎'),value:comparisonEngine,onChange:e=>change(setComparisonEngine,e.target.value)},
                h('option',{value:''},T('全部引擎')),h('option',{value:'sglang'},'SGLang'),h('option',{value:'vllm'},'vLLM'))),
              h('label',null,T('PD 传输方式'),h('select',{'aria-label':T('PD 传输方式'),value:transport,onChange:e=>{change(setTransport,e.target.value);if(e.target.value){setGpuCount('');setHostLimits(null);setPidLimit('')}}},h('option',{value:''},T('全部传输方式')),h('option',{value:'rdma'},'RDMA'),h('option',{value:'ssh_tcp'},'SSH/TCP'))))),
          issue&&h('p',{role:'alert'},issue),
          btn(T('比较当前条件'),()=>recommend(),busy||!valid,true,{'aria-busy':busy}),error&&h('p',{role:'alert'},domainDiagnostic(error)),
          result&&h('div',null,
            result.deployment_advice&&deploymentAdviceView(result.deployment_advice,label,openDraft,scope,result.model_manifest_digest,requestControl,openTask,saveControl,recommend),
            ...(result.prior_single_node_baselines??[]).map(item=>singleBaselineCard(item,openDraft,Boolean(gpuCount))),
            hasPDChecks&&h('details',null,h('summary',null,T('双机 PD 的准备条件与历史记录')),
            result.scan_truncated&&h('p',{className:'infra-meta'},T('已比较最近的匹配草稿。可限定传输方式缩小范围。')),
            ...(result.prior_transport_benchmarks??[]).map(item=>transportBenchmark(item,openDraft)),
            ...(result.prior_pd_transfers??[]).map(item=>h('details',{key:'transfer-'+item.run_id},
              h('summary',null,T('相同节点、模型和基础镜像的双机请求记录')+' · '+item.pd_transport+' · HTTP '+item.http_status),
              historicalLoad(item),
              item.observed_transfer_settings&&h('dl',{className:'infra-readiness'},...Object.entries(item.observed_transfer_settings).map(([key,value])=>
                h('div',{key},h('dt',null,key),h('dd',null,h('code',null,String(value)))))),
              trialDetails(item,item.source_task_id,item.peer_path),peerCounters(item.peer_path),btn(T('查看方案准备状态'),()=>openDraft(item.source_task_id),false))),
            ...(result.prior_native_failures??[]).map(item=>h('section',{key:item.run_id},h('strong',null,T('相同模型的双机试跑故障')),
              historicalLoad(item),h('p',null,nativeStages[item.stage]??item.stage,' · ',item.pd_transport,' · ',item.run_id),nativeFailureDetails(item.native_failure),
              ...item.next_checks.map(key=>h('p',{key},nativeChecks[key]??key)),btn(T('查看方案准备状态'),()=>openDraft(item.source_task_id),false))),
            ...(result.candidates??[]).map(candidate=>h('div',{key:candidate.source_task_id},h('strong',null,candidate.title),
              h('p',null,T(candidate.static_review_passed?'静态条件已满足':'静态条件待处理')+' · '+candidate.pd_transport),
              candidate.backend_check&&h('p',null,label(candidate.backend_check)),
              shardDetails(candidate.kv_shard_layout),
              draftTransportAdvice(candidate.transport_advice,openDraft),
              ...candidate.roles.map(n=>h('p',{key:n.role},n.role+' · '+n.server_id+' · GPU '+n.gpu_ids.join(', '),
                Number.isFinite(n.draft_mem_fraction_static)&&' · '+T(n.fraction_source==='static_recipe_default'?'草稿默认静态显存比例':'草稿登记的静态显存比例')+' '+n.draft_mem_fraction_static,
                n.next_checks?.length?' · '+n.next_checks.map(label).join(' / '):'')),
              candidate.last_frozen_memory_fractions&&h('p',null,T('此试跑冻结的显存比例')+' · Prefill '+candidate.last_frozen_memory_fractions.prefill+' · Decode '+candidate.last_frozen_memory_fractions.decode+' · '+candidate.last_frozen_memory_fractions.run_id),
              btn(T('查看方案准备状态'),()=>openDraft(candidate.source_task_id),false))),
            (!(result.candidates??[]).length||result.asset_proposal===null)&&h('p',null,(result.next_checks??[]).map(label).join(' / ')),
            result.asset_proposal&&h('div',null,h('strong',null,T('双机资源组合建议')),
              h('p',null,(result.asset_proposal.tensor_ranks_by_role?'Prefill TP'+result.asset_proposal.tensor_ranks_by_role.prefill+' → Decode TP'+result.asset_proposal.tensor_ranks_by_role.decode:
                'TP '+result.asset_proposal.tensor_ranks_per_node)+' · '+result.asset_proposal.context_length+' tokens'),
              h('p',null,T('建议的静态显存比例')+' '+result.asset_proposal.mem_fraction_static+
                ((result.asset_proposal.proposed_transport??result.asset_proposal.requested_transport)?' · '+(result.asset_proposal.proposed_transport??result.asset_proposal.requested_transport):'')),
              result.asset_proposal.limits_per_node&&h('p',null,T('每个节点的拟用配额')+' · '+result.asset_proposal.limits_per_node.cpu_cores+' CPU · '+
                result.asset_proposal.limits_per_node.memory_gib+' GiB RAM · '+result.asset_proposal.limits_per_node.disk_gib+' GiB disk · '+result.asset_proposal.limits_per_node.duration_seconds+' s'),
              ...result.asset_proposal.roles.map(n=>h('p',{key:n.role},n.role+' · '+n.server_id+' · GPU '+n.gpu_ids.join(', ')+' · '+n.model_asset+' · '+n.image_asset)),
              h('p',null,result.asset_proposal.next_checks.map(label).join(' / ')),
              onAdopted&&result.asset_proposal.adoption_sha256&&h(PairDraftAdoption,{key:result.asset_proposal.adoption_sha256,
                query:result.query,proposal:result.asset_proposal,onSaved:onAdopted})),
            ...(result.nodes??[]).map(n=>h('p',{key:n.server_id,className:'infra-meta'},n.server_id+' · '+(n.model_assets??[]).map(a=>a.id).join(', ')+(n.next_checks?.length?' · '+n.next_checks.map(label).join(' / '):''))))),
          h(SavedLayoutDecisions,{openTask,updated:savedDecision,conversation}))
      }
      const siteReviewStates=localizedMap({verified:'已确认',unconfirmed:'未确认',unchecked:'尚未检查'})
      function crossDPDetails(review) {
        if(!review)return null
        return h('details',{className:'infra-evidence'},
          h('summary',null,T('跨 DP 请求取证')+' · '+T('DP 数量')+' '+review.dp_size),
          h('p',null,T(review.runtime_configured?'已填写运行配方':'待补齐运行配方')),
          h('p',null,T(review.builtin_site_scope)),
          review.pd_dp_protocol&&h('p',null,h('code',null,review.pd_dp_protocol),' · ',
            T('源码与启动配方摘要'),' ',h('code',null,review.material_sha256)),
          h('p',null,T(review.required_source_evidence)),
          review.required_relay_evidence&&h('p',null,T(review.required_relay_evidence)),
          ...review.roles.map(row=>h('section',{key:row.role},
            h('h4',null,(row.role==='prefill'?'Prefill':'Decode')+' · '+row.server_id),
            h('p',null,T('草稿所选 GPU')+' · '+row.configured_gpu_ids.join(', ')),
            row.reviewed_groups?h('p',null,T('已核验的设备分组')+' · '+row.reviewed_groups.map(group=>
              'DP '+group.attention_dp_rank+' → GPU '+group.gpu_ids.join(', ')).join(' / ')):
              h('p',null,T('待核验该角色的设备分组清单')),
            h('p',null,T('该角色待核对的请求证据')),
            h('ul',null,...row.required_request_evidence.map(item=>h('li',{key:item},T(item)))))))
      }
      function validSiteRows(rows,nodes) {
        return Array.isArray(rows)&&rows.length===2&&Array.isArray(nodes)&&nodes.length===2&&
          ['prefill','decode'].every(role=>{
            const row=rows.find(item=>item?.role===role),node=nodes.find(item=>item?.role===role)
            return row&&node&&row.server_id===node.server_id&&Object.hasOwn(siteReviewStates,row.inventory)&&
              Object.hasOwn(siteReviewStates,row.admission)&&(row.issue===undefined||typeof row.issue==='string')
          })&&(rows.every(row=>row.inventory==='verified')||rows.every(row=>row.admission==='unchecked'))
      }
      function checkedSiteRows(value,draft) {
        const rows=value.preflight?.site_checks
        if(rows===undefined)return null
        if(draft.plan?.mode!=='sglang_pd'||!sameFields(draft.plan,value.task.plan)||!validSiteRows(rows,draft.plan.nodes)||
          value.preflight.ready_for_execution===true&&rows.some(row=>row.admission!=='verified'))
          throw new Error(T('返回的准备状态与当前方案不一致。请重新读取。'))
        return rows
      }
      function siteReviewDetails(rows,checkedAt) {
        if(!rows)return null
        const checks=h('dl',{className:'infra-readiness'},...rows.map(row=>h('div',{key:row.role},
            h('dt',null,(row.role==='prefill'?'Prefill':'Decode')+' · '+row.server_id),
            h('dd',null,T('独立观察清单')+' · '+siteReviewStates[row.inventory]),
            h('dd',null,T('控制端准入')+' · '+siteReviewStates[row.admission]),
            row.issue&&h('dd',null,T(row.issue)))))
        if(checkedAt!==undefined)return h('details',null,h('summary',null,T('上次双机站点审阅'),' · ',acceptanceTime(checkedAt)),checks)
        return h('section',{className:'infra-evidence'},h('h4',null,T('双机站点审阅')),checks)
      }
      function reviewSiteEnrollment(value) {
        const enrollment=value.site_enrollment
        if(enrollment===undefined)return null
        const {task,preflight}=value
        const invalid=()=>new Error(T('返回的节点登记配方与本次草稿不一致。请重新审阅。'))
        const qualification=enrollment?.purpose==='rdma_runtime_qualification'
        const modelDeployment=enrollment?.purpose==='rdma_model_deployment'
        const gateway=enrollment?.purpose==='attention_dp_gateway_enrollment'
        if(!enrollment||enrollment.purpose!==undefined&&!qualification&&!modelDeployment&&!gateway||
          (qualification||modelDeployment)&&(task.plan?.pd_transport!=='rdma'||enrollment.requires_site_approval!==true||enrollment.model_launch_authorized!==false)||
          gateway&&(task.plan?.pd_dp_protocol!=='attention_dp2_gateway_v1'||enrollment.requires_site_approval!==true||enrollment.model_launch_authorized!==false)||
          (gateway||qualification)&&enrollment.unconfirmed_server_id!==undefined||task.status!=='draft'||task.review!=null||value.review_digest!==null||
          preflight?.ready_for_review!==true||preflight.ready_for_execution!==false||
          typeof enrollment.review_digest!=='string'||!/^[0-9a-f]{64}$/.test(enrollment.review_digest)||
          typeof task.plan_digest!=='string'||!/^[0-9a-f]{64}$/.test(task.plan_digest)||
          !Array.isArray(enrollment.nodes)||enrollment.nodes.length!==2||!Array.isArray(task.plan?.nodes)||task.plan.nodes.length!==2||
          !qualification&&!gateway&&!task.plan.nodes.some(node=>node.server_id===enrollment.unconfirmed_server_id))throw invalid()
        for(const role of ['prefill','decode']){
          const node=task.plan.nodes.find(node=>node.role===role),profile=enrollment.nodes.find(row=>row?.role===role)
          if(!node||!profile||profile.purpose!==enrollment.purpose||profile.schema!==1||profile.task_id!==task.id||profile.server_id!==node.server_id||
            profile.review_digest!==enrollment.review_digest||profile.plan_digest!==task.plan_digest||
            JSON.stringify(profile.plan)!==JSON.stringify(task.plan)||JSON.stringify(profile.recipe?.node)!==JSON.stringify(node)||
            typeof profile.model_path!=='string'||profile.recipe.model_path!==profile.model_path||
            !Array.isArray(profile.recipe.material?.commands?.[role]))throw invalid()
          if(profile.recipe.pd_aux_protocol!==task.plan.pd_aux_protocol||profile.recipe.pd_dp_protocol!==task.plan.pd_dp_protocol)throw invalid()
          if(gateway&&(profile.requires_site_approval!==true||profile.model_launch_authorized!==false||!evidenceSha(profile.dp_material_sha256)||
            profile.dp_material_sha256!==value.preflight.cross_dp_review?.material_sha256||profile.recipe.dp_gateway_profile_sha256!==undefined))throw invalid()
          if(task.plan.pd_aux_protocol!==undefined){
            const sources=profile.recipe.head_slice_sources
            if(task.plan.pd_aux_protocol!=='source_rank_v1'||!sources||Object.keys(sources).length!==3||
              !Object.values(sources).every(evidenceSha))throw invalid()
          }
          if(modelDeployment){
            const model=profile.rdma_model,recipe=profile.recipe.rdma_model
            const fieldCount=role==='decode'&&evidenceSha(model?.decode_source_sha256)?4:3
            if(!model||!recipe||Object.keys(model).length!==fieldCount||Object.keys(recipe).length!==fieldCount||!sameFields(model,recipe)||
              !evidenceSha(model.holder_profile_sha256)||!evidenceSha(model.native_elf_sha256)||typeof model.sglang_package!=='string'||
              !/^\/(?:[A-Za-z0-9_+.\-]+\/)+sglang$/.test(model.sglang_package)||model.sglang_package.split('/').some(part=>part==='.'||part==='..'))throw invalid()
          }
        }
        return enrollment
      }
      const transferReasons=localizedMap({
        attention_dp_collector_pending:'等待跨 DP 双组逐请求采集器核验',
        attention_dp_gateway_unconfirmed:'两端已核对所选组、KV 内容和 Decode 提交，仍缺本次请求的网关连接证明。',
        observation_missing:'缺少本次请求的站点观察',capture_window_mismatch:'请求与站点记录的并发采集窗口不符',
        rdma_request_evidence_missing:'缺少此请求在两端的 RDMA 传输证据',
        rdma_sender_unconfirmed:'发送端的原生写入及完成事件尚未核实',rdma_sender_mismatch:'原生发送字节与本次 KV 或状态不一致',
        rdma_target_mismatch:'RDMA 实际写入范围与 Decode 注册的 KV 目标不符',
        rdma_sender_vf_mismatch:'实际发送队列与登记的 VF 或端口不符',
        rdma_receiver_vf_mismatch:'实际接收队列与登记的 VF 或端口不符',
        rdma_peer_mismatch:'发送和接收队列的对端不符',
        unsupported_layout:'此布局尚无逐 rank 传输核验',
        unequal_head_slices_unconfirmed:'两端已关联同一请求。不等宽 TP 的验收仍待完成。',
        request_mismatch:'两端记录未关联到同一请求',
        rank_mismatch:'收发记录与预期 rank 布局不符',
        destination_mismatch:'发送目标页或状态槽与 Decode 实际分配不符',
        prefix_mismatch:'缓存前缀与本次请求的授权或收发记录不符',
        expected_range_missing:'缺少独立的应传范围清单',
        kv_mismatch:'KV 页与应传范围不符',
        state_mismatch:'模型附加状态与应传范围不符',
        content_mismatch:'KV 与附加状态的联合内容摘要不一致',
        send_incomplete:'未确认全部数据发送完成',
        receive_incomplete:'未确认全部数据写入接收端',
        decode_unconfirmed:'未确认同一请求的 Decode 提交',
        auxiliary_unconfirmed:'未确认辅助缓冲区传输'
      })
      function prefixReceipt(value,enabled){
        const tokens=value?.reused_tokens,pages=value?.reused_pages_per_rank,transferred=value?.transferred_pages_per_rank
        if(enabled!==true)return null
        if(value?.status!=='verified'||!Number.isSafeInteger(tokens)||tokens<0||!Number.isSafeInteger(pages)||pages<0||
          (tokens===0)!==(pages===0)||pages>0&&tokens%pages!==0||!Array.isArray(transferred)||
          !transferred.length||transferred.length!==value.verified_ranks||!transferred.every(n=>Number.isSafeInteger(n)&&n>0))
          return ' · '+T('Decode 前缀复用尚无有效测量')
        const hit=tokens===0?T('本次请求未命中 Decode 前缀缓存'):T('Decode 复用前缀 token 数')+' '+tokens
        return ' · '+hit+' · '+T('每个 rank 复用页数')+' '+pages+' · '+T('各 rank 实际传输页数')+' '+transferred.join(' / ')
      }
      const rdmaMissingEvidence=localizedMap({
        loaded_native_elf:'模型进程实际加载的传输库',queue_vf_identity:'队列对与获批 VF 的绑定',
        managed_rdma_model_runtime:'两端受管 RDMA 模型的启动身份',auxiliary_buffers:'辅助缓冲区的实际收发',
        remote_write_range:'发送端实际写入范围',receiver_mr_generation:'Decode 接收内存的注册代次',
        state_write_target:'附加状态的写入目标',auxiliary_write_target:'辅助数据的写入目标'})
      function verifiedTransfer(value,transport,auxProtocol,dpProtocol){
        if(value?.status!=='verified'||!Number.isInteger(value.verified_ranks)||value.verified_ranks<1||value.verified_ranks>8)return false
        if(dpProtocol!==undefined||value.pd_dp_protocol!==undefined)return dpProtocol==='attention_dp2_gateway_v1'&&value.pd_dp_protocol===dpProtocol&&
          transport==='ssh_tcp'&&value.transport===transport&&auxProtocol===undefined&&value.prefill_ranks===1&&value.verified_ranks===1&&
          [value.prefill_group,value.decode_group].every(group=>group===0||group===1)&&Number.isSafeInteger(value.kv_bytes)&&value.kv_bytes>0&&
          Number.isInteger(value.aux_buffers)&&value.aux_buffers>0&&value.aux_buffers<=128
        if(auxProtocol!==undefined||value.pd_aux_protocol!==undefined||value.auxiliary_source_ranks_by_target!==undefined){
          const edges=value.completed_slices,groups=value.auxiliary_source_ranks_by_target
          if(auxProtocol!=='source_rank_v1'||value.pd_aux_protocol!==auxProtocol||transport!=='ssh_tcp'||
            value.transport!==undefined&&value.transport!==transport||value.prefill_ranks!==4||value.verified_ranks!==2||
            ['page_size','padding_slots','input_tokens','decode_head_replicas','prefill_head_replicas'].some(k=>k in value)||
            !Array.isArray(edges)||edges.length!==4||!Array.isArray(groups)||groups.length!==2||
            !groups.every((ranks,target)=>Array.isArray(ranks)&&ranks.length===2&&ranks.every((source,i)=>source===2*target+i))||
            ![value.target_layout_matched_ranks,value.auxiliary_matched_ranks].every(ids=>Array.isArray(ids)&&ids.length===2&&ids.every((n,i)=>n===i)))return false
          const width=edges.find(e=>e?.prefill_rank===0)?.head_end,bytes=edges[0]?.completed_bytes
          return Number.isSafeInteger(width)&&width>0&&width*4<=65536&&Number.isSafeInteger(bytes)&&bytes>0&&bytes<=64*1024**2&&
            groups.every((ranks,target)=>ranks.every(source=>edges.some(e=>e?.prefill_rank===source&&e.decode_rank===target&&
              e.head_start===source*width&&e.head_end===(source+1)*width&&e.completed_bytes===bytes&&e.content_matched===true&&e.destination_matched===true)))
        }
        if(['page_size','input_tokens','padding_slots'].some(key=>key in value)){
          const page=value.page_size,tokens=value.input_tokens,padding=value.padding_slots
          if(![2,4].includes(page)||!Number.isSafeInteger(tokens)||tokens<=0||Math.ceil(tokens/page)>2048||
            padding!==Math.ceil(tokens/page)*page-tokens||!Array.isArray(value.completed_slices)||value.transport==='rdma'||transport==='rdma')return false
        }
        if(transport!=='rdma'&&value.transport!=='rdma'){
          if(value.prefill_ranks===undefined&&value.completed_slices===undefined)return value.decode_head_replicas===undefined&&value.prefill_head_replicas===undefined
          const edges=value.completed_slices
          const sources=value.prefill_ranks,targets=value.verified_ranks
          if(!Number.isInteger(sources)||!Number.isInteger(targets)||sources<1||sources>=targets||targets>8||
            targets%sources!==0||!Array.isArray(edges)||edges.length!==targets)return false
          const width=edges.find(e=>e?.decode_rank===0)?.head_end,bytes=edges[0]?.completed_bytes
          const replicas=value.decode_head_replicas===undefined?1:value.decode_head_replicas
          if(!Number.isSafeInteger(width)||width<1||!Number.isInteger(replicas)||replicas<1||targets%replicas!==0||replicas>1&&width!==1)return false
          const heads=targets/replicas*width
          if(heads>65536||(heads<sources?sources%heads!==0||value.prefill_head_replicas!==sources/heads:
            heads%sources!==0||value.prefill_head_replicas!==undefined))return false
          return Number.isSafeInteger(bytes)&&bytes>0&&bytes<=64*1024**2&&
            Array.from({length:targets},(_,id)=>id).every(id=>{
              const first=Math.floor(id/replicas)*width
              return edges.some(e=>e?.decode_rank===id&&e.prefill_rank===Math.floor(id/(targets/sources))&&e.head_start===first&&
                e.head_end===first+width&&e.completed_bytes===bytes&&e.content_matched===true&&e.destination_matched===true)
            })&&
            [value.target_layout_matched_ranks,value.auxiliary_matched_ranks].every(ids=>Array.isArray(ids)&&ids.length===targets&&ids.every((n,i)=>n===i))
        }
        const ranks=value.verified_ranks
        return value.prefill_head_replicas===undefined&&value.transport==='rdma'&&(!transport||transport==='rdma')&&Number.isSafeInteger(ranks)&&ranks>0&&ranks<=8&&
          Array.isArray(value.paired_queue_ranks)&&value.paired_queue_ranks.length===ranks&&value.paired_queue_ranks.every((rank,i)=>rank===i)&&
          ((value.sender_state_bytes===undefined&&value.matched_state_ranks===undefined)||
            (Number.isSafeInteger(value.sender_state_bytes)&&value.sender_state_bytes>0&&Array.isArray(value.matched_state_ranks)&&
             value.matched_state_ranks.length>0&&value.matched_state_ranks.every((rank,i,a)=>Number.isInteger(rank)&&rank>=0&&rank<ranks&&(!i||a[i-1]<rank))))&&
          Number.isSafeInteger(value.sender_work_requests)&&value.sender_work_requests>=ranks+(value.matched_state_ranks?.length??0)&&
          Number.isSafeInteger(value.sender_kv_bytes)&&value.sender_kv_bytes>0
      }
      function rdmaTransferProgress(value){
        if(value?.status!=='unconfirmed'||value.reason!=='rdma_request_evidence_missing')return ''
        const count=value.application_content_ranks
        const ranks=key=>{
          const list=value[key]
          return Number.isSafeInteger(count)&&count>0&&count<=8&&Array.isArray(list)&&list.length<=count&&new Set(list).size===list.length&&
            list.every(n=>Number.isSafeInteger(n)&&n>=0&&n<count)?list:[]
        }
        const receiver=ranks('receiver_mr_ranks'),sender=ranks('sender_kv_target_ranks'),matched=ranks('matched_receiver_mr_ranks')
        const details=[]
        const roles=value.model_elf_roles
        const validRoles=Array.isArray(roles)&&roles.length>0&&roles.length<=2&&new Set(roles).size===roles.length&&
          roles.every(role=>role==='prefill'||role==='decode')&&Array.isArray(value.missing_evidence)&&
          value.missing_evidence.includes('loaded_native_elf')===(roles.length<2)
        if(validRoles)
          details.push(T('已核对模型进程传输库的角色')+' '+roles.map(role=>role==='prefill'?'Prefill':'Decode').join(' / '))
        const vf=ranks('sender_vf_ranks'),recv=ranks('receiver_vf_ranks'),pairs=ranks('paired_queue_ranks')
        const gaps=Array.isArray(value.missing_evidence)&&
          (value.missing_evidence.includes('queue_vf_identity')||value.missing_evidence.includes('managed_rdma_model_runtime'))
        if(vf.length&&validRoles&&roles.includes('prefill')&&gaps)
          details.push(T('发送队列与所分 VF 匹配的 rank')+' '+vf.join(', '))
        if(recv.length&&validRoles&&roles.includes('decode')&&gaps)
          details.push(T('接收队列与所分 VF 匹配的 rank')+' '+recv.join(', '))
        if(pairs.length&&validRoles&&roles.length===2&&gaps&&pairs.every(n=>vf.includes(n)&&recv.includes(n)&&matched.includes(n)))
          details.push(T('已核对双端队列和接收内存的 rank')+' '+pairs.join(', '))
        if(sender.length)details.push(T('已观察到 KV 写入目标的发送 rank')+' '+sender.join(', '))
        if(receiver.length)details.push(T('已观察到内存注册的接收 rank')+' '+receiver.join(', '))
        if(matched.length&&matched.every(n=>sender.includes(n)&&receiver.includes(n)))
          details.push(T('写入范围与接收内存匹配的 rank')+' '+matched.join(', '))
        if(Array.isArray(value.missing_evidence)&&value.missing_evidence.length){
          const missing=new Set(value.missing_evidence.map(k=>typeof k==='string'&&Object.hasOwn(rdmaMissingEvidence,k)?
            rdmaMissingEvidence[k]:T('其他待核查证据')))
          details.push(T('仍需核对')+' '+[...missing].join(' / '))
        }
        return details.length?' · '+details.join(' · '):''
      }
      function transferVerification(value,prefixEnabled,transport,auxProtocol,dpProtocol){
        const verified=verifiedTransfer(value,transport,auxProtocol,dpProtocol)
        const reason=value?.status==='unconfirmed'&&Object.hasOwn(transferReasons,value.reason)&&transferReasons[value.reason]
        const role=value?.role==='prefill'?'Prefill':value?.role==='decode'?'Decode':null
        const completeSlices=verified&&value.transport!=='rdma'&&Array.isArray(value.completed_slices)
        const edges=(value?.reason==='unequal_head_slices_unconfirmed'||completeSlices)&&value.completed_slices
        const slices=Array.isArray(edges)&&edges.length>0&&edges.length<=64&&edges.every(e=>e&&
          [e.prefill_rank,e.decode_rank].every(n=>Number.isInteger(n)&&n>=0&&n<8)&&
          [e.head_start,e.head_end].every(n=>Number.isInteger(n)&&n>=0&&n<=65536)&&e.head_start<e.head_end&&
          Number.isSafeInteger(e.completed_bytes)&&e.completed_bytes>0&&e.completed_bytes<=64*1024**2&&
          typeof e.content_matched==='boolean'&&typeof e.destination_matched==='boolean'&&(!e.content_matched||e.destination_matched))
        return h('p',null,T(verified?'逐 rank 传输已核验':'逐 rank 传输待核验'),
          reason&&' · '+reason,role&&' · '+role,
          verified&&dpProtocol&&' · Prefill DP '+value.prefill_group+' → Decode DP '+value.decode_group+' · KV '+value.kv_bytes+' B',
          reason&&value.reason==='unequal_head_slices_unconfirmed'&&Array.isArray(value.prefill_slice_calls)&&value.prefill_slice_calls.length>0&&value.prefill_slice_calls.every(r=>r&&Number.isInteger(r.rank)&&r.rank>=0&&r.rank<8&&Number.isSafeInteger(r.calls)&&r.calls>0&&r.calls<=8192)&&' · '+
            T('进入头切片发送函数的 Prefill rank / 次数')+' '+value.prefill_slice_calls.map(r=>r.rank+' / '+r.calls).join(', '),
          reason&&value.reason==='unequal_head_slices_unconfirmed'&&Array.isArray(value.decode_committed_ranks)&&value.decode_committed_ranks.length>0&&value.decode_committed_ranks.every((n,i)=>n===i)&&' · '+T('本请求已提交的 Decode rank')+' '+value.decode_committed_ranks.join(', '),
          slices&&' · '+T('已完成的切片传输')+' '+edges.map(e=>'P'+e.prefill_rank+' → D'+e.decode_rank+' ['+e.head_start+', '+e.head_end+') '+e.completed_bytes+' B · '+T(e.content_matched?'接收内容已匹配':'接收内容待核验')).join(' / '),
          completeSlices&&slices&&' · '+T('已核对张量布局和辅助缓冲区的 Decode rank 数')+' '+value.verified_ranks,
          completeSlices&&value.auxiliary_source_ranks_by_target&&' · '+T('辅助写入来源')+' '+
            value.auxiliary_source_ranks_by_target.map((ranks,target)=>ranks.map(n=>'P'+n).join(' + ')+' → D'+target).join(' / '),
          completeSlices&&value.page_size>1&&' · '+T('每个 KV 页的 token 数')+' '+value.page_size+' · '+
            T('有效输入 token 数')+' '+value.input_tokens+' · '+T('末页填充槽数')+' '+value.padding_slots,
          completeSlices&&value.prefill_head_replicas>1&&' · '+T('每个 KV 头的 Prefill / Decode 副本数')+' '+value.prefill_head_replicas+' / '+value.decode_head_replicas,
          verified&&value.transport==='rdma'&&' · '+T('已核对双端队列和接收内存的 rank')+' '+value.paired_queue_ranks.join(', ')+
            ' · '+T('RDMA 已完成写请求数')+' '+value.sender_work_requests+' · '+T('RDMA 已写入 KV 字节数')+' '+value.sender_kv_bytes+' B',
          verified&&value.transport==='rdma'&&value.sender_state_bytes>0&&' · '+T('已核对的 Mamba 状态写入')+' '+value.sender_state_bytes+' B · Rank '+value.matched_state_ranks.join(', '),
          reason&&slices&&Array.isArray(value.missing_evidence)&&value.missing_evidence.includes('auxiliary_target_writes')&&' · '+T('仍缺逐目标辅助缓冲区写入证据'),
          reason&&slices&&Array.isArray(value.missing_evidence)&&value.missing_evidence.includes('target_tensor_layout')&&' · '+T('仍需核对各目标张量的布局和类型'),
          reason&&slices&&Array.isArray(value.missing_evidence)&&value.missing_evidence.includes('source_location_mismatch')&&' · '+T('同一 Prefill rank 的切片使用了不同的源页'),
          reason&&slices&&Array.isArray(value.missing_evidence)&&value.missing_evidence.includes('replica_content_mismatch')&&' · '+T('同一 KV 头的副本内容或张量布局不一致'),
          Number.isSafeInteger(value?.rank)&&value.rank>=0&&' · Rank '+value.rank,
          (verified||value?.status==='unconfirmed')&&Number.isSafeInteger(value?.verified_ranks)&&value.verified_ranks>=0&&' · '+T('已核验的 rank 数')+' '+value.verified_ranks,
          verified&&Array.isArray(value.chunks_per_rank)&&' · '+T('各 rank 传输段数')+' '+value.chunks_per_rank.join(' / '),
          rdmaTransferProgress(value),prefixReceipt(value,prefixEnabled))
      }
      function sameDPProtocol(submitted,saved){
        if(submitted.pd_dp_protocol!==saved?.pd_dp_protocol)return false
        return !submitted.pd_dp_protocol||sameFields(submitted,saved)&&saved.max_concurrency===1&&saved.pd_runtime==null&&
          saved.pd_online_serving!==true&&saved.pd_decode_radix_cache!==true&&saved.pd_aux_protocol==null
      }
      function sameOnlineProtocol(submitted,saved){
        if(submitted.pd_online_protocol==='pd-sse-v3')return saved?.pd_online_protocol==='pd-sse-v3'&&
          saved.pd_online_serving===true&&(saved.pd_decode_radix_cache===undefined||saved.pd_decode_radix_cache===false)&&
          saved.pd_parallel==null&&saved.pd_runtime==null&&sameFields(submitted,saved)
        if(submitted.pd_online_protocol!==undefined)return saved?.pd_online_protocol===submitted.pd_online_protocol
        return saved?.pd_online_protocol===undefined||submitted.pd_online_serving===true&&saved?.pd_online_protocol==='pd-sse-v2'
      }
      function concurrentCaptureField(value,change,disabled){
        return h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:value,disabled,onChange:e=>change(e.target.checked)}),T('按请求保存并发 KV 传输证据'))
      }
      function onlineRunScope(plan){
        if(plan?.pd_online_serving!==true&&plan?.ray_online_serving!==true)return null
        return h('p',null,T('在线请求限于本次双端验收通过的运行和原租约'),' · ',T('最大并发'),' ',String(plan.max_concurrency),
          ' · ',T('每次请求输出 token 上限'),' ',String(plan.max_new_tokens),' · ',T('任务时限（秒）'),' ',String(plan.duration_seconds),
          plan.pd_online_protocol==='pd-sse-v3'&&' · '+T('按请求保存并发 KV 传输证据'),
          plan.ray_online_serving===true&&' · '+T('Ray 请求协议')+' '+T(plan.ray_online_protocol==='ray-chat-sse-v1'?'聊天消息':'文本补全'),
          plan.ray_online_serving===true&&' · '+T('每个 Ray 运行最多登记 4096 次尝试，含撤回。用满后须排空并启动新运行。'))
      }
      function formalPDRun(run,prefixEnabled,transport,auxProtocol,dpProtocol){
        if(!run||!jobId(run.run_id))return null
        const accepted=run.request_verified===true&&verifiedTransfer(run.transfer_verification,transport,auxProtocol,dpProtocol)&&jobId(run.request_id)&&evidenceSha(run.evidence_sha256)
        return h('section',{'aria-label':T('正式请求验收')},h('h4',null,T('正式请求验收')),
          h('p',null,T(accepted?'本次模型请求已通过验收':'本次模型请求待验收'),' · ',T(accepted?'请求编号':'运行编号'),' ',h('code',null,accepted?run.request_id:run.run_id)),
          transferVerification(run.transfer_verification,prefixEnabled,transport,auxProtocol,dpProtocol),
          run.restored_roles&&h('p',null,T('节点恢复记录'),' · Prefill '+T(run.restored_roles.prefill===true?'已确认':'未确认'),
            ' · Decode '+T(run.restored_roles.decode===true?'已确认':'未确认')))
      }
      function rayCapacity(mode,capacity){
        if(!['vllm_ray','sglang_ray'].includes(mode)||!capacity)return null
        return h('p',null,'TP '+capacity.attention_tp_size+' · '+T(mode==='vllm_ray'?'vLLM 总显存使用比例':'SGLang 静态显存比例')+' '+capacity.mem_fraction_static+
          ' · '+T('Ray 并发请求上限')+' '+capacity.max_running_requests)
      }
      function formalRayRun(run){
        if(!run||!jobId(run.run_id)||!jobId(run.request_id)||!Array.isArray(run.workers)||run.workers.length!==2)return null
        return h('section',{'aria-label':T('Ray 模型请求验收')},h('h4',null,T('Ray 模型请求验收')),
          h('p',null,T('本次模型请求已通过验收'),' · ',T('请求编号'),' ',h('code',null,run.request_id)),
          h('p',null,T('运行编号'),' ',h('code',null,run.run_id),' · '+T('输入 / 输出 token')+' '+run.prompt_tokens+' / '+run.completion_tokens),
          h('details',null,h('summary',null,T('查看两个 rank 的模型前向记录')),
            ...run.workers.map(row=>h('p',{key:row.rank},'Rank '+row.rank+' · '+row.server_id+' · GPU '+row.gpu_id+
              ' · Ray bundle '+row.bundle_index+' · '+T('已调度 token')+' '+row.scheduled_tokens))),
          h('p',null,T('两端资源恢复'),' · ',T(run.restored===true?'已确认':'未确认')))
      }
      function siteCollection(task) {
        const sample=task.site_collection
        if(!sample)return null
        if(!/^[0-9a-f]{32}$/.test(task.run_id)||sample.run_id!==task.run_id||
          !/^[0-9a-f]{32}$/.test(task.acceptance_probe_id)||sample.request_id!==task.acceptance_probe_id||
          !/^[0-9a-f]{64}$/.test(task.review?.digest)||sample.review_digest!==task.review.digest||
          sample.http?.request_id!==sample.request_id||sample.http.path!=='/v1/chat/completions'||
          sample.http.model!==task.plan.served_model_name||sample.http.status!==200)
          return h('p',{role:'alert'},T('请求采集记录与本次运行不一致，请刷新后核查。'))
        const aux=sample.auxiliary_tcp
        const matched=aux?.status==='matched'&&['prefill','decode'].every(role=>sample[role]?.status==='collected')&&
          [aux.ranks,aux.buffers,aux.payload_bytes].every(n=>Number.isSafeInteger(n)&&n>0)&&/^[0-9a-f]{64}$/.test(aux.samples_sha256)
        return h('section',{className:'infra-evidence'},h('h4',null,T('本次请求的采集进度')),
          h('p',null,'HTTP 200 · ',sample.http.model,' · ',h('code',null,sample.request_id)),
          ...['prefill','decode'].map(role=>h('p',{key:role},(role==='prefill'?'Prefill':'Decode')+' · '+T(
            sample[role]?.status==='collected'?'已保存站点回执':sample[role]?'未确认':'等待观测'))),
           transferVerification(sample.transfer_verification,task.plan.pd_decode_radix_cache,task.plan.pd_transport,task.plan.pd_aux_protocol,task.plan.pd_dp_protocol),
          aux&&h('p',null,T(matched?'辅助 TCP 缓冲区已逐项匹配':'辅助 TCP 缓冲区尚未确认'),
            matched&&(' · '+T('{ranks} 个 rank，{buffers} 个缓冲区，{bytes} 字节')
              .replace('{ranks}',aux.ranks).replace('{buffers}',aux.buffers).replace('{bytes}',aux.payload_bytes))),
          btn(T('下载本次采集回执'),()=>saveComparisonJSON(sample,'pilot-pd-collection-'+task.run_id+'.json'),false))
      }
      function ParallelFields({value,change,devices,busy}){
        const degrees={tensor_parallel_size:'TP',pipeline_parallel_size:'PP',prefill_context_parallel_size:'Prefill CP',decode_context_parallel_size:'Decode CP'}
        const [layers,setLayers]=useState(value?.pipeline_layers?.join(',')??'')
        const update=(key,next)=>change({...value,[key]:next,...(key==='pipeline_parallel_size'&&next===1?{pipeline_layers:[]}: {})})
        return h('fieldset',{disabled:busy},h('legend',null,T('并行布局')),
          h('label',null,h('input',{type:'checkbox',checked:Boolean(value),onChange:e=>{
            setLayers('');change(e.target.checked?{tensor_parallel_size:Math.max(1,devices)}:null)
          }}),T('指定 vLLM 并行布局')),
          value&&h('div',{className:'infra-form-grid'},...Object.entries(degrees).map(([key,label])=>
            h('label',{key},label,h('input',{type:'number',min:1,max:16,required:true,value:value[key]??1,onChange:e=>update(key,Number(e.target.value))}))),
            value.pipeline_parallel_size>1&&h('label',null,T('各流水段层数（逗号分隔）'),h('input',{required:true,value:layers,onChange:e=>{
              const raw=e.target.value;setLayers(raw);update('pipeline_layers',raw.split(/[,，]/).map(s=>Number(s.trim())))
            }})),
            h('label',null,h('input',{type:'checkbox',checked:value.enable_expert_parallel??false,onChange:e=>update('enable_expert_parallel',e.target.checked)}),'EP')))
      }
      function DistributedWorkbench({taskId,openProposal,openTask,conversation}={}) {useLocale();
        const [data,setData]=useState(null),[tasks,setTasks]=useState([]),[mode,setMode]=useState('sglang_pd'),[transport,setPdTransport]=useState('')
        const [inspected,setInspected]=useState(taskId??null)
        const [memoryFraction,setMemoryFraction]=useState('')
        const [decodePrefix,setDecodePrefix]=useState(false)
        const [rankedAux,setRankedAux]=useState(false)
        const [attentionDP,setAttentionDP]=useState(false),[dpPorts,setDPPorts]=useState({prefill:'31004',decode:'31004'})
        const [dpProtocol,setDPProtocol]=useState('attention_dp2_tcp_v1')
        const [concurrentEvidence,setConcurrentEvidence]=useState(false)
        const [pageSize,setPageSize]=useState(1)
        const [onlinePD,setOnlinePD]=useState(false),[onlineLimits,setOnlineLimits]=useState({max_concurrency:'2',max_new_tokens:'32',duration_seconds:'1800'})
        const [onlineRay,setOnlineRay]=useState(false),[rayProtocol,setRayProtocol]=useState('text')
        const [rayLayout,setRayLayout]=useState(null)
        const [raySite,setRaySite]=useState(null)
        const [rayFraction,setRayFraction]=useState(''),[rayConcurrency,setRayConcurrency]=useState('2')
        const inspectionRevision=useRef(0)
        function inspectPlan(id){inspectionRevision.current++;setInspected(id);setResult(null);setError('')}
        useEffect(()=>{inspectPlan(taskId??null)},[taskId])
        const [left,setLeft]=useState({server_id:'',address:'',gpus:'',model:'',image:'',rdma:'',ports:'31001,31002,31003'})
        const [right,setRight]=useState({server_id:'',address:'',gpus:'',model:'',image:'',rdma:'',ports:'31001'})
        const musaPair=left.server_id!==right.server_id&&[left,right].every(row=>data?.servers.some(s=>s.id===row.server_id&&
          s.observation?.accelerator_platform==='musa'&&['ssh','ssh_chain','existing_tunnel'].includes(s.connection?.transport)))
        const pdTransport=transport||(musaPair?'ssh_tcp':'')
        const [title,setTitle]=useState(T('双节点推理方案')),[modelName,setModelName]=useState(''),[result,setResult]=useState(null),[working,setWorking]=useState(false),[error,setError]=useState('')
        const [refreshing,setRefreshing]=useState(false),[starting,setStarting]=useState(null),[settling,setSettling]=useState(false)
        const operationPending=useRef(false),cleanupPending=useRef(false),refreshPending=useRef(false),catalogRevision=useRef(0)
        const busy=working||settling
        const [recordParallel,setRecordParallel]=useState(false),[parallel,setParallel]=useState({dp_size:1,ep_size:1,dp_attention:false,dp_lm_head:false,moe_a2a_backend:'none',prefill_memory_fraction:0.18,decode_memory_fraction:0.18,prefill_max_running_requests:2,decode_max_running_requests:2,decode_nextn:false})
        const canSelectDP=mode==='sglang_pd'&&pdTransport==='ssh_tcp'&&musaPair&&!recordParallel&&
          [left,right].every(row=>numberList(row.gpus).length===2)
        const selectedDP=canSelectDP&&attentionDP
        useEffect(()=>{if(!selectedDP)setDPProtocol('attention_dp2_tcp_v1')},[selectedDP])
        useEffect(()=>{if(!canSelectDP)setAttentionDP(false)},[canSelectDP])
        const prefixSupported=!selectedDP&&mode==='sglang_pd'&&pdTransport==='ssh_tcp'&&!recordParallel&&numberList(left.gpus).length===numberList(right.gpus).length
        const p=numberList(left.gpus).length,d=numberList(right.gpus).length
        const paged=mode==='sglang_pd'&&pdTransport==='ssh_tcp'&&!recordParallel&&p>0&&p<d&&d<=8&&d%p===0
        const canMerge=mode==='sglang_pd'&&musaPair&&pdTransport==='ssh_tcp'&&!recordParallel&&p===4&&d===2
        const canCapture=prefixSupported&&p>0&&musaPair&&onlinePD&&!decodePrefix&&Number.isInteger(Number(onlineLimits.max_concurrency))&&
          Number(onlineLimits.max_concurrency)>=2&&Number(onlineLimits.max_concurrency)<=8
        useEffect(()=>{if(!canCapture)setConcurrentEvidence(false)},[canCapture])
        useEffect(()=>{if(!canMerge)setRankedAux(false)},[canMerge])
        const rayOnlineSupported=mode==='vllm_ray'&&Boolean(raySite)
        useEffect(()=>{if(!prefixSupported){setDecodePrefix(false);setOnlinePD(false)}},[prefixSupported])
        useEffect(()=>{if(!rayOnlineSupported)setOnlineRay(false)},[rayOnlineSupported])
        const portKeys={prefill:['api','bootstrap','router'],decode:['api'],head:['gcs','api','nccl','dashboard','ray_client','node_manager','object_manager','agent_http','agent_grpc','runtime_env','metrics','worker_1','worker_2','worker_3','worker_4'],worker:['node_manager','object_manager','agent_http','agent_grpc','runtime_env','metrics','worker_1','worker_2','worker_3','worker_4']}
        if(mode==='vllm_ray'&&rayLayout&&!raySite){
          for(const [role,node] of [['head',left],['worker',right]]){
            for(let n=5;n<=numberList(node.gpus).length+2;n++)portKeys[role].push('worker_'+n)
          }
        }
        async function refresh(includeResources=false){
          const revision=++catalogRevision.current
          const tasksRead=rpc('distributed-catalog',{}).then(rows=>{if(revision===catalogRevision.current)setTasks(rows)})
          if(!includeResources)return tasksRead
          await Promise.all([tasksRead,rpc('resource-catalog',{}).then(r=>{
            setData(r);setLeft(v=>({...v,server_id:v.server_id||r.servers[0]?.id||''}))
            setRight(v=>({...v,server_id:v.server_id||r.servers[1]?.id||''}))
          })])
        }
        useEffect(()=>{refresh(true).catch(e=>setError(e.message))},[])
        async function refreshStatus(){
          if(refreshPending.current)return
          inspectionRevision.current++
          refreshPending.current=true;setRefreshing(true);setResult(null);setError('')
          try{await refresh(!data)}catch(e){setError(e.message)}
          finally{refreshPending.current=false;setRefreshing(false)}
        }
        function selectMode(value){setMode(value);setResult(null);const ray=value!=='sglang_pd';setLeft(v=>({...v,ports:ray?'31001,31002,31003,31004,31005,31006,31007,31008,31009,31010,31011,31012,31013,31014,31015':'31001,31002,31003'}));setRight(v=>({...v,ports:ray?'31006,31007,31008,31009,31010,31011,31012,31013,31014,31015':'31001'}))}
        function payload(){
          if(mode==='sglang_pd'&&!pdTransport)throw new Error(T('选择与两端设备及接入方式匹配的 PD 传输。'))
          const build=(value,role)=>{const keys=portKeys[role],ports=numberList(value.ports),gpus=numberList(value.gpus),devices=mode==='sglang_pd'&&pdTransport==='rdma'?value.rdma.split(/[,，]/).map(x=>x.trim()).filter(Boolean):[];if(ports.length!==keys.length||ports.some(n=>!Number.isInteger(n))||!gpus.length||gpus.some(n=>!Number.isInteger(n)))throw new Error(T('请按标注填写完整端口和GPU编号'));return {server_id:value.server_id,role,address:value.address,gpu_ids:gpus,model_asset:value.model,image_asset:value.image,rdma_device:devices.length===1?devices[0]:null,rdma_devices:devices.length>1?devices:[],ports:Object.fromEntries(keys.map((k,i)=>[k,ports[i]]))}}
          let tuning={}
          if(mode==='vllm_ray'&&raySite)tuning={ray_site:raySite}
          else if(mode==='vllm_ray'&&rayLayout)tuning={ray_parallel:rayLayout}
          else if(selectedDP)tuning={pd_dp_protocol:dpProtocol,max_concurrency:1,
            ...(memoryFraction!==''?{pd_memory_fraction:Number(memoryFraction)}:{})}
          else if(mode==='sglang_pd'&&recordParallel)tuning={pd_parallel:parallel}
          else if(mode==='sglang_pd'&&memoryFraction!=='')tuning={pd_memory_fraction:Number(memoryFraction)}
          if(prefixSupported&&decodePrefix)tuning.pd_decode_radix_cache=true
          if(paged&&pageSize!==1)tuning.pd_page_size=pageSize
          if(canMerge&&rankedAux)tuning.pd_aux_protocol='source_rank_v1'
          if(canCapture&&concurrentEvidence)tuning.pd_online_protocol='pd-sse-v3'
          if(prefixSupported&&onlinePD||rayOnlineSupported&&onlineRay){
            const c=Number(rayOnlineSupported?rayConcurrency:onlineLimits.max_concurrency),n=Number(onlineLimits.max_new_tokens),s=Number(onlineLimits.duration_seconds)
            if(![c,n,s].every(Number.isInteger)||c<1||c>8||n<8||n>256||s<120||s>14400)
              throw new Error(T('请核对在线请求的并发、输出和租约上限。'))
            if(rayOnlineSupported&&rayProtocol==='chat')tuning.ray_online_protocol='ray-chat-sse-v1'
            Object.assign(tuning,{[rayOnlineSupported?'ray_online_serving':'pd_online_serving']:true,max_concurrency:c,max_new_tokens:n,duration_seconds:s})
          }
          if(mode!=='sglang_pd'){
            const concurrency=Number(rayConcurrency)
            if(!Number.isInteger(concurrency)||concurrency<1||concurrency>8)throw new Error(T('并发须为 1 到 8 之间的整数。'))
            tuning.max_concurrency=concurrency
          }
          if(mode==='vllm_ray'&&rayFraction!==''){
            const fraction=Number(rayFraction)
            if(!Number.isFinite(fraction)||fraction<=0||fraction>=1)throw new Error(T('显存使用比例须大于 0 且小于 1。'))
            tuning.ray_gpu_memory_utilization=fraction
          }
          const drafted=[build(left,mode==='sglang_pd'?'prefill':'head'),build(right,mode==='sglang_pd'?'decode':'worker')]
          if(selectedDP)for(const node of drafted)node.ports.dist_init=Number(dpPorts[node.role])
          if(tuning.pd_online_serving||tuning.ray_online_serving)for(const node of drafted)node.limits={duration_seconds:tuning.duration_seconds}
          return {request_id:crypto.randomUUID(),title,mode,pd_transport:mode==='sglang_pd'?pdTransport:'rdma',served_model_name:modelName,nodes:drafted,...tuning}
        }
        async function act(action,args={}){
          const cleanup=action==='recover'||action==='stop'
          if(cleanupPending.current||(!cleanup&&operationPending.current))return
          if(cleanup){cleanupPending.current=true;setSettling(true)}
          else{operationPending.current=true;setWorking(true)}
          const selection=inspectionRevision.current
          setError('');setResult(null)
          if(action==='start')setStarting(args.task_id)
          try{
            const value=await rpc('distributed-'+action,args)
            if(action==='preflight'){
              if(!sameDPProtocol(args,value?.plan)||value?.plan?.pd_aux_protocol!==args.pd_aux_protocol||!sameOnlineProtocol(args,value?.plan))throw new Error(T('返回的准备状态与当前方案不一致。请重新读取。'))
              if(selection===inspectionRevision.current)setResult({...value,approval:null,enrollment:null})
            }
            else if(action==='review'){
              if(selection!==inspectionRevision.current)return
              const draft=tasks.find(task=>task.id===args.task_id)
              if(value.task?.id!==args.task_id||!draft||draft.plan_digest&&draft.plan_digest!==value.task.plan_digest||
                (draft.plan?.pd_page_size??1)!==(value.task.plan?.pd_page_size??1)||
                draft.plan?.pd_dp_protocol!==value.task.plan?.pd_dp_protocol||
                draft.plan?.pd_aux_protocol!==value.task.plan?.pd_aux_protocol||
                draft.plan?.pd_online_protocol!==value.task.plan?.pd_online_protocol||
                (draft.plan?.pd_decode_radix_cache===true)!==(value.task.plan?.pd_decode_radix_cache===true)||
                (draft.plan?.pd_online_serving===true)!==(value.task.plan?.pd_online_serving===true)||
                (draft.plan?.ray_online_serving===true)!==(value.task.plan?.ray_online_serving===true)||
                (value.task.plan?.pd_dp_protocol||value.task.plan?.pd_aux_protocol||value.task.plan?.pd_decode_radix_cache===true||value.task.plan?.pd_online_serving===true||value.task.plan?.ray_online_serving===true)&&
                  (!evidenceSha(draft.plan_digest)||!sameFields(draft.plan,value.task.plan)||
                    value.task.review&&value.task.review.scope?.plan_digest!==value.task.plan_digest))
                throw new Error(T('返回的准备状态与当前方案不一致。请重新读取。'))
              const siteChecks=checkedSiteRows(value,draft),enrollment=reviewSiteEnrollment(value)
              if(enrollment&&siteChecks&&(siteChecks.some(row=>row.inventory!=='verified')||
                enrollment.unconfirmed_server_id&&!siteChecks.some(row=>row.server_id===enrollment.unconfirmed_server_id&&row.admission==='unconfirmed')))
                throw new Error(T('返回的节点登记配方与本次草稿不一致。请重新审阅。'))
              const protocol=draft.plan?.pd_dp_protocol,scope=value.task.review?.scope
              const gatewayApproved=protocol==='attention_dp2_gateway_v1'&&siteChecks?.every(row=>row.inventory==='verified'&&row.admission==='verified')&&
                evidenceSha(scope?.dp_material_sha256)&&scope.dp_material_sha256===value.preflight.cross_dp_review?.material_sha256&&
                draft.plan.nodes.every(node=>scope.nodes?.some(row=>row.role===node.role&&row.server_id===node.server_id&&evidenceSha(row.dp_gateway_profile_sha256)))
              const canStart=(!protocol||gatewayApproved)&&value.task.status==='draft'&&value.preflight?.ready_for_execution===true&&
                value.preflight.ready_for_review===true&&typeof value.review_digest==='string'&&
                /^[0-9a-f]{64}$/.test(value.review_digest)&&value.task.review?.digest===value.review_digest
              setResult({...value.preflight,plan:value.task.plan,siteChecks,enrollment,reviewedTask:canStart?value.task:null,
                approval:canStart?{taskId:args.task_id,digest:value.review_digest,scope:value.task.review.scope}:null})
            }else if(action==='create'){
              if(!sameDPProtocol(args,value?.plan)||value?.plan?.pd_aux_protocol!==args.pd_aux_protocol||!sameOnlineProtocol(args,value?.plan))throw new Error(T('返回的准备状态与当前方案不一致。请重新读取。'))
              await refresh()
            }
          }catch(e){if(action!=='review'||selection===inspectionRevision.current)setError(e.message)}
          finally{
            // A lost response can follow a successful launch. Read the task once; only the owner may submit again.
            if(cleanup||action==='start')try{await refresh()}catch(e){setError(previous=>[previous,T('任务状态刷新失败'),e.message].filter(Boolean).join(' · '))}
            if(cleanup){cleanupPending.current=false;setSettling(false)}
            else{operationPending.current=false;setWorking(false);setStarting(null)}
          }
        }
        const nodeForm=(value,set,role)=>{const models=data?.assets.models.filter(m=>m.server_id===value.server_id)??[],images=data?.assets.images.filter(m=>m.server_id===value.server_id)??[];const change=(key,next)=>{setResult(null);set(v=>({...v,[key]:next}))};const field=(label,key)=>h('label',null,label,h('input',{value:value[key],disabled:busy,onChange:e=>change(key,e.target.value)}));return h('fieldset',null,h('legend',null,role),h('label',null,T('服务器'),h('select',{value:value.server_id,disabled:busy,onChange:e=>{setResult(null);set(v=>({...v,server_id:e.target.value,address:'',model:'',image:'',rdma:''}))}},h('option',{value:''},T('请选择')),...(data?.servers??[]).map(s=>h('option',{key:s.id,value:s.id},s.label)))),field(T('节点专用 IPv4'),'address'),field(T('GPU 编号（逗号分隔）'),'gpus'),mode==='sglang_pd'&&pdTransport==='rdma'&&field(T('RDMA 设备名')+' ('+T('逗号分隔')+')','rdma'),h('label',null,T('已核验模型'),h('select',{value:value.model,disabled:busy,onChange:e=>change('model',e.target.value)},h('option',{value:''},T('请选择')),...models.map(m=>h('option',{key:m.id,value:m.id},m.label)))),h('label',null,T('已核验镜像'),h('select',{value:value.image,disabled:busy,onChange:e=>change('image',e.target.value)},h('option',{value:''},T('请选择')),...images.map(m=>h('option',{key:m.id,value:m.id},m.label)))),field(T('固定端口：')+portKeys[role].join('、'),'ports'))}
        return h('section',{className:'infra-card'},h('h2',null,T('跨机 PD / Ray 方案')),h('p',null,T('保存拓扑后，重新预检草稿以审阅两端资源。满足正式执行条件的方案可在此批准启动。')),
          btn(T('刷新任务状态'),refreshStatus,refreshing),
          starting&&['draft','starting'].includes(tasks.find(t=>t.id===starting)?.status)&&h('p',{role:'status'},T('正在执行已审阅的部署，可刷新任务状态查看进度。')),
          inspected&&h(DistributedPreparation,{key:'inspection-'+inspected,taskId:inspected}),
          data?h(PDRecommendation,{tasks,models:data.assets?.models??[],servers:data.servers,openDraft:inspectPlan,openProposal,openTask,conversation,
            onAdopted:async id=>{inspectPlan(id);await refresh()}}):
            !error&&h('p',{role:'status'},T('正在读取任务与资产…')),
          error&&h('p',{role:'alert',className:'infra-error'},domainDiagnostic(error)),
          h('details',{'aria-label':T('新建拓扑草稿')},h('summary',null,T('新建拓扑草稿')),
          h('form',{onSubmit:e=>{e.preventDefault();try{act('create',payload())}catch(x){setError(x.message)}}},
            h('label',null,T('部署类型'),h('select',{value:mode,disabled:busy,onChange:e=>selectMode(e.target.value)},h('option',{value:'sglang_pd'},T('SGLang 在线 PD（1P1D）')),h('option',{value:'sglang_ray'},'SGLang + Ray'),h('option',{value:'vllm_ray'},'vLLM + Ray'))),
            (mode==='sglang_ray'||mode==='vllm_ray'&&!raySite)&&h('p',{className:'infra-meta'},T('此配方可保存并静态预检。使用内置双机执行器时请选择 vLLM + Ray 并勾选站点隔离网络。')),
            mode!=='sglang_pd'&&h('label',null,T('Ray 并发请求上限'),h('input',{type:'number',min:1,max:8,step:1,value:rayConcurrency,disabled:busy,
              onChange:e=>{setRayConcurrency(e.target.value);setResult(null)}})),
            mode==='vllm_ray'&&h('label',null,T('vLLM 总显存使用比例'),h('input',{type:'number',min:0,max:1,step:'any',placeholder:'0.18',value:rayFraction,disabled:busy,
              onChange:e=>{setRayFraction(e.target.value);setResult(null)}})),
            mode==='vllm_ray'&&h('fieldset',{disabled:busy},h('legend',null,T('Ray 执行环境')),
              h('label',null,h('input',{type:'checkbox',checked:Boolean(raySite),onChange:e=>{setResult(null);setRayLayout(null);setRaySite(e.target.checked?{network_id:'',head_address:'',worker_address:''}:null)}}),
                T('使用站点隔离网络运行双节点 CUDA TP2')),
              raySite&&h('p',{className:'infra-meta'},T('两端各选一张 CUDA 卡和原生 vLLM 0.10.2 镜像。填写站点专属加密 overlay 的 ID，以及该网段内两个不同的容器 IPv4。')),
              raySite?Object.entries({network_id:T('站点 overlay 网络 ID'),head_address:T('Head 容器地址'),worker_address:T('Worker 容器地址')}).map(([key,label])=>
                h('label',{key},label,h('input',{required:true,value:raySite[key],onChange:e=>{setResult(null);setRaySite({...raySite,[key]:e.target.value})}}))):
                h(ParallelFields,{value:rayLayout,busy,devices:numberList(left.gpus).length+numberList(right.gpus).length,change:v=>{setRayLayout(v);setResult(null)}})),
            mode==='sglang_pd'&&h('label',null,T('PD 传输方式'),h('select',{value:pdTransport,disabled:busy,onChange:e=>{setPdTransport(e.target.value);setResult(null)}},h('option',{value:''},T('请选择')),h('option',{value:'ssh_tcp'},T('SSH 中继 / Mooncake TCP')),h('option',{value:'rdma'},T('Mooncake RDMA（配方预检）')))),
            h('label',null,T('方案名称'),h('input',{value:title,disabled:busy,onChange:e=>{setResult(null);setTitle(e.target.value)}})),h('label',null,T('统一服务模型名'),h('input',{value:modelName,disabled:busy,onChange:e=>{setResult(null);setModelName(e.target.value)}})),
            nodeForm(left,setLeft,mode==='sglang_pd'?'prefill':'head'),nodeForm(right,setRight,mode==='sglang_pd'?'decode':'worker'),
            canSelectDP&&h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:selectedDP,disabled:busy,
              onChange:e=>{setAttentionDP(e.target.checked);setResult(null)}}),T('审阅双组 Attention DP 单请求配方')),
            selectedDP&&h('label',null,T('双组请求验收方式'),h('select',{value:dpProtocol,disabled:busy,onChange:e=>{setDPProtocol(e.target.value);setResult(null)}},
              h('option',{value:'attention_dp2_tcp_v1'},T('仅审阅诊断配方')),h('option',{value:'attention_dp2_gateway_v1'},T('使用已登记的双端网关')))),
            selectedDP&&['prefill','decode'].map(role=>h('label',{key:role},role+' · '+T('本机分布式初始化端口'),
              h('input',{type:'number',min:1024,max:65535,required:true,value:dpPorts[role],disabled:busy,
                onChange:e=>{setDPPorts({...dpPorts,[role]:e.target.value});setResult(null)}}))),
            mode==='sglang_pd'&&!recordParallel&&h('label',null,T('静态显存比例（两端共用）'),h('input',{type:'number',
              min:'0.001',max:'0.999',step:'0.001',placeholder:'0.18',value:memoryFraction,disabled:busy,
              onChange:e=>{setMemoryFraction(e.target.value);setResult(null)}})),
            paged&&kvPageSizeField(pageSize,setPageSize,busy),
            canMerge&&h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:rankedAux,disabled:busy,
              onChange:e=>{setRankedAux(e.target.checked);setResult(null)}}),T('按来源核对两个 Prefill rank 写入同一 Decode rank 的数据')),
            prefixSupported&&h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:decodePrefix,disabled:busy,
              onChange:e=>{setDecodePrefix(e.target.checked);setResult(null)}}),T('启用 Decode 设备前缀缓存')),
            prefixSupported&&decodePrefix&&h('p',{className:'infra-meta'},T('两端须使用相同数量的 TP 卡，模型须为纯 K/V。验收分别记录复用页和传输页。')),
            prefixSupported&&h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:onlinePD,disabled:busy,
              onChange:e=>{setOnlinePD(e.target.checked);setResult(null)}}),T('验收通过后允许在线请求')),
            canCapture&&concurrentCaptureField(concurrentEvidence,v=>{setConcurrentEvidence(v);setResult(null)},busy),
            rayOnlineSupported&&h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:onlineRay,disabled:busy,
              onChange:e=>{setOnlineRay(e.target.checked);setResult(null)}}),T('验收通过后允许在线请求')),
            rayOnlineSupported&&onlineRay&&h('label',null,T('Ray 请求协议'),h('select',{value:rayProtocol,disabled:busy,
              onChange:e=>{setRayProtocol(e.target.value);setResult(null)}},h('option',{value:'text'},T('文本补全')),h('option',{value:'chat'},T('聊天消息')))),
            (prefixSupported&&onlinePD||rayOnlineSupported&&onlineRay)&&h('fieldset',null,h('legend',null,T('本次在线请求限额')),
              ...[...(rayOnlineSupported?[]:[['max_concurrency','最大并发',1,8]]),['max_new_tokens','每次请求输出 token 上限',8,256],['duration_seconds','任务时限（秒）',120,14400]].map(([key,label,min,max])=>
                h('label',{key},T(label),h('input',{type:'number',min,max,step:1,required:true,value:onlineLimits[key],disabled:busy,
                  onChange:e=>{setOnlineLimits({...onlineLimits,[key]:e.target.value});setResult(null)}})))),
            mode==='sglang_pd'&&h('section',null,h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:recordParallel,disabled:busy,onChange:e=>{setResult(null);setRecordParallel(e.target.checked)}}),T('记录 PD 并行需求')),
              recordParallel&&h('fieldset',null,h('legend',null,T('PD 并行需求（仅记录）')),h('p',{className:'infra-meta'},T('这些字段只记录部分需求，尚无完整配方和按请求核验，不能用于启动或证明兼容。')),
                ...Object.entries({dp_size:T('DP 数量'),ep_size:T('EP 数量'),prefill_memory_fraction:T('Prefill 显存比例'),decode_memory_fraction:T('Decode 显存比例'),prefill_max_running_requests:T('Prefill 请求上限'),decode_max_running_requests:T('Decode 请求上限')}).map(([key,label])=>h('label',{key},label,h('input',{type:'number',step:key.endsWith('fraction')?'0.01':'1',value:parallel[key],disabled:busy,onChange:e=>{setResult(null);setParallel(v=>({...v,[key]:Number(e.target.value)}))}}))),
                ...Object.entries({dp_attention:T('启用 DP attention'),dp_lm_head:T('启用 DP LM head'),decode_nextn:T('Decode 使用 NEXTN')}).map(([key,label])=>h('label',{key,className:'infra-check'},h('input',{type:'checkbox',checked:parallel[key],disabled:busy,onChange:e=>{setResult(null);setParallel(v=>({...v,[key]:e.target.checked}))}}),label)),
                h('label',null,T('MoE 通信后端'),h('select',{value:parallel.moe_a2a_backend,disabled:busy,onChange:e=>{setResult(null);setParallel(v=>({...v,moe_a2a_backend:e.target.value}))}},h('option',{value:'none'},T('未指定')),h('option',{value:'deepep'},'DeepEP'))))),
            btn(T('静态预检'),()=>{try{act('preflight',payload())}catch(e){setError(e.message)}},busy),h('button',{type:'submit',disabled:busy,className:'infra-primary'},T('保存拓扑草稿')))),
          result&&h('section',null,h('h3',null,result.ready_for_review?T('静态条件已满足'):T('静态条件待处理')),h('p',null,T('方案：')+(result.plan?.title??'')),...(result.issues??[]).map((x,i)=>h('p',{key:i},domainDiagnostic(x))),...(result.execution_blockers??[]).map((x,i)=>h('p',{key:'block-'+i,className:'infra-meta'},T('执行待完成：')+T(x))),...(result.limitations??[]).map((x,i)=>h('p',{key:'limit-'+i,className:'infra-meta'},T(x))),
            !result.approval&&rayCapacity(result.plan?.mode,result.nodes?.find(n=>n.capacity_inputs)?.capacity_inputs),
            shardDetails(result.kv_shard_layout),
            crossDPDetails(result.cross_dp_review),
            siteReviewDetails(result.siteChecks),
            !result.approval&&result.plan?.pd_decode_radix_cache===true&&h('p',null,T('本方案启用 Decode 设备前缀缓存')),
            result.plan?.pd_dp_protocol&&h('p',null,T(result.plan.pd_dp_protocol==='attention_dp2_gateway_v1'?'使用已登记的双端网关':'仅审阅诊断配方')),
            result.plan?.pd_page_size>1&&h('p',null,T('每个 KV 页的 token 数')+' '+result.plan.pd_page_size),
            result.plan?.pd_aux_protocol==='source_rank_v1'&&h('p',null,T('按来源核对两个 Prefill rank 写入同一 Decode rank 的数据')),
            !result.approval&&onlineRunScope(result.plan),
            result.enrollment&&h('section',{className:'infra-evidence'},h('h4',null,T(result.enrollment.purpose==='attention_dp_gateway_enrollment'?'双端网关登记配方':result.enrollment.purpose==='rdma_model_deployment'?'受管 RDMA 模型的节点登记配方':result.enrollment.purpose?'RDMA 资格实验配方':'待登记的站点配方')),
              !result.siteChecks&&result.enrollment.unconfirmed_server_id&&h('p',null,T('首个未确认节点')+' · '+result.enrollment.unconfirmed_server_id),
              h('p',null,T(result.enrollment.purpose==='attention_dp_gateway_enrollment'?'各端管理员登记固定网关后，请重新预检本草稿。':result.enrollment.purpose==='rdma_model_deployment'?'请两端管理员分别审批配方中的 VF、模型镜像和传输库，登记完成后重新审阅启动。':result.enrollment.purpose?'该配方仅用于 RDMA 资格容器。站点管理员须另行批准所列 VF、镜像和库，完成后核对容器回收。':'将各自的配方交给对应节点的管理员，补齐现场字段后重新审阅。')),
              h('code',null,'SHA256 '+result.enrollment.review_digest),
              ...result.enrollment.nodes.map(profile=>btn(T('下载节点登记配方')+' · '+profile.role+' · '+profile.server_id,
                ()=>saveComparisonJSON(profile,'pilot-pd-'+profile.role+'-'+profile.task_id+'.json'),busy,false,{key:profile.role}))),
            result.approval&&h('section',{className:'infra-evidence'},h('h4',null,T('本次启动范围')),
              h('p',null,result.plan.served_model_name+' · '+T('任务时限（秒）')+' '+result.plan.duration_seconds),
              result.plan.pd_decode_radix_cache===true&&h('p',null,T('本方案启用 Decode 设备前缀缓存')),
              onlineRunScope(result.plan),
              rayCapacity(result.plan.mode,result.approval.scope?.nodes?.[0]?.capacity_inputs),
              result.plan.ray_site&&h('p',null,T('站点 overlay 网络 ID'),' ',h('code',null,result.plan.ray_site.network_id)),
              ...result.plan.nodes.map(node=>{
                const site=result.plan.ray_site
                const gpu=site&&result.approval.scope?.nodes?.find(row=>row.server_id===node.server_id)?.ray_site_binding?.gpu_uuid
                return h('p',{key:node.role},node.role+' · '+node.server_id+' · GPU '+node.gpu_ids.join(', ')+
                  ' · '+node.model_asset+' · '+node.image_asset+' · '+T('端口')+' '+Object.values(node.ports).join(', '),
                  site&&' · '+T(node.role==='head'?'Head 容器地址':'Worker 容器地址')+' '+site[node.role+'_address'],
                  gpu&&' · '+gpu)
              }),
              h('code',null,'SHA256 '+result.approval.digest),
              h('details',null,h('summary',null,T('完整拓扑与审阅记录')),h('pre',null,JSON.stringify({plan:result.plan,scope:result.approval.scope},null,2))),
              result.standbyService?h('p',{role:'status'},T('已登记为弹性备用拓扑')+' · '+result.standbyService):
                btn(T('批准并启动此方案'),()=>act('start',{task_id:result.approval.taskId,expected_digest:result.approval.digest}),busy,true),
              !result.standbyService&&(['pd-sse-v2','pd-sse-v3'].includes(result.plan.pd_online_protocol)||
                result.plan.mode==='vllm_ray'&&result.plan.ray_site&&result.plan.ray_online_serving)&&h(DistributedStandbyEnrollment,{
                key:result.approval.taskId+result.approval.digest,task:result.reviewedTask,disabled:busy,
                onRegistered:id=>setResult(prior=>prior?.approval?.digest===result.approval.digest?{...prior,standbyService:id}:prior)})),
            ...(result.nodes??[]).filter(n=>n.authority).map(n=>{
              const a=n.authority
              const gaps=[...a.missing_gpu_ids.map(id=>'GPU '+id),...a.missing_port_roles.map(role=>T('端口')+' '+role),
                ...a.missing_operations,...Object.entries(a.insufficient_limits).map(([key,v])=>key+' '+v.configured+' → '+v.required)]
              return gaps.length?h('p',{key:'permission-'+n.server_id},n.server_id+' · '+T('需调整的节点授权')+' · '+gaps.join(', ')):null
            }),
            ...(result.nodes??[]).filter(n=>Array.isArray(n.rdma_gpu_paths)&&n.rdma_gpu_paths.length).map(n=>h('div',{key:'rdma-'+n.server_id},h('p',null,n.server_id+' · '+T('本机 GPU 与 RDMA 拓扑')),h('p',{className:'infra-meta'},T('拓扑只表示本机路径，不证明实际映射或跨机通信。')),...n.rdma_gpu_paths.map(p=>h('p',{key:p.gpu_id,className:'infra-meta'},'GPU '+p.gpu_id+' → '+p.rdma_device+' · '+p.distance+(p.closer_active_devices?.length?' · '+T('更近的启用网卡：')+p.closer_active_devices.join(', '):'')))))),
          h(OnlineServiceComparison,{disabled:busy}),
          ...tasks.map(t=>h('section',{key:t.id},
            h('p',null,t.plan.title+' · '+(distributedStates[t.status]??t.status)+(t.status==='draft'?'':T(' · 清理 ')+(t.restored?T('已确认'):T('未确认')))),
            btn(T('查看方案准备状态'),()=>inspectPlan(t.id),false,false,{'aria-pressed':inspected===t.id}),
            t.execution_backend&&distributedBackend(t.plan)===t.execution_backend&&jobId(t.run_id)&&
              h(DistributedOnlineOperations,{key:t.id+'-'+t.run_id,task:t,disabled:busy}),
            t.plan.pd_parallel&&h('p',{className:'infra-meta'},T(t.plan.pd_runtime||t.plan.pd_dp_protocol?'PD 并行分组':'已记录 PD 并行需求（不可执行）')+' · DP '+t.plan.pd_parallel.dp_size+' · EP '+t.plan.pd_parallel.ep_size+' · '+t.plan.pd_parallel.moe_a2a_backend),
            t.error&&h('p',{className:'infra-error'},domainDiagnostic(t.error)),
            (t.execution_backend==='pd_site_v1'||t.site_readiness)&&h('section',{'aria-label':T('冷启动最近观测')},
              h('h4',null,T('冷启动最近观测')),
              Number.isFinite(t.site_readiness_at)&&Math.abs(t.site_readiness_at)<=8.64e12&&h('time',
                {dateTime:new Date(t.site_readiness_at*1000).toISOString()},
                new Date(t.site_readiness_at*1000).toLocaleString(locale?.getSnapshot().active??'zh-CN')),
              ...(t.plan.nodes??[]).map(node=>h('p',{key:node.role},node.role+' · '+node.server_id+' · '+
                (node.role==='prefill'?['engine','router']:['engine']).map(component=>{
                  const state=t.site_readiness?.[node.server_id]?.[component]?.state
                  return T(component==='engine'?'引擎':'路由器')+' '+(coldStartStates[state]??T('等待观测'))
                }).join(' · ')))),
            t.run_id&&h('details',{'aria-label':T('运行与恢复回执')},h('summary',null,T('运行与恢复回执')),h('code',null,t.run_id),
              siteCollection(t),
              t.started_nodes?.length>0&&h('p',null,T('已记录启动意图的节点')+' · '+t.started_nodes.join(', ')),
              t.site_submissions?.length>0&&h('p',null,T('已确认提交的节点')+' · '+t.site_submissions.join(', ')),
              t.site_readiness&&h('details',null,h('summary',null,T('原始冷启动回执')),h('pre',null,JSON.stringify(t.site_readiness,null,2))),
              t.evidence&&h('details',null,h('summary',null,T('逐请求核查')),h('pre',null,JSON.stringify(t.evidence,null,2))),
              ...(t.plan.nodes??[]).map(node=>h('p',{key:node.role},node.role+' · '+node.server_id+' · '+
                T(t.cleanup_receipts?.[node.server_id]?.restored===true?'已确认':
                  t.cleanup_receipts?.[node.server_id]?.fenced===true?'已隔离，等待确认恢复':'未确认'))),
              t.cleanup_receipts&&h('details',null,h('summary',null,T('节点恢复记录')),h('pre',null,JSON.stringify(t.cleanup_receipts,null,2)))),
            t.status==='draft'&&btn(T('重新预检'),()=>act('review',{task_id:t.id}),busy),
            t.status==='running'&&btn(T('停止自有服务'),()=>act('stop',{task_id:t.id}),settling),
            ['starting','stopping','unknown'].includes(t.status)&&!t.restored&&btn(T(t.status==='starting'?'中止启动并恢复两端':'重试原任务清理'),()=>act('recover',{task_id:t.id}),settling))))
      }
      function NetworkWorkbench({taskId,openProposal,openTask,conversation}={}) {useLocale();
        const [servers,setServers]=useState([]),[selected,setSelected]=useState([]),[tasks,setTasks]=useState([]),[proposal,setProposal]=useState(null),[busy,setBusy]=useState(false),[error,setError]=useState('')
        async function refresh(){const [r,t]=await Promise.all([rpc('resource-catalog',{}),rpc('network-catalog',{})]);setServers(r.servers);setTasks(t)}
        useEffect(()=>{refresh().catch(e=>setError(e.message))},[])
        async function act(name,args){setBusy(true);setError('');try{const value=await rpc('network-'+name,args);if(name==='recommend'){if(!value.available)throw new Error(value.reason);setProposal({request_id:crypto.randomUUID(),title:T('多节点双向TCP链路验证'),peers:value.peers,payload_bytes:1048576,rounds:2,duration_seconds:90})}else{await refresh();if(name==='create')setProposal(null)}}catch(e){setError(e.message)}finally{setBusy(false)}}
        return h('section',{className:'infra-stack'},h(DistributedWorkbench,{taskId,openProposal,openTask,conversation}),h('section',{className:'infra-card'},h('h2',null,T('多节点链路验证')),h('p',null,T('按已登记节点的既有接口推荐方案，验证双向载荷和节点身份，结束后恢复。此项不证明 RDMA 或 PD 的 KV 传输。')),
          ...servers.map(s=>h('label',{key:s.id,className:'infra-check'},h('input',{type:'checkbox',checked:selected.includes(s.id),disabled:busy,onChange:e=>{setSelected(v=>e.target.checked?[...v,s.id]:v.filter(x=>x!==s.id));setProposal(null)}}),s.label)),
          btn(T('检测接口并出方案'),()=>act('recommend',{server_ids:selected}),busy||selected.length<2||selected.length>4),error&&h('p',{role:'alert',className:'infra-error'},error)),
          proposal&&h('section',{className:'infra-card'},h('h3',null,T('审阅链路方案')),...proposal.peers.map((p,i)=>h('section',{key:p.server_id},h('p',null,p.server_id+' · '+p.address),h('label',null,T('专属监听端口'),h('input',{type:'number',min:1024,max:65535,value:p.port,disabled:busy,onChange:e=>setProposal(v=>({...v,peers:v.peers.map((x,j)=>j===i?{...x,port:Number(e.target.value)}:x)}))})))),h('p',null,T('每方向2次，每次1 MiB；限时90秒。端口须在节点权限中登记。')),btn(T('保存方案'),()=>act('create',proposal),busy,true)),
          ...tasks.map(t=>h('section',{key:t.id,className:'infra-card'},h('h3',null,t.plan.title),h('p',null,t.status+T(' · 清理 ')+(t.restored?T('已确认'):T('未确认'))),t.status==='draft'&&btn(T('执行并恢复'),()=>act('run',{task_id:t.id}),busy,true),!t.restored&&t.status!=='draft'&&btn(T('重试原任务清理'),()=>act('cleanup',{task_id:t.id}),busy),...t.results.map((r,i)=>h('p',{key:i},r.source+' → '+r.target+' · '+(r.passed?T('校验通过'):T('未通过')))),t.error&&h('p',{role:'alert'},t.error))))
      }
      const verdictLabels=localizedMap({not_validated:'尚未验收',passed:'通过',partial:'部分通过',improved:'固定形状有加速',inconclusive:'计时波动，结论待定',measured_no_improvement:'未测得显著加速',passed_gpu_profile:'已采集 GPU 热点',passed_cpu_profile:'已完成 CPU 剖析',passed_script_contract:'指标脚本通过',passed_same_node_pd_debug:'同机 KV 检查通过'})
      const retestLabels=localizedMap({needs_measurement:'等待候选的数值与性能测量',no_reproducible_gain:'保留参考实现，检查数值与配对计时',missing_environment:'缺少设备或驱动记录，需要重新测量',needs_retest:'在同一卡上重新构建该候选以复测加速',different_conditions:'两次运行条件不同，请在相同环境复测',reproduced:'相同条件下两次独立运行均有加速'})
      const verdict=value=>verdictLabels[value]??value
      function ProfileResults({profile}) {useLocale();
        const operator=profile.method==='operator_events'
        const next=profile.next_experiment
        const advice=localizedMap({profile_one_change:'在冻结源码中定位首位热点，只改变一个实现因素，按原输入重新采集并比较。',profile_transfer:'检查首位事件对应的数据搬移或清零，只改变一次缓冲区复用或传输方式，再测原输入。',test_rmsnorm:'首位事件指向 RMSNorm 前向运算。可验证原生候选的数值和单算子耗时，随后回到原负载单独测量收益。'})
        const table=h('table',null,h('caption',null,(operator?T('GPU 算子热点'):T('GPU 内核热点'))+' · '+profile.platform.toUpperCase()+' · '+(operator?profile.operator_calls+' '+T('次算子调用'):profile.kernel_events+' '+T('次内核执行'))),
          h('thead',null,h('tr',null,...[T('事件名称'),T('调用次数'),T('累计设备时间（微秒）')].map(v=>h('th',{key:v,scope:'col'},v)))),
          h('tbody',null,...profile.top.map(r=>h('tr',{key:r.category+':'+r.name},h('th',{scope:'row'},r.name),h('td',null,r.count),h('td',null,r.total_us.toFixed(2))))))
        return h('div',{className:'infra-table'},operator&&h('p',{className:'infra-meta'},T('内核跟踪未取得设备事件，以下按算子记录当前流的 GPU 事件耗时。')),table,
          next&&h('section',null,h('h4',null,T('建议验证')),h('p',null,advice[next.action]),
            profile.shape&&profile.dtype&&h('p',{className:'infra-meta'},T('热点采样输入 ')+profile.shape.join('×')+' · '+profile.dtype),
            h('p',{className:'infra-meta'},next.event+' · '+next.candidate_id+' · '+T('测量作业 ')+next.operation_id),
            next.template&&h('p',null,T('验证模板 ')+next.template+' · '+(next.registered_profile_ids?.length
              ? T('同节点同镜像配方 ')+next.registered_profile_ids.join(', '):T('该节点和镜像尚未登记此配方')))))
      }
      function BuildWorkbench({taskId}={}) {useLocale();
        const [data,setData]=useState(null),[chosen,setChosen]=useState(taskId??''),[profile,setProfile]=useState(''),[title,setTitle]=useState(''),[goal,setGoal]=useState('')
        const [busy,setBusy]=useState(false),[error,setError]=useState(''),[source,setSource]=useState(null),[candidate,setCandidate]=useState('')
        const [gpuText,setGpuText]=useState('')
        const [serverFilter,setServerFilter]=useState('')
        const task=data?.tasks.find(t=>t.id===chosen)
        useEffect(()=>{if(taskId)setChosen(taskId)},[taskId])
        async function refresh(){const v=await rpc('workbench-catalog',{});setData(v);setProfile(p=>v.profiles.some(row=>row.id===p)?p:v.profiles[0]?.id||'')}
        useEffect(()=>{refresh().catch(e=>setError(e.message))},[])
        async function act(action,args={}){
          setBusy(true);setError('')
          try {
            const v=await rpc('workbench-'+action,action==='create'?args:{task_id:chosen,...args})
            if(action==='read')setSource(v)
            if(action==='write')setSource(s=>({...s,sha256:v.sha256}))
            if(action==='freeze')setCandidate(v.candidates.at(-1).candidate_id)
            if(action==='create'){setChosen(v.id);setSource(null);setCandidate('')}
            await refresh()
          }catch(e){setError(e.message)}finally{setBusy(false)}
        }
        const states={draft:T('待审阅'),preparing:T('准备中'),prepared:T('工作区就绪'),unknown:T('需要核对'),restored:T('已清理复核')}
        async function sourceBundle(id){setBusy(true);setError('');try{const value=await rpc('workbench-source-download',{task_id:chosen,candidate_id:id});const bytes=Uint8Array.from(atob(value.data),c=>c.charCodeAt(0));const url=URL.createObjectURL(new Blob([bytes],{type:'application/gzip'}));const link=document.createElement('a');link.href=url;link.download=value.filename;link.click();setTimeout(()=>URL.revokeObjectURL(url),1000)}catch(e){setError(e.message)}finally{setBusy(false)}}
        return h('section',{className:'infra-stack'},
          h(SoftwareRecipeForm,{onSaved:refresh,profiles:data?.profiles}),
          h('section',{className:'infra-card'},h('h2',null,T('软件与算子工作区')),h('p',null,T('在登记节点的专属目录修改源码、冻结候选，执行独立编译、评测脚本、profiling或GPU算子检查。')),
            h('p',{className:'infra-meta'},T('构建步骤和验收由登记执行器定义，目标描述不会自动增加测试项。')),
            error&&h('p',{className:'infra-error',role:'alert'},error),
            !data?h('p',null,T('正在读取工作区…')):!data.profiles.length?h('p',null,T('尚未登记环境与源码执行器，当前无法创建此类任务。')):
            h('form',{onSubmit:e=>{e.preventDefault();act('create',{request_id:crypto.randomUUID(),title,goal,profile_id:profile,gpu_ids:data.profiles.find(p=>p.id===profile)?.platform==='cpu'?[]:numberList(gpuText)})}},
              h('div',{className:'infra-form-grid'},h('label',null,T('执行器'),h('select',{value:profile,disabled:busy,onChange:e=>setProfile(e.target.value)},...data.profiles.map(p=>h('option',{key:p.id,value:p.id},p.label+(p.benchmark_shape?' · BF16 '+p.benchmark_shape.join(' × '):''))))),
                h('label',null,T('任务名称'),h('input',{required:true,minLength:2,value:title,disabled:busy,onChange:e=>setTitle(e.target.value)}))),
              h('label',null,T('目标与验证要求'),h('textarea',{required:true,minLength:5,value:goal,disabled:busy,onChange:e=>setGoal(e.target.value),rows:3})),
              data.profiles.find(p=>p.id===profile)?.platform!=='cpu'&&h('label',null,T('独立 GPU 编号（逗号分隔）'),h('input',{value:gpuText,required:true,disabled:busy,onChange:e=>setGpuText(e.target.value)})),
              btn(T('检测并推荐当前资源'),async()=>{setBusy(true);setError('');try{const v=await rpc('workbench-recommend',{profile_id:profile});setGpuText(v.gpu_ids.join(','));if(!v.available)setError(v.reasons.join('；'))}catch(e){setError(e.message)}finally{setBusy(false)}},busy),
              h('button',{type:'submit',disabled:busy,className:'infra-primary'},T('保存工作区方案')))),
          data&&h('section',{className:'infra-card'},h('h3',null,T('工作区任务')),
            h('label',null,T('按服务器筛选'),h('select',{'aria-label':T('按服务器筛选工作区任务'),value:serverFilter,onChange:e=>{setServerFilter(e.target.value);setChosen('');setSource(null);setCandidate('')}},h('option',{value:''},T('全部服务器')),...[...new Set(data.tasks.map(t=>t.server_id??t.execution_scope?.server_id??T('未记录服务器')))].sort().map(id=>h('option',{key:id,value:id},id)))),
            !data.tasks.filter(t=>!serverFilter||(t.server_id??t.execution_scope?.server_id??T('未记录服务器'))===serverFilter).length&&h('p',null,T('没有符合条件的工作区任务。')),
            ...data.tasks.filter(t=>!serverFilter||(t.server_id??t.execution_scope?.server_id??T('未记录服务器'))===serverFilter).map(t=>btn(t.plan.title+' · '+(t.server_id??t.execution_scope?.server_id??T('未记录服务器'))+' · '+({operator:T('算子'),profile:T('性能剖析'),pd:T('PD验证'),build:T('构建')}[t.kind]??T('软件'))+' · '+(states[t.status]??t.status)+' · '+t.id.slice(0,8),()=>{setChosen(t.id);setSource(null);setCandidate(t.candidates.at(-1)?.candidate_id??'')},busy))),
          task&&h('section',{className:'infra-card'},h('h2',null,task.plan.title),h('p',null,task.plan.goal),h('p',null,states[task.status]??task.status),
            task.execution_scope&&h('section',{'aria-label':T('软件执行范围')},h('h3',null,T('方案与执行范围')),h('p',null,T('节点 ')+task.execution_scope.server_id+' · '+task.execution_scope.platform+' · GPU '+(task.execution_scope.gpu_ids.join(',')||T('无'))),h('p',null,T('目录 ')+task.execution_scope.directory),h('p',null,task.execution_scope.cpu_cores+' CPU / '+task.execution_scope.memory_gib+' GiB / '+task.execution_scope.timeout_seconds+T(' 秒')),h('details',null,h('summary',null,T('固定镜像')),h('code',null,task.execution_scope.image_digest))),
            task.benchmark_shape&&h('p',null,T('基准主输入')+' · BF16 '+task.benchmark_shape.join(' × ')),
            task.session_id&&btn(T('任务对话'),()=>ctx.uiWorkspace.openSession(task.session_id),busy),
            task.status==='draft'&&btn(T('准备隔离工作区'),()=>act('prepare'),busy,true),
            task.status==='prepared'&&!task.active_operation&&h('div',null,
              task.session_id&&btn(T('让智能体执行此目标'),()=>act('agent'),busy,true),
              btn(T('冻结源码候选'),()=>act('freeze'),busy),
              h('select',{'aria-label':T('构建候选'),value:candidate,disabled:busy,onChange:e=>setCandidate(e.target.value)},h('option',{value:''},T('选择候选')),...task.candidates.map(c=>h('option',{key:c.candidate_id,value:c.candidate_id},c.candidate_id))),
              btn(T('环境、编译与验证'),()=>act('run',{candidate_id:candidate,request_id:crypto.randomUUID()}),busy||!candidate,true),
              h('h3',null,T('工作副本源码')),...Object.keys(task.files??{}).map(path=>btn(path,()=>act('read',{path}),busy))),
            task.active_operation&&btn(T('核对原构建操作'),()=>act('recover'),busy),
            task.status!=='restored'&&btn(T('清理并复核'),()=>act('cleanup'),busy),
            task.restored&&h('p',null,T('本任务工作区和容器已清理，证据记录保留。')),
            task.candidates.some(c=>c.source_archive)&&h('section',null,h('h3',null,T('候选源码归档')),h('p',{className:'infra-meta'},T('完整冻结源码保存在主控数据目录，服务器清理后仍可下载。')),...task.candidates.filter(c=>c.source_archive).map(c=>btn(T('下载 ')+c.candidate_id+T(' 源码归档'),()=>sourceBundle(c.candidate_id),busy))),
            task.source_archive_version&&task.candidates.some(c=>!c.source_archive)&&h('section',null,h('p',{role:'alert'},T('候选已冻结，但源码归档未确认；清理前需补齐。')),...task.candidates.filter(c=>!c.source_archive).map(c=>btn(T('归档 ')+c.candidate_id+T(' 源码'),()=>act('source-export',{candidate_id:c.candidate_id}),busy))),
            task.status==='prepared'&&h('p',{className:'infra-meta'},T('可以直接编辑并构建，也可打开任务对话，让智能体根据目标继续执行。准备工作区本身不会启动对话。')),
            source&&task.status==='prepared'&&!task.active_operation&&h('section',null,h('h3',null,source.path),h('textarea',{'aria-label':T('工作副本源码'),rows:15,value:source.content,disabled:busy,onChange:e=>setSource(s=>({...s,content:e.target.value}))}),btn(T('保存源码修改'),()=>act('write',{path:source.path,content:source.content,expected_sha256:source.sha256}),busy)),
            task.validation&&h('section',{'aria-label':T('工作区验收范围')},h('h3',null,T('验收范围')),
              h('p',null,T('最新冻结候选 ')+(task.validation.candidate_id??T('尚未创建'))+T(' · 登记构建检查：')+({passed:T('通过'),failed:T('失败'),not_run:T('未执行'),unsettled:T('需核对原操作'),unverified:T('证据未确认')}[task.validation.pipeline]??T('未确认'))),
              task.validation.working_copy_matches_candidate===false&&h('p',null,T('工作副本与该候选不同，需要冻结并构建新的修改。')),
              h('p',null,T('业务检查：')+verdict(task.validation.business_goal)+T(' · GPU数值：')+verdict(task.validation.gpu_numerical)+T(' · 算子性能：')+verdict(task.validation.operator_performance)),
              task.validation.operator_retest&&h('p',null,T('算子复测：')+retestLabels[task.validation.operator_retest]),
              task.validation.gpu_profile&&h(ProfileResults,{profile:task.validation.gpu_profile}),
              h('p',{className:'infra-meta'},T('推理服务：')+verdict(task.validation.inference_service)+T('。以上仅覆盖配方固定检查。')),
              h('p',null,T('实验清理：')+(task.validation.restoration==='passed'?T('已确认'):T('尚未确认')))),
            h('h3',null,T('构建与验证证据')),...task.results.map(r=>h('details',{key:r.operation_id,open:true},h('summary',null,r.candidate_id+' · '+(r.passed?T('登记构建检查通过'):T('登记构建检查失败'))),
              h('p',null,T('GPU 执行：')+(r.gpu_execution?T('是'):T('否'))+T(' · 冻结源码保持：')+(r.frozen_source_unchanged?T('是'):T('待核对'))),
              ...(r.steps??[]).map((s,i)=>h('section',{key:i},h('strong',null,s.stage+T(' · 退出码 ')+s.exit_code),h('pre',null,[s.stdout,s.stderr,s.error].filter(Boolean).join('\n')))),r.error&&h('pre',null,r.error))),
            btn(T('下载任务证据'),()=>{const blob=new Blob([JSON.stringify(task,null,2)],{type:'application/json'});const url=URL.createObjectURL(blob);const a=document.createElement('a');a.href=url;a.download='pilot-workbench-'+task.id+'.json';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000)},busy)))
      }
      function Editor({ assets, tasks, initial, onSave, onCancel, busy, resourceReview=false, saveBlocked=false }) {useLocale();
        const [plan, setPlan] = useState(initial ?? fresh(assets,undefined,resourceReview))
        const [matrixText,setMatrixText]=useState({input_lengths:plan.workload.input_lengths.join(','),concurrency:plan.workload.concurrency.join(',')})
        const [qualityPrompt,setQualityPrompt]=useState(''),[reference,setReference]=useState('')
        const [hashing,setHashing]=useState(false),[qualityError,setQualityError]=useState(''),hashInFlight=useRef(false)
        const qualityCases=plan.workload.quality_cases??[]
        const duplicate=qualityCases.some(row=>row.prompt===qualityPrompt)
        const pendingQuality=Boolean(qualityPrompt||reference||hashing)
        const tooLong=[qualityPrompt,reference].some(value=>value.length>4096||value.length>2048&&Array.from(value).length>2048)
        const canAdd=qualityCases.length<16&&qualityPrompt.trim()&&reference.trim()&&!tooLong&&!duplicate
        const updateQuality=rows=>setPlan(previous=>{
          const workload={...previous.workload}
          if(rows.length)workload.quality_cases=rows
          else delete workload.quality_cases
          return {...previous,workload}
        })
        const addQuality=async()=>{
          if(busy||hashInFlight.current||!canAdd)return
          hashInFlight.current=true
          setHashing(true)
          setQualityError('')
          try{
            const bytes=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(reference))
            const expected_sha256=Array.from(new Uint8Array(bytes),v=>v.toString(16).padStart(2,'0')).join('')
            updateQuality([...qualityCases,{prompt:qualityPrompt,expected_sha256}])
            setQualityPrompt('')
            setReference('')
          }catch{setQualityError(T('当前浏览器无法计算参考答案摘要。'))}
          finally{hashInFlight.current=false;setHashing(false)}
        }
        const set = (key, value) => setPlan(p => ({ ...p, [key]: value }))
        const section = (group, key, value) => setPlan(p => ({ ...p, [group]: { ...p[group], [key]: value } }))
        const setOptionalNumber=(key,value)=>setPlan(p=>{
          const serving={...p.serving}
          if(value==='')delete serving[key]
          else serving[key]=Number(value)
          return {...p,serving}
        })
        const text = (title, key, multiline = false) => h('label', null, title, h(multiline ? 'textarea' : 'input', { value: plan[key], required: true, minLength:multiline?5:2,maxLength:multiline?2400:80,onChange: e => set(key, e.target.value), rows: multiline ? 3 : undefined }))
        const number = (title, key, group, min, max) => h('label', null, title, h('input', { type: 'number', min, max, step: key === 'mem_fraction_static' ? 'any' : 1,
          ...(key==='mem_fraction_static'?{'aria-invalid':!!memoryIssue}:{}),value: group ? plan[group][key] : plan[key],
          onChange: e => group ? section(group, key, Number(e.target.value)) : set(key, Number(e.target.value)) }))
        const machine=assets.machines.find(m=>m.id===plan.machine_id)
        const memoryLimit=deploymentMemoryLimit(machine,resourceReview)
        const memoryIssue=memoryFractionIssue(plan.serving.mem_fraction_static??.18,machine,resourceReview)
        const {models,images}=deploymentAssets(assets,machine)
        const image=images.find(entry=>entry.id===plan.image_asset)
        const profiles=sourceProfiles(assets,machine,image)
        const source=profiles.find(p=>p.id===plan.engine_source_profile)
        const moduleProfile=source?.backend==='sglang-node-module'
        const attention=backends(image)
        const selectedAttention=plan.serving.attention_backend??'triton'
        const supportedAttention=attention.some(([value])=>value===selectedAttention)
        const resourceIssue=!machine?T('请在服务器与权限中登记目标机器。')
          :!models.length?T('此节点尚无已核验的模型，请在“模型与镜像”中准备模型。')
          :!models.some(model=>model.id===plan.model_asset)?T('请选择当前节点已核验的模型资产。')
          :!images.length?T('此节点尚无可选的推理镜像，请在“模型与镜像”中准备 SGLang 或 vLLM Docker 镜像。')
          :!image?T('请选择当前节点的 SGLang 或 vLLM Docker 镜像。')
          :memoryIssue?memoryIssue
          :plan.kind==='deploy_verify'&&plan.engine_source_profile&&!source?T('请重新选择当前节点与镜像支持的源码配方。')
          :plan.kind==='deploy_verify'&&moduleProfile&&!plan.workload.operator_profile?T('节点算子替换需要独立采样服务算子热点。')
          :!supportedAttention?T('请选择当前镜像支持的注意力后端。')
          :!machine.allowed_gpu_ids?.length&&!plan.gpu_ids.length?T('当前节点没有可直接选择的 GPU，请到“服务器与权限”申请任务配额。')
          :!plan.gpu_ids.length?T('请从当前节点的任务配额中选择 GPU。'):''
        const change=(key,value)=>{
          if(key==='kind'){setPlan(p=>({...p,kind:value,candidate_ids:[],workload:workloadForTarget(p,machine,image,value),target_task_id:value==='deploy_verify'?null:p.target_task_id}));return}
          if(key==='machine_id'){
            const nextMachine=assets.machines.find(m=>m.id===value)
            const {models:[model],images:[nextImage]}=deploymentAssets(assets,nextMachine)
            setPlan(p=>({...p,machine_id:nextMachine?.id??'',model_asset:model?.id??'',image_asset:nextImage?.id??'',gpu_ids:nextMachine?.allowed_gpu_ids??[],engine_source_profile:null,
              workload:workloadForTarget(p,nextMachine,nextImage,p.kind),serving:servingForImage(nextImage,p.serving,deploymentMemoryLimit(nextMachine,resourceReview))}));return
          }
          if(key==='image_asset'){
            const nextImage=images.find(entry=>entry.id===value)
            setPlan(p=>({...p,image_asset:nextImage?.id??'',engine_source_profile:sourceProfiles(assets,machine,nextImage).some(r=>r.id===p.engine_source_profile)?p.engine_source_profile:null,
              workload:workloadForTarget(p,machine,nextImage,p.kind),serving:servingForImage(nextImage,p.serving,memoryLimit)}));return
          }
          set(key,value)
        }
        const select = (title, key, entries) => {
          const selected=entries.some(([id])=>id===plan[key])
          return h('label', null, title, h('select', { value: selected?plan[key]:'', disabled: !entries.length||plan.kind!=='deploy_verify'&&['machine_id','model_asset','image_asset'].includes(key), onChange:e=>change(key,e.target.value) },
            !selected&&h('option',{value:'',disabled:true},'—'),...entries.map(([v,t]) => h('option', { key: v, value: v }, t))))
        }
        const targets = tasks.filter(v => v.task.plan.kind === 'deploy_verify' && v.candidates.length > 0)
        const editableServing = !['test','compare'].includes(plan.kind)
        const target = tasks.find(v => v.task.id === plan.target_task_id)
        return h('form', { className: 'infra-card infra-editor', onSubmit: e => { e.preventDefault(); if(!busy&&!resourceIssue&&!saveBlocked&&!pendingQuality&&!hashInFlight.current)onSave(plan) } },
          h('h2', null, initial ? T('编辑任务方案') : T('新建推理任务')),
          h('p', null, T('业务对象是整台服务器。任务设备仅从已授权配额选择；保存方案后再开始执行。')),
          h('div', { className: 'infra-form-grid' }, text(T('任务名称'), 'title'), select(T('业务类型'), 'kind', resourceReview ? [['deploy_verify',kinds.deploy_verify]] : Object.entries(kinds))), text(T('业务目标'), 'goal', true),
          h('details',null,h('summary',null,T('质量验收样本')+' · '+(qualityCases.length||T('默认四题'))),
            h('p',{className:'infra-meta'},T('可添加 1–16 个业务问题。每道题要求模型正常结束，输出与参考答案逐字一致，包括空格和换行。留空使用默认四题。')),
            ...qualityCases.map((row,index)=>h('div',{key:row.prompt,className:'infra-actions'},h('span',null,row.prompt),
              btn(T('移除样本'),()=>updateQuality(qualityCases.filter((_,i)=>i!==index)),busy||hashing))),
            h('label',null,T('业务问题'),h('textarea',{'aria-label':T('业务问题'),rows:2,value:qualityPrompt,disabled:busy||hashing||qualityCases.length>=16,onChange:e=>setQualityPrompt(e.target.value)})),
            h('label',null,T('期望的完整回复'),h('textarea',{'aria-label':T('期望的完整回复'),rows:2,value:reference,disabled:busy||hashing||qualityCases.length>=16,onChange:e=>setReference(e.target.value)})),
            btn(T('添加验收样本'),addQuality,busy||hashing||!canAdd),
            duplicate&&h('p',{role:'alert'},T('该问题已在样本集中。')),
            tooLong&&h('p',{role:'alert'},T('每个问题和参考答案各限 2048 个字符。')),
            pendingQuality&&h('p',{className:'infra-meta'},T('请添加当前样本，或清空两个输入框后保存方案。')),
            qualityError&&h('p',{role:'alert'},qualityError)),
          plan.kind !== 'deploy_verify' && h('label', null, T('目标部署任务'), h('select', { required: true, value: plan.target_task_id ?? '', onChange: e => {
            const t = tasks.find(v => v.task.id === e.target.value)?.task
            if (t) setPlan(p => ({ ...p, target_task_id: t.id, machine_id: t.plan.machine_id, gpu_ids: t.plan.gpu_ids, model_asset: t.plan.model_asset,
              image_asset: t.plan.image_asset, engine_source_profile:t.plan.engine_source_profile??null, candidate_ids: [], serving: t.plan.serving }))
          } }, h('option', { value: '' }, T('选择已登记部署')), ...targets.map(v => h('option', { key: v.task.id, value: v.task.id }, v.task.plan.title)))),
          plan.kind === 'compare' && h('fieldset', null, h('legend', null, T('比较两个已有候选')), ...(target?.candidates ?? []).map(c => h('label', { className: 'infra-check', key: c.id },
            h('input', { type: 'checkbox', checked: plan.candidate_ids.includes(c.id), disabled: !plan.candidate_ids.includes(c.id)&&plan.candidate_ids.length>=2, onChange: e => set('candidate_ids', e.target.checked ? [...plan.candidate_ids,c.id] : plan.candidate_ids.filter(id => id !== c.id)) }), c.id + ' · ' + c.reason))),
          h('div', { className: 'infra-form-grid' }, select(T('目标机器'), 'machine_id', assets.machines.map(m => [m.id,m.label ?? m.id])),
            select(T('模型资产'), 'model_asset', models.map(m => [m.id,m.label ?? m.id])), select(T('Docker引擎镜像'), 'image_asset', images.map(m => [m.id,m.label ?? m.id])),
            select(T('协作偏好'), 'strategy', [['auto',T('按证据选择（默认）')],['single',T('单主控')],['multi',T('专家协作')]]),
            h('p',{className:'infra-meta'},T('默认auto由Pilot主控处理；按需请Infra或Repo专家，跨层问题可先后使用两位专家。'))),
          resourceIssue&&h('p',{className:'infra-meta',role:'status'},resourceIssue),
          (profiles.length>0||plan.engine_source_profile)&&h('label',null,T('任务内引擎源码配方'),h('select',{
            value:plan.engine_source_profile??'',disabled:plan.kind!=='deploy_verify',onChange:e=>{
              const chosen=profiles.find(p=>p.id===e.target.value)
              setPlan(p=>({...p,engine_source_profile:chosen?.id??null,workload:chosen?.backend==='sglang-node-module'?{...p.workload,operator_profile:true}:p.workload}))
            }},h('option',{value:''},T('使用登记环境原版')),...(plan.engine_source_profile&&!source?[h('option',{key:plan.engine_source_profile,value:plan.engine_source_profile,disabled:true},plan.engine_source_profile)]:[]),
            ...profiles.map(p=>h('option',{key:p.id,value:p.id},p.label+' · '+p.version)))),
          h('fieldset', null, h('legend', null, T('本任务执行配额')), ...(machine?.allowed_gpu_ids ?? []).map(id => h('label', { className: 'infra-check', key: id }, h('input', {
            type: 'checkbox', disabled:plan.kind!=='deploy_verify', checked: plan.gpu_ids.includes(id), onChange: e => set('gpu_ids', e.target.checked ? [...plan.gpu_ids,id] : plan.gpu_ids.filter(n => n !== id)) }), 'GPU ' + id))),
          h('details', null, h('summary', null, editableServing ? T('引擎、负载与预算') : T('负载、验收与预算')),
            !editableServing && h('p',null,T('部署参数取自冻结候选；此任务只修改测试负载、验收要求和预算。')),
            editableServing&&image?.engine==='vllm'&&h(ParallelFields,{key:plan.image_asset,value:plan.serving.parallel,devices:plan.gpu_ids.length,busy,change:layout=>setPlan(p=>{
              const serving={...p.serving};if(layout)serving.parallel=layout;else delete serving.parallel
              if(!layout||layout.enable_expert_parallel||[layout.pipeline_parallel_size,layout.prefill_context_parallel_size,layout.decode_context_parallel_size].some(n=>n>1))delete serving.prefill_token_budget
              return {...p,serving}
            })}),
            editableServing&&supportsPrefillBudget(image)&&plan.serving.disable_cuda_graph&&plan.serving.parallel&&!plan.serving.parallel.enable_expert_parallel&&
              ![plan.serving.parallel.pipeline_parallel_size,plan.serving.parallel.prefill_context_parallel_size,plan.serving.parallel.decode_context_parallel_size].some(n=>n>1)&&
              h('label',null,T('vLLM 分块预填充每步 token 预算'),h('input',{type:'number',min:256,max:16384,step:1,
                value:plan.serving.prefill_token_budget??'',placeholder:T('沿用镜像默认值'),onChange:e=>setOptionalNumber('prefill_token_budget',e.target.value)}),
                h('small',null,T('适用于 CUDA vLLM 0.10.2 eager。填写后固定最多 16 条在途序列，并用负载中最长的输入核对实际分块。'))),
            h('div', { className: 'infra-form-grid' }, editableServing && number(T('上下文长度'),'context_length','serving',512,32768), editableServing && number(image?.engine==='vllm'?T('GPU显存利用率'):T('静态显存比例'),'mem_fraction_static','serving',.05,memoryLimit),
              editableServing && number(T('质量探针最大输出'),'max_new_tokens','serving',8,1024), number(T('每组请求数'),'requests_per_case','workload',2,32),
              number(T('性能输出长度'),'max_new_tokens','workload',8,512), number(T('请求超时（秒）'),'timeout_seconds','workload',5,300),
              h('label',null,T('请求波次间隔（毫秒，可留空）'),h('input',{type:'number',min:10,max:2000,value:plan.workload.burst_interval_ms??'',
                onChange:e=>section('workload','burst_interval_ms',e.target.value===''?null:Number(e.target.value))})),
              plan.kind==='deploy_verify'&&supportsServiceProfile(machine,image)&&h('label',null,h('input',{type:'checkbox',disabled:moduleProfile&&plan.workload.operator_profile,checked:plan.workload.operator_profile??false,
                onChange:e=>section('workload','operator_profile',e.target.checked)}),T('独立采样服务算子热点')),
              h('label',null,T('性能输入与缓存'),h('select',{value:plan.workload.cache_mode??'cold',onChange:e=>section('workload','cache_mode',e.target.value)},h('option',{value:'cold'},T('独立输入（默认）')),h('option',{value:'warm_prefix'},T('重复前缀预热')))),
              number(T('输入集种子'),'seed','workload',0,4294967295),
              number(T('任务时限（秒）'),'deadline_seconds',null,120,14400),
              h('label', null, T('累计 token 预算（空值表示无累计上限）'), h('input', { type: 'number', min: 1000, value: plan.max_tokens ?? '', onChange: e => set('max_tokens', e.target.value === '' ? null : Number(e.target.value)) })),
              h('label', null, T('TTFT P95 目标（毫秒，可留空）'), h('input', { type: 'number', min: 1, value: plan.ttft_slo_ms ?? '', onChange: e => set('ttft_slo_ms', e.target.value === '' ? null : Number(e.target.value)) })),
              editableServing && h('label', null, T('注意力后端'), h('select', { value: supportedAttention?selectedAttention:'', disabled:!attention.length, onChange: e => section('serving','attention_backend',e.target.value) }, !supportedAttention&&h('option',{value:'',disabled:true},'—'),...attention.map(([value,label])=>h('option',{key:value,value},label)))),
              editableServing && h('label', null, T('JIT 编译并发（1–4，可留空）'), h('input', { type:'number', min:1, max:4, step:1, value:plan.serving.jit_compile_jobs??'', onChange:e=>section('serving','jit_compile_jobs',e.target.value===''?null:Number(e.target.value)) })),
              editableServing && image && (image.engine??'sglang')==='sglang' && h('label',null,T('最大在途请求数'),h('input',{type:'number',min:1,max:256,step:1,
                value:plan.serving.max_running_requests??'',placeholder:T('沿用镜像默认值'),onChange:e=>setOptionalNumber('max_running_requests',e.target.value)})),
              editableServing && image && (image.engine??'sglang')==='sglang' && h('label',null,T('SGLang KV 缓存页大小'),h('select',{'aria-label':T('SGLang KV 缓存页大小'),value:plan.serving.page_size??'',onChange:e=>setOptionalNumber('page_size',e.target.value==='1'?'1':'')},h('option',{value:''},T('沿用镜像默认值')),h('option',{value:'1'},'1 token'))),
              ...[[T('输入 token 长度'),'input_lengths',16,16384],[T('并发数'),'concurrency',1,16]].map(([title,key,min,max]) => h('label',{key}, title + T('（中英文逗号分隔）'),h('input',{value:matrixText[key],required:true,onChange:e=>{
                const raw=e.target.value,parts=raw.split(/[,，]/).map(v=>v.trim()),values=parts.map(Number)
                const valid=parts.length>=1&&parts.length<=4&&parts.every(v=>/^\d+$/.test(v))&&values.every(v=>Number.isInteger(v)&&v>=min&&v<=max)&&new Set(values).size===values.length
                setMatrixText(previous=>({...previous,[key]:raw}))
                e.target.setCustomValidity(valid?'':title+T('需为1–4个不重复整数，范围')+min+'–'+max+'。')
                if(valid)section('workload',key,values)
              }}))),
              editableServing && h('label', null, T('停止词（每行一个）'), h('textarea', { value: plan.serving.stop.join('\n'), onChange: e => section('serving','stop',e.target.value.split('\n').filter(Boolean)) }))),
            editableServing && h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:plan.serving.disable_cuda_graph,onChange:e=>{
              const checked=e.target.checked
              setPlan(p=>{const serving={...p.serving,disable_cuda_graph:checked};if(!checked)delete serving.prefill_token_budget;return {...p,serving}})
            }}),T('禁用 CUDA graph')),
            h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:plan.performance_required,onChange:e=>set('performance_required',e.target.checked)}),T('性能矩阵作为必选验收'))),
          h('div',{className:'infra-actions'},h('button',{type:'submit',disabled:busy||!!resourceIssue||saveBlocked||pendingQuality,className:'infra-primary'},T('保存方案')),btn(T('返回'),onCancel,busy||hashing)))
      }
      function EnginePanel({view,busy,run,canDeploy=true}) {useLocale();
        const {task:t,engine_source:source}=view,s=t.state
        const [path,setPath]=useState('sglang/srt/layers/sampler.py'),[start,setStart]=useState(1),[read,setRead]=useState(null),[query,setQuery]=useState(''),[matches,setMatches]=useState(null),[old,setOld]=useState(''),[replacement,setReplacement]=useState(''),[reason,setReason]=useState('')
        if(!source)return null
        const permitted=canDeploy&&source.manual_mutation&&view.authority?.valid!==false&&!s.active_job
        const editable=permitted&&s.status==='running'&&s.execution_mode==='manual'&&!s.owner_optimization_id&&t.plan.kind==='deploy_verify'
        const rows=source.candidates??[]
        const action=(method,args)=>run(method,args)
        const readFile=async(p=path)=>{setPath(p);const value=await action('engine-source-read',{path:p,start_line:Number(start),max_lines:100});if(value)setRead(value)}
        return h('section',{className:'infra-card'},h('h3',null,T('引擎源码与制品')),h('p',null,source.profile+' · '+source.file_count+T(' 个文件 · ')+(source.prepared?T('已准备'):T('尚未准备'))),
          h('p',{className:'infra-meta'},T('当前配方修复 SGLang Python 引擎源码。冻结、构建、实际加载和独立验收分别记录。')+(s.execution_mode==='manual'?T('当前由你手动操作；任务运行时可交回智能体执行。'):T('智能体与手动入口使用同一份任务和证据。'))),
          source.error&&h('p',{className:'infra-error'},source.error),
          permitted&&['draft','paused','failed','running'].includes(s.status)&&s.execution_mode!=='manual'&&btn(T('进入手动操作'),()=>action('engine-manual',{request_id:crypto.randomUUID(),expected_revision:t.revision}),busy),
          editable&&!source.prepared&&btn(T('准备任务源码'),()=>action('engine-source-prepare',{}),busy,true),
          editable&&btn(T('交回智能体执行'),()=>action('engine-agent',{}),busy),
          source.prepared&&h('details',null,h('summary',null,T('读取、搜索与精确修改')),
            h('label',null,T('源码路径'),h('input',{value:path,onChange:e=>setPath(e.target.value)})),h('label',null,T('起始行'),h('input',{type:'number',min:1,value:start,onChange:e=>setStart(e.target.value)})),btn(T('读取源码'),()=>readFile(),busy),
            h('label',null,T('搜索内容'),h('input',{value:query,onChange:e=>setQuery(e.target.value)})),btn(T('搜索'),async()=>{const v=await action('engine-source-search',{text:query,limit:30});if(v)setMatches(v)},busy||query.length<2),
            matches&&h('div',null,...matches.matches.map((m,i)=>btn(m.path+':'+m.line+' '+m.text,()=>{setStart(m.line);setPath(m.path)},busy))),
            read&&h('div',null,h('p',{className:'infra-meta'},read.path+' · SHA256 '+read.sha256),h('pre',null,read.content)),
            editable&&read&&read.path===path&&h('div',null,h('label',null,T('唯一原文片段'),h('textarea',{value:old,rows:4,onChange:e=>setOld(e.target.value)})),h('label',null,T('替换片段'),h('textarea',{value:replacement,rows:4,onChange:e=>setReplacement(e.target.value)})),btn(T('保存精确补丁'),async()=>{const v=await action('engine-source-patch',{path,expected_sha256:read.sha256,old_text:old,new_text:replacement});if(v){setMatches(null);await readFile()}},busy||!old))),
          editable&&source.prepared&&h('div',null,h('label',null,T('候选说明'),h('input',{value:reason,onChange:e=>setReason(e.target.value)})),btn(T('冻结源码候选'),()=>action('candidate',{request_id:crypto.randomUUID(),parent_id:rows.at(-1)?.candidate_id??null,reason,serving:t.plan.serving}),busy||reason.length<5||s.repairs>=3,true)),
          ...rows.map(c=>h('div',{key:c.candidate_id,className:'infra-evidence'},h('strong',null,c.candidate_id+' · '+({not_built:T('未构建'),passed:T('构建通过'),failed:T('构建失败'),unverified:T('制品待核对'),running:T('构建中'),submitted:T('等待构建'),cancelled:T('构建已取消')}[c.build]??c.build)),h('p',{className:'infra-meta'},T('源码 ')+c.source_digest+T(' · 修改：')+(c.changed_files.join('、')||T('原始基线'))),c.error&&h('p',{className:'infra-error'},c.error),
            c.artifact&&h('details',null,h('summary',null,T('制品与审批身份')),h('pre',null,JSON.stringify({artifact:c.artifact,review_digest:c.review_digest,decision:c.decision},null,2))),
            editable&&['not_built','failed','cancelled'].includes(c.build)&&btn(T('构建并离线安装'),()=>action('engine-build',{candidate_id:c.candidate_id}),busy),
            permitted&&c.build==='passed'&&!c.decision&&h('div',null,h('p',null,T('审阅上述源码和制品后，批准此确切候选在本任务隔离运行。')),btn(T('批准此制品'),()=>action('engine-decision',{candidate_id:c.candidate_id,expected_digest:c.review_digest,decision:'allowed-once'}),busy,true),btn(T('拒绝制品'),()=>action('engine-decision',{candidate_id:c.candidate_id,expected_digest:c.review_digest,decision:'rejected'}),busy)),
            editable&&c.build==='passed'&&c.decision==='allowed-once'&&btn(c.active?T('核对已加载制品'):T('加载此制品'),()=>action('launch',{candidate_id:c.candidate_id}),busy),
            editable&&c.build==='passed'&&c.active&&btn(T('独立验收此制品'),()=>action('test',{candidate_id:c.candidate_id}),busy),
            permitted&&c.build==='passed'&&c.decision==='allowed-once'&&!c.active&&['running','completed'].includes(s.status)&&s.experiments.some(r=>r.candidate_id===c.candidate_id&&r.passed)&&btn(T('回滚并重新验收'),()=>action('engine-rollback',{candidate_id:c.candidate_id}),busy))),
          editable&&view.current_acceptance?.current&&s.experiments.at(-1)?.passed&&rows.some(c=>c.active&&c.build==='passed'&&c.decision==='allowed-once')&&btn(T('确认当前验收并交付'),()=>action('engine-finish',{}),busy,true),
          s.experiments.at(-1)?.identity?.engine_loaded&&h('details',null,h('summary',null,T('实际加载证据')),h('pre',null,JSON.stringify(s.experiments.at(-1).identity,null,2))))
      }
      function measurementNumber(value){return Number.isFinite(value)?String(Number(value.toPrecision(6))):'—'}
      function deploymentJobs(task){
        if(task?.plan?.kind!=='deploy_verify'||task.plan.target_task_id||task.plan.engine_source_profile)return []
        return (task.state?.experiments??[]).filter(row=>row?.candidate_id&&!row.rollback&&/^[a-f0-9]{32}$/.test(row.job_id))
      }
      const deploymentComparisonReasons=localizedMap({
        parallel_execution_unverified:'缺少此布局的逐 rank 执行原件。',
        same_job:'两侧选择了同一个作业。',job_not_found:'未找到验收作业。',job_not_eligible:'作业并非普通单机部署已完成的独立验收。',
        evidence_missing:'缺少可读取的原始证据。',evidence_changed:'验收原件与结算记录不符。',approval_mismatch:'无法匹配实验时的授权、配额和节点快照。',
        device_mismatch:'设备型号、驱动或物理卡的对应关系不符。',unsupported_runtime:'运行环境缺少本次对照所需的引擎或采集能力。',
        asset_mismatch:'模型、镜像或依赖与冻结记录不符。',runtime_evidence_missing:'缺少当前运行时与模型的导入核验。',
        configuration_mismatch:'受测参数之外的部署配置、配额或请求协议不一致。',quality_failed:'质量检查未通过',
        incomplete_measurements:'成功请求或计时样本不足',workload_mismatch:'负载组或逐请求输入与冻结方案不符。',quality_set_mismatch:'两次验收使用的业务样本集不同。',
        concurrency_unverified:'客户端请求的重叠时段未能证明达到目标并发。',
        launch_mismatch:'无法将验收作业与原启动容器、设备和命令匹配。',candidate_mismatch:'冻结候选或适配器与实验原件不符。',
        node_mismatch:'实验节点或节点启动身份不同。',runtime_mismatch:'两轮引擎、依赖或设备接入配置不同。',
        same_layout:'两次作业使用相同的设备布局和预填充预算。',reused_evidence:'两轮使用了同一容器或客户端请求回执。',
      })
      function deploymentComparisonTable(report){
        const number=measurementNumber
        const rows=[
          ['成功/总请求',side=>number(side.successful)+' / '+number(side.attempted)],
          ...(report.cases.some(group=>group.baseline?.peak_client_concurrency!=null||group.candidate?.peak_client_concurrency!=null)?
            [['客户端在途请求峰值',side=>number(side.peak_client_concurrency)]]:[]),
          ['实测分配卡数',side=>number(side.gpu_count)],['首 token 延迟 P95 (ms)',side=>number(side.ttft_p95_ms)],
          ['请求延迟 P95 (ms)',side=>number(side.latency_p95_ms)],['输出 token/s',side=>number(side.output_tokens_per_second)],
          ['每个成功请求的 GPU·秒',side=>number(side.gpu_seconds_per_success)],
        ]
        return report.cases.map(group=>h('div',{className:'infra-table',key:[group.input_length,group.expected_output_tokens,group.concurrency].join('/')},
          h('table',null,h('caption',null,T('输入 / 输出 token')+' '+number(group.input_length)+' / '+number(group.expected_output_tokens)+' · '+T('并发')+' '+number(group.concurrency)),
            h('thead',null,h('tr',null,...['指标','基线','候选'].map(label=>h('th',{key:label,scope:'col'},T(label))))),
            h('tbody',null,...rows.map(([label,value])=>h('tr',{key:label},h('th',{scope:'row'},T(label)),
              ...['baseline','candidate'].map(side=>h('td',{key:side},value(group[side]??{})))))))))
      }
      function DeploymentComparison({task,candidate,tasks}){useLocale()
        const [selection,setSelection]=useState(''),[state,setState]=useState(null),pending=useRef(null)
        const choices=tasks.filter(entry=>entry.task?.id&&entry.task.id!==task.id).flatMap(({task:other})=>
          deploymentJobs(other).map(job=>({task:other,job})))
        const baseline=choices.find(row=>row.job.job_id===selection)
        const binding=baseline?JSON.stringify([task.id,candidate.job_id,candidate.candidate_id,baseline.task.id,selection,baseline.job.candidate_id]):null
        useEffect(()=>{setState(null);return ()=>{pending.current=null}},[binding])
        const selected=binding&&state?.binding===binding?state:null,report=selected?.report
        async function compare(){
          if(!baseline||pending.current)return
          const request={binding}
          pending.current=request;setState({...request,loading:true})
          try{
            const result=await rpc('compare-deployments',{baseline_job_id:selection,candidate_job_id:candidate.job_id})
            if(pending.current!==request)return
            const paired=result?.status==='paired_observation'
            const matches=(side,owner,job)=>side?.job_id===job.job_id&&
              ((!paired&&side.task_id==null)||side.task_id===owner.id)&&
              ((!paired&&side.candidate_id==null)||side.candidate_id===job.candidate_id)
            if((!paired&&result?.status!=='not_comparable')||!matches(result.baseline,baseline.task,baseline.job)||
              !matches(result.candidate,task,candidate)||!Array.isArray(result.cases)||(paired&&!result.cases.length)||
              !result.cases.every(row=>row&&typeof row==='object'))
              throw new Error('返回的测量回执与当前选择不一致。请重新读取。')
            setState({...request,report:result})
          }catch(error){if(pending.current===request)setState({...request,error:error.message})}
          finally{if(pending.current===request)pending.current=null}
        }
        return h('section',{className:'infra-card'},h('h3',null,T('比较单机部署作业')),
          h('p',null,T('候选作业')+' · ',h('code',null,candidate.job_id)),
          choices.length?h('p',null,T('选择同一节点、相同负载且布局或 vLLM 预填充预算不同的部署作业。')):null,
          choices.length?h('div',{className:'infra-actions'},h('label',null,T('基线作业'),
            h('select',{value:baseline?selection:'',onChange:e=>{pending.current=null;setState(null);setSelection(e.target.value)}},
              h('option',{value:''},T('选择另一个部署任务的验收作业')),...choices.map(({task:other,job})=>
                h('option',{key:job.job_id,value:job.job_id},other.plan.title+' · '+job.job_id)))),
            btn(T('比较原始验收结果'),compare,!baseline||Boolean(selected?.loading))):
            h('p',null,T('尚无其他单机部署的独立验收作业。')),
          selected?.loading&&h('p',{role:'status'},T('正在核对两份验收原件。')),
          selected?.error&&h('p',{role:'alert'},domainDiagnostic(selected.error)),
          report&&h('div',null,h('strong',null,T(report.status==='paired_observation'?'同负载实测对照':'不满足对照条件')),
            report.reason&&h('p',null,['baseline','candidate'].includes(report.side)&&T(report.side==='baseline'?'基线':'候选')+' · ',
              deploymentComparisonReasons[report.reason]??T('未能核对两份验收原件。')+' ('+report.reason+')'),
            ...['baseline','candidate'].map(key=>{const side=report[key];return h('p',{key},T(key==='baseline'?'基线':'候选')+' · ',h('code',null,side.job_id),
              ' · TP '+measurementNumber(side.tp_size)+' · GPU '+measurementNumber(side.gpu_count),
              side.quality&&' · '+T('质量检查')+' '+measurementNumber(side.quality.passed)+'/'+measurementNumber(side.quality.attempted))}),
            ...deploymentComparisonTable(report),
            ...['baseline','candidate'].map(key=>report[key].prefill_measurement&&h(PrefillMeasurement,{key,title:T(key==='baseline'?'基线':'候选'),value:report[key].prefill_measurement})),
            ...['baseline','candidate'].map(key=>report[key].pcp_measurement&&h(PcpMeasurement,{key:'pcp-'+key,title:T(key==='baseline'?'基线':'候选'),value:report[key].pcp_measurement,budgets:report[key].rank_budgets})),
            ...['baseline','candidate'].map(key=>report[key].expert_routing&&h(ExpertRouting,{key:'ep-'+key,title:T(key==='baseline'?'基线':'候选'),rows:report[key].expert_routing})),
            report.cases.length>0&&h('p',{className:'infra-meta'},T('时延由客户端计时。GPU·秒只计正式测量批次的分配卡时。比较分位数时请同时查看成功样本数。'),
              report.rank_execution_verified===false&&' '+T('各 TP rank 的独立执行仍待核验。'))))
      }
      function PrefillMeasurement({value,title}) {
        if(!value)return null
        return h('details',null,h('summary',null,[title,T('分块预填充实测')].filter(Boolean).join(' · ')),
          h('p',null,T('vLLM 分块预填充每步 token 预算')+' · '+value.prefill_token_budget),
          h('p',null,T('各步实际输入 token 数')+' · '+value.prefill_chunk_lengths.join(' / ')),
          h('p',null,T('各 rank 预填充分配器峰值（字节）')+' · '+value.prefill_allocator_peak_bytes_by_rank.join(' / ')),
          h('p',null,T('各 rank 的 TP 集合操作输入（字节）')+' · '+value.prefill_tp_collective_input_bytes_by_rank.join(' / ')),
          h('p',{className:'infra-meta'},T('通信计数覆盖前向期间 TP 组完成的 all-reduce、all-gather 和 reduce-scatter。')))
      }
      function PcpMeasurement({value,budgets,title}){
        useLocale()
        if(!value)return null
        const valid=value.input_tokens===32&&value.output_tokens===2&&value.decode_owner_rank===0&&
          Number.isSafeInteger(value.replicated_kv_layers)&&value.replicated_kv_layers>0&&
          Array.isArray(value.kv_replica_ranks)&&value.kv_replica_ranks.length===2&&value.kv_replica_ranks.every((r,i)=>r===i)&&
          Array.isArray(value.cache_sha256_by_phase)&&value.cache_sha256_by_phase.length===2&&value.cache_sha256_by_phase.every(evidenceSha)&&
          Array.isArray(budgets)&&budgets.length===2&&budgets.every((b,i)=>b?.rank===i&&Number.isSafeInteger(b.allocated_kv_bytes)&&
            Number.isSafeInteger(b.required_kv_bytes)&&b.allocated_kv_bytes>=b.required_kv_bytes&&b.required_kv_bytes>0)
        return h('details',null,h('summary',null,[title,T('Prefill 上下文并行实测')].filter(Boolean).join(' · ')),
          valid?h('div',null,h('p',null,T('探针输入／输出 token')+' · 32 / 2'),
            h('p',null,T('两卡均已核对的 KV 层数')+' · '+value.replicated_kv_layers),
            ...budgets.map(b=>h('p',{key:b.rank},'Rank '+b.rank+' · '+T('已分配／负载所需 KV 字节')+' · '+b.allocated_kv_bytes+' / '+b.required_kv_bytes))):
            h('p',null,T('缺测')))
      }
      const expertRoutingReasons=localizedMap({different_router_counts:'各 rank 的路由计数不一致',router_sample_coverage:'路由计数未覆盖采样输入',
        router_detail_missing:'回执缺少逐 token 的专家选择明细',router_selection_calls:'采样阶段未观测到唯一一次专家选择',
        different_token_routes:'各 rank 为同一 token 选择的专家不同',invalid_router_selection:'专家选择的形状或逐 token 摘要无效'})
      function ExpertRouting({rows,title}) {
        useLocale()
        if(!Array.isArray(rows)||!rows.length)return null
        const integerBetween=(value,low,high)=>Number.isSafeInteger(value)&&value>=low&&value<=high
        return h('details',null,h('summary',null,[title,T('采样层的专家路由')].filter(Boolean).join(' · ')),
          ...rows.filter(row=>row&&Number.isSafeInteger(row.layer)).map(row=>{
            const label='PP '+row.pipeline_rank+' · '+row.phase+' · '+T('层')+' '+row.layer
            const detailed=evidenceSha(row.routes_sha256)&&integerBetween(row.tokens,1,128)&&integerBetween(row.expert_count,1,65536)&&
              integerBetween(row.active_experts,1,row.expert_count)&&integerBetween(row.top_k,1,row.active_experts)&&
              integerBetween(row.assignments,1,8192)&&row.tokens*row.top_k===row.assignments&&
              integerBetween(row.max_expert_assignments,1,row.tokens)&&integerBetween(row.hottest_expert_count,1,row.active_experts)
            if(row.status!=='observed'||!detailed||!Array.isArray(row.ranks)||!Array.isArray(row.hottest_expert_ids)||
              row.hottest_expert_ids.length!==Math.min(8,row.hottest_expert_count)||
              !row.hottest_expert_ids.every((id,i,ids)=>integerBetween(id,0,row.expert_count-1)&&(!i||ids[i-1]<id))||
              !integerBetween(row.ranks.length,1,8)||!row.ranks.every(rank=>rank&&integerBetween(rank.rank,0,7)&&
                Number.isSafeInteger(rank.gpu_id)&&rank.gpu_id>=0&&integerBetween(rank.assignments,0,row.assignments))||
              new Set(row.ranks.map(rank=>rank.rank)).size!==row.ranks.length||new Set(row.ranks.map(rank=>rank.gpu_id)).size!==row.ranks.length||
              row.ranks.reduce((total,rank)=>total+rank.assignments,0)!==row.assignments)
              return h('p',{key:label},label+' · '+(Object.hasOwn(expertRoutingReasons,row.reason)?expertRoutingReasons[row.reason]:
                row.status==='observed'&&!('routes_sha256' in row)?expertRoutingReasons.router_detail_missing:expertRoutingReasons.invalid_router_selection))
            return h('div',{key:label},h('p',null,label+' · '+T('活跃专家')+' '+row.active_experts+' / '+row.expert_count),
              h('p',null,T('采样 token 数')+' '+row.tokens+' · '+T('每个 token 选择的专家数')+' '+row.top_k),
              h('p',null,T('最忙专家')+' '+row.hottest_expert_ids.join(', ')+(row.hottest_expert_count>row.hottest_expert_ids.length?'…':'')+
                ' · '+T('单个最忙专家的分配次数')+' '+row.max_expert_assignments+' / '+row.assignments),
              h('p',null,row.ranks.map(rank=>'Rank '+rank.rank+' / GPU '+rank.gpu_id+' · '+rank.assignments).join(' | ')))
          }),h('p',{className:'infra-meta'},T('统计同一次前向在该层观测到的专家选择。同一 token 可以选中多个专家。')))
      }
      function RankActivity({ranks}) {
        useLocale()
        const rows=(ranks??[]).flatMap(rank=>(rank.phases??[]).filter(phase=>phase.cuda_activity).map(phase=>{
          const {window_ns,active_ns,gap_ns,status,scope}=phase.cuda_activity
          const verified=status==='observed'&&scope==='rank_forward_to_device_sync'&&[window_ns,active_ns,gap_ns].every(Number.isSafeInteger)&&
            active_ns>0&&gap_ns>=0&&window_ns===active_ns+gap_ns
          const label='Rank '+rank.rank+' / GPU '+rank.gpu_id+' / '+phase.phase
          const values=verified?[window_ns,active_ns,gap_ns].map(ns=>(ns/1e6).toFixed(3)).concat((gap_ns/window_ns*100).toFixed(1)+'%'):[T('缺测'),'—','—','—']
          return h('tr',{key:label},h('th',{scope:'row'},label),...values.map((value,i)=>h('td',{key:i},value)))
        }))
        if(!rows.length)return null
        return h('div',{className:'infra-table'},h('table',null,h('caption',null,T('逐 rank 的 CUDA 活动')),h('thead',null,h('tr',null,
          ...['Rank / GPU',T('前向窗口（ms）'),T('活跃（ms）'),T('空档（ms）'),T('空档占比')].map(title=>h('th',{key:title},title)))),h('tbody',null,...rows)),
          h('p',{className:'infra-meta'},T('窗口从该 rank 调用前向到设备同步完成。重叠的 CUDA 活动只计一次，空档包含调度和采样开销。')))
      }
      function WorkloadEfficiency({cases}) {
        const withSlo=cases.some(c=>c.ttft_goodput),withGPU=cases.some(c=>Number.isInteger(c.allocated_gpu_count)&&c.allocated_gpu_count>0)
        if(!withSlo&&!withGPU)return null
        const columns=withSlo?[['ttft_slo_ms','首 token 目标 (ms)'],['met','目标内完成'],['exceeded','超过目标'],
          ['unmeasured','缺少计时'],['failed','请求失败'],['requests_per_second','每秒达标请求']]:[]
        if(withGPU)columns.push(['allocated_gpu_count','实测分配卡数'],['gpu_seconds_per_success','每个成功请求的 GPU·秒'])
        const title=withGPU?(withSlo?'目标达成与资源效率':'实测资源效率'):'首 token 目标达成情况'
        return h('div',{className:'infra-table'},h('table',null,h('caption',null,T(title)),
          h('thead',null,h('tr',null,h('th',{scope:'col'},T('输入/并发')),...columns.map(([key,label])=>h('th',{key,scope:'col'},T(label))))),
          h('tbody',null,...cases.map(c=>h('tr',{key:c.input_length+'-'+c.concurrency},
            h('th',{scope:'row'},c.input_length+' / '+c.concurrency),...columns.map(([key])=>{
              const value=key==='allocated_gpu_count'||key==='gpu_seconds_per_success'?c[key]:c.ttft_goodput?.[key]
              return h('td',{key},measurementNumber(value))
            }))))))
      }
      function comparisonDetails(comparison){
        if(!comparison?.status)return null
        const reasons=localizedMap({quality_gate_failed:'质量检查未通过',workload_matrix_mismatch:'负载组不一致或不完整',unmatched_input_payloads:'实际请求未能逐条匹配',incomplete_measurements:'成功请求或计时样本不足',missing_metric:'缺少有效测量值',metrics_protocol_mismatch:'测量协议版本不同',ttft_goodput_unconfirmed:'无法核验两次测量在同一首 token 目标下的达标吞吐。'})
        return h('section',{className:'infra-card'},h('h3',null,T('同负载对比')),
          h('p',null,comparison.baseline+' → '+comparison.candidate),
          comparison.reason&&h('p',null,reasons[comparison.reason]??comparison.reason),
          ...comparison.cases.map(c=>h('div',{className:'infra-evidence',key:c.input_length+'-'+c.concurrency},
            h('strong',null,c.input_length+' tokens · '+T('并发')+' '+c.concurrency),
            ...[['TTFT P95 (ms)',c.ttft_p95_ms],['tokens/s',c.output_tokens_per_second]].map(([label,m])=>
              h('p',{key:label},label+' · '+m.baseline.toFixed(2)+' → '+m.candidate.toFixed(2)+' (Δ '+m.delta.toFixed(2)+')')),
            c.ttft_goodput&&h('div',null,
              h('p',null,T('首 token 目标 (ms)')+' · '+c.ttft_goodput.ttft_slo_ms),
              h('p',null,T('目标内完成')+' · '+c.ttft_goodput.met.baseline+' / '+c.requests+' → '+c.ttft_goodput.met.candidate+' / '+c.requests),
              h('p',null,T('每秒达标请求')+' · '+measurementNumber(c.ttft_goodput.requests_per_second.baseline)+' → '+
                measurementNumber(c.ttft_goodput.requests_per_second.candidate)+' (Δ '+measurementNumber(c.ttft_goodput.requests_per_second.delta)+')')),
            c.gpu_seconds_per_success&&Number.isInteger(c.allocated_gpu_count)&&c.allocated_gpu_count>0&&h('div',null,
              h('p',null,T('实测分配卡数')+' · '+c.allocated_gpu_count),
              h('p',null,T('每个成功请求的 GPU·秒')+' · '+measurementNumber(c.gpu_seconds_per_success.baseline)+' → '+
                measurementNumber(c.gpu_seconds_per_success.candidate)+' (Δ '+measurementNumber(c.gpu_seconds_per_success.delta)+')')))))
      }
      function tokenCountMismatches(cases){
        const rows=[]
        for(const c of cases??[]){
          for(const [phase,label,total] of [['warmup','预热请求',c.warmup_attempted],['measured','正式请求',c.attempted]]){
            const counts=c.token_count_mismatches?.[phase]
            if(!Array.isArray(counts))continue
            for(const count of counts){
              if(!count||!Number.isSafeInteger(count.requests)||count.requests<1)continue
              rows.push([label,c.concurrency,c.input_length,c.expected_output_tokens,count.input_tokens,count.output_tokens,count.requests,total])
            }
          }
        }
        if(!rows.length)return null
        const value=n=>Number.isSafeInteger(n)&&n>=0?String(n):'—'
        return h('div',{className:'infra-table'},h('table',null,h('caption',null,T('请求 token 数与方案不符')),
          h('thead',null,h('tr',null,...['阶段','并发','预期输入 token','预期输出 token','实际输入 token','实际输出 token','请求数 / 阶段总数'].map(label=>h('th',{key:label,scope:'col'},T(label))))),
          h('tbody',null,...rows.map(([phase,concurrency,input,output,actualInput,actualOutput,requests,total],i)=>h('tr',{key:i},
            h('th',{scope:'row'},T(phase)),...[concurrency,input,output,actualInput,actualOutput].map((n,j)=>h('td',{key:j},value(n))),
            h('td',null,requests+' / '+value(total)))))))
      }
      function acceptanceBinding(view,sessionId){
        const task=view?.task,receipt=view?.current_acceptance,state=task?.state
        const last=state?.experiments?.at(-1)
        if(!sessionId||state?.session_id!==sessionId||!task?.id||!view.service_candidate||state.active_job||view.authority?.valid===false||
          !receipt?.job_id||last?.candidate_id!==view.service_candidate||last?.job_id!==receipt.job_id||last.passed!==receipt.passed||
          !['recorded','verified'].includes(receipt.verification))return null
        return JSON.stringify([sessionId,task.id,view.service_candidate,receipt.job_id,receipt.launch_job_id??null,receipt.observed_at,receipt.passed])
      }
      function acceptanceTime(epoch){
        if(!Number.isFinite(epoch)||epoch<=0||epoch>8.64e12)return null
        const date=new Date(epoch*1000)
        return h('time',{dateTime:date.toISOString()},date.toLocaleString(locale?.getSnapshot().active??'zh-CN'))
      }
      const operationLabels=localizedMap({prepared:'已冻结',test_required:'待独立测试',confirm_required:'待第二批复验',
        rollback_required:'待恢复基线',rollback_test_required:'待复测恢复结果',review_required:'待核查原件',
        restoration_failed:'恢复复测未通过',launch_pending:'等待启动作业',test_pending:'等待测试作业',confirm_pending:'等待复验作业',
        rollback_pending:'等待回滚作业',rollback_test_pending:'等待恢复验证',accepted:'已通过复验',restored:'基线已恢复',
        baseline:'基线',standby:'弹性备用',canary:'灰度',fallback:'回退副本',drain:'排空',reserve:'回切保留',
        cold:'待启动',ready:'就绪',launching:'启动中',testing:'独立测试中',stopping:'正在停止',released:'已释放',uncertain:'需要核对',
        ray_standby_expired:'备用拓扑授权已到期',pd_standby_expired:'备用拓扑授权已到期',cold_start_denied:'冷启动条件已失效',cold_start_failed:'冷启动失败',
        cold_start_unconfirmed:'冷启动结果待核对',stop_unconfirmed:'停止结果待核对',original_generation_unconfirmed:'原运行身份待核对',
        operator_device_call_unverified:'未核实候选算子的 GPU 执行',
        profile_review_required:'原服务采样待复核',profile_retest_required:'缺少计算内核证据，请重新验收',
        compute_kernels_missing:'缺少计算内核计时',rank_coverage_unverified:'rank 覆盖待核对',
        active:'灰度中',retained:'保留旧副本',completed:'已完成',rolled_back:'已回切',failed:'失败',succeeded:'已成功',
        quality_sample_shortfall:'质量对照样本不足',ttft_sample_shortfall:'首 token 样本不足',request_sample_shortfall:'已完成请求样本不足',
        error_rate:'错误率超限',p95_ms:'端到端 P95 超限',ttft_p95_ms:'首 token P95 超限',quality_rate:'质量通过率低于门槛',
        owner_rollback:'Owner 手动回切',candidate_unhealthy:'候选副本异常',
        pd_lease_expired:'原 PD 租约到期',ray_lease_expired:'原 Ray 租约到期',release_expired:'灰度部署租约到期',
        rollback_objective_regression:'回滚后的目标指标超出容差',rollback_ttft_slo_unmet:'回滚后的首 token 延迟未达标',
        expired:'已过期',unknown:'需要核对',cancelled:'已取消',rejected:'已拒绝',running:'执行中',queued:'排队中',
        rate_limit:'已达请求速率上限',queue_full:'请求队列已满',request_budget:'请求超出配额',no_healthy_replica:'没有就绪副本',
        unhealthy:'副本异常',output_mismatch:'输出与参考答案不符',replica_unavailable:'副本未通过发送前检查',
        stream_interrupted:'推理流中断',authorization_changed:'请求授权发生变化',identity_changed:'流结束时实例核验失败',
        dispatcher_exited:'派发进程退出',dispatcher_unconfirmed:'派发结果待核对',deadline:'请求到期',transport_error:'请求传输异常'})
      const operationState=key=>Object.hasOwn(operationLabels,key)?operationLabels[key]:domainDiagnostic(key)
      function referenceResult(receipt){
        if(receipt.quality_passed===true)return T('参考答案核对通过')
        if(receipt.quality_passed===false)return T('输出与参考答案不符')
        return T('没有参考答案核对结果')
      }
      function generationSettings(protocol){
        if(!protocol)return null
        const fields=[]
        if(Number.isSafeInteger(protocol.max_tokens)&&protocol.max_tokens>0){
          fields.push(T('生成请求的输出 token 上限')+' '+protocol.max_tokens)
          if(Number.isSafeInteger(protocol.requested_max_tokens)&&protocol.requested_max_tokens>protocol.max_tokens)
            fields.push(T('原申请上限')+' '+protocol.requested_max_tokens)
        }
        if(Number.isSafeInteger(protocol.stop_count)&&protocol.stop_count>=0)fields.push(T('停止词数量')+' '+protocol.stop_count)
        if(typeof protocol.enable_thinking==='boolean')fields.push(protocol.enable_thinking?T('思考已开启'):T('思考已关闭'))
        return fields.length?h('p',null,fields.join(' · ')):null
      }
      function OnlineRequest({service,sessionId,disabled}){
        const serviceId=service.service_id
        function outputCap(){
          const ready=service.members.filter(m=>m.phase==='ready'&&['baseline','canary','fallback'].includes(m.role)&&
            (!m.allocated_nodes||Number.isFinite(m.deadline)&&m.deadline>Date.now()/1000))
          return ready.length?Math.min(service.policy.max_output_tokens,...ready.map(m=>m.max_output_tokens)):0
        }
        const cap=outputCap()
        const [prompt,setPrompt]=useState(''),[receipt,setReceipt]=useState(null),[error,setError]=useState('')
        const [expected,setExpected]=useState(''),[tokenInput,setTokenInput]=useState('')
        const tokens=tokenInput===''?Math.min(32,cap):Number(tokenInput)
        const admitted=Number.isInteger(tokens)&&tokens>0&&tokens<=cap&&prompt.trim()&&new Blob([prompt]).size<=service.policy.max_input_bytes
        const [sending,setSending]=useState(false),pending=useRef(null),active=useRef(false)
        async function send(){
          if(active.current||disabled||!admitted||tokens>outputCap())return
          active.current=true
          if(!pending.current||pending.current.prompt!==prompt||pending.current.max_tokens!==tokens||(pending.current.expected_output??'')!==expected)
            pending.current={request_id:crypto.randomUUID(),prompt,max_tokens:tokens,...(expected?{expected_output:expected}:{})}
          const request=pending.current
          setSending(true);setReceipt(null);setError('')
          try{
            const row=await rpc('serving-generate',{service_id:serviceId,session_id:sessionId,...request})
            if(row?.service_id!==serviceId||row?.request_id!==request.request_id)throw new Error(T('回执与当前操作不符'))
            setReceipt(row);pending.current=null
          }catch(e){setError(e.message)}finally{active.current=false;setSending(false)}
        }
        async function cancel(){
          if(!pending.current)return
          try{await rpc('serving-cancel',{service_id:serviceId,session_id:sessionId,request_id:pending.current.request_id})}
          catch(e){setError(e.message)}
        }
        return h('section',null,h('label',null,T('试发推理请求'),h('textarea',{value:prompt,disabled:sending||disabled,maxLength:65536,onChange:e=>setPrompt(e.target.value)})),
          h('label',null,T('预期输出（可留空）'),h('input',{value:expected,disabled:sending||disabled,onChange:e=>setExpected(e.target.value)})),
          h('label',null,T('本次请求输出 token 上限'),h('input',{type:'number',min:1,max:cap,step:1,value:tokenInput,placeholder:String(Math.min(32,cap)),disabled:sending||disabled||!cap,onChange:e=>setTokenInput(e.target.value)})),
          btn(T('发送请求'),send,disabled||sending||!admitted),pending.current&&btn(T('取消本次请求'),cancel,false),
          receipt&&h('div',{role:'status'},h('p',null,receipt.text||operationState(receipt.reason??receipt.status)),h('p',null,referenceResult(receipt))),
          error&&h('p',{role:'alert'},domainDiagnostic(error)))
      }
      const comparisonStatus=state=>T(({ready:'等待下一个请求',running:'执行中',measured:'对照已测量',incomplete:'对照未完成'})[state])
      const comparisonReasons=localizedMap({pending:'尚未发送',reserved:'已登记，等待批次派发',batch_stopped:'批次已停止派发后续请求',not_dispatched:'发送前已停止',service_changed:'服务版本或基线副本已变化',dispatch_unknown:'发送结果待核实',
        receipt_changed:'已保存的请求回执发生变化',request_incomplete:'业务请求未完整结束',protocol_mismatch:'两边实际生成设置不一致',
        token_mismatch:'两边的实际 token 用量不一致',quality_mismatch:'输出未通过参考答案核对',finish_mismatch:'两边的生成结束原因不一致',
        concurrent_traffic:'计时窗口内还有其他业务请求',timing_unavailable:'缺少完整业务调用的计时'})
      const comparisonDetail=key=>Object.hasOwn(comparisonReasons,key)?comparisonReasons[key]:operationState(key)
      function comparisonSide(service){
        if(service?.lifecycle!=='active'||service.input_protocol!=='openai_chat_messages_v1'||!Number.isSafeInteger(service.revision)||
           !Array.isArray(service.members)||['active','retained'].includes(service.release?.state))return null
        const ready=service.members.filter(m=>m.phase==='ready'&&m.role==='baseline')
        if(ready.length!==1)return null
        const m=ready[0]
        if(m.backend==='pd_site_v1'||m.backend==='vllm_ray_cuda_v1'){
          if(!(m.deadline>Date.now()/1000))return null
          return m.backend==='pd_site_v1'?'pd':'ray'
        }
        return !m.backend&&!m.allocated_nodes?'single':null
      }
      const comparisonName=side=>T(({single:'普通单机服务',pd:'PD 服务',ray:'Ray 服务'})[side])
      const comparisonSides=['single','pd','ray']
      function comparisonFields(services){
        const fields={}
        for(const side of comparisonSides){
          const service=services[side]
          if(!service)continue
          fields[side+'_service_id']=service.service_id
          if(service.revision!==undefined)fields[side+'_revision']=service.revision
        }
        return fields
      }
      function matchesFirstContentGoodput(stats,target,measured,rows){
        if(target===undefined)return !Object.hasOwn(stats,'first_content_goodput')
        const result=stats.first_content_goodput
        if(!measured)return result===null
        const met=rows.filter(r=>r.first_content_ms<=target).length,seconds=stats.batch?.window_seconds??rows.reduce((sum,r)=>sum+r.elapsed_ms,0)/1000
        const close=(actual,expected)=>Number.isFinite(actual)&&Number.isFinite(expected)&&Math.abs(actual-expected)<=Math.abs(expected)*1e-9
        return result?.target_ms===target&&result.measured===rows.length&&result.met===met&&seconds>0&&
          close(result.active_seconds,seconds)&&close(result.requests_per_second,met/seconds)
      }
      function sampleP95(rows){
        const times=rows.filter(r=>r.status==='succeeded'&&r.quality_passed===true&&!r.reason&&Number.isFinite(r.elapsed_ms)&&r.elapsed_ms>0)
          .map(r=>r.elapsed_ms).sort((a,b)=>a-b)
        return {count:times.length,p95:times[Math.ceil(.95*times.length)-1]}
      }
      const referenceChecked=r=>r.status==='succeeded'&&[null,'quality_mismatch','finish_mismatch','token_mismatch'].includes(r.reason)&&typeof r.quality_passed==='boolean'
      function matchesTimedAllocation(stats,rows,measured){
        const cost=stats.timed_allocation
        if(cost==null)return true
        const ledger=stats.task_allocation
        if(!measured||!['open','settled'].includes(ledger?.status)||!Number.isSafeInteger(cost.gpus)||cost.gpus<1||
           !Number.isSafeInteger(ledger.intervals)||ledger.intervals<cost.gpus||ledger.intervals%cost.gpus!==0||
           cost.successful!==rows.length||cost.scope!==(stats.batch?'host_timed_batch':'host_timed_calls'))return false
        const seconds=stats.batch?.window_seconds??rows.reduce((sum,r)=>sum+r.elapsed_ms,0)/1000
        const close=(a,b)=>Number.isFinite(a)&&Number.isFinite(b)&&Math.abs(a-b)<=Math.abs(b)*1e-9
        return seconds>0&&close(cost.window_seconds,seconds)&&close(cost.gpu_seconds,seconds*cost.gpus)&&
          close(cost.gpu_seconds_per_success,cost.gpu_seconds/rows.length)
      }
      const lifecycleReasons={
        fixed_load_unverified:'固定负载或实际并发待核对',retirement_unconfirmed:'等待所有服务退役并确认回收',
        reservation_unverified:'整项逐卡预留记录不完整',shared_deployment:'服务或所分 GPU 有其他用途',
        other_lifetime_work:'任务全周期内有本次对照之外的工作',exposure_mismatch:'各卡预留或归还时间超出约定窗口',
      }
      function validGpuPricing(pricing){
        const rates=pricing?.hourly_by_node
        return /^[A-Z]{3}$/.test(pricing?.currency??'')&&rates&&typeof rates==='object'&&!Array.isArray(rates)&&
          Object.keys(rates).length>0&&Object.entries(rates).every(([id,price])=>/^[A-Za-z0-9_-]{1,64}$/.test(id)&&Number.isFinite(price)&&price>=0&&price<=1e6)
      }
      function sameGpuPricing(a,b){
        if(a===undefined||b===undefined)return a===b
        return validGpuPricing(a)&&validGpuPricing(b)&&a.currency===b.currency&&Object.keys(a.hourly_by_node).length===Object.keys(b.hourly_by_node).length&&
          Object.entries(a.hourly_by_node).every(([node,rate])=>Object.hasOwn(b.hourly_by_node,node)&&b.hourly_by_node[node]===rate)
      }
      function pricedMemberResources(member){
        const nodes=member?.backend?member.allocated_nodes:[{server_id:member?.machine_id,gpu_ids:member?.gpu_ids}]
        if(!Array.isArray(nodes)||!nodes.length||!nodes.every(n=>typeof n?.server_id==='string'&&/^[A-Za-z0-9_-]{1,64}$/.test(n.server_id)&&
          Array.isArray(n.gpu_ids)&&n.gpu_ids.length&&n.gpu_ids.every(id=>Number.isSafeInteger(id)&&id>=0)))return null
        const resources=nodes.flatMap(n=>n.gpu_ids.map(id=>n.server_id+':gpu:'+id)).sort()
        return new Set(resources).size===resources.length?resources:null
      }
      function matchesLifecycleCost(report,sides){
        const skew=report.workload.lifecycle_skew_seconds,cost=report.lifecycle_allocation,pricing=report.workload.gpu_pricing,resources=report.workload.gpu_resources_by_side
        if(skew===undefined)return cost===undefined&&pricing===undefined&&resources===undefined
        if(pricing!==undefined&&!validGpuPricing(pricing))return false
        if(resources!==undefined){
          if(!pricing||!resources||typeof resources!=='object'||Array.isArray(resources)||Object.keys(resources).length!==sides.length)return false
          const nodes=new Set()
          for(const side of sides){
            const cards=resources[side]
            if(!Array.isArray(cards)||!cards.length||!cards.every((card,i)=>typeof card==='string'&&/^[A-Za-z0-9_-]{1,64}:gpu:(0|[1-9][0-9]*)$/.test(card)&&
              (!i||cards[i-1]<card)))return false
            for(const card of cards)nodes.add(card.split(':gpu:')[0])
          }
          if(nodes.size!==Object.keys(pricing.hourly_by_node).length||![...nodes].every(n=>Object.hasOwn(pricing.hourly_by_node,n)))return false
        }
        if(!Number.isInteger(skew)||skew<0||skew>14400||cost?.scope!=='dedicated_pilot_task_reservations'||!cost.sides||typeof cost.sides!=='object'||Array.isArray(cost.sides))return false
        if(cost.reason!==null)return Object.hasOwn(lifecycleReasons,cost.reason)&&Object.keys(cost.sides).length===0
        if(report.status!=='measured'||report.load_comparable===false||Object.keys(cost.sides).length!==sides.length)return false
        const starts=[],ends=[]
        for(const side of sides){
          const part=cost.sides[side],stats=report.summary[side],ledger=stats.task_allocation,online=ledger?.online_requests
          if(!part||ledger?.status!=='settled'||!Number.isInteger(part.gpus)||part.gpus<=0||part.gpus!==ledger.intervals||
            part.gpus!==stats.timed_allocation?.gpus||!Number.isFinite(part.gpu_seconds)||part.gpu_seconds<=0||part.gpu_seconds!==ledger.gpu_seconds||
            part.correct_timed_replies!==stats.successful||!(stats.successful>0)||!Number.isFinite(part.gpu_seconds_per_correct_reply)||
            Math.abs(part.gpu_seconds_per_correct_reply-part.gpu_seconds/stats.successful)>Math.max(1,part.gpu_seconds/stats.successful)*1e-9||
            !['assigned','succeeded','quality_checked','quality_passed'].every(k=>online?.[k]===stats.successful+1)||
            !Array.isArray(part.reservation_windows)||part.reservation_windows.length!==part.gpus)return false
          let total=0
          for(const span of part.reservation_windows){
            if(!Array.isArray(span)||span.length!==2||!span.every(v=>Number.isFinite(v)&&v>0)||span[1]<=span[0])return false
            starts.push(span[0]);ends.push(span[1]);total+=span[1]-span[0]
          }
          if(Math.abs(total-part.gpu_seconds)>Math.max(1,total)*1e-9)return false
          const charge=part.estimated_charge
          if(pricing){
            const cards=charge?.resources_in_window_order
            if(charge?.currency!==pricing.currency||!Array.isArray(cards)||cards.length!==part.gpus||!sameFields(cards,resources?.[side]))return false
            const amount=cards.reduce((sum,card,i)=>{
              const [start,end]=part.reservation_windows[i]
              return sum+(end-start)*pricing.hourly_by_node[card.split(':gpu:')[0]]/3600
            },0)
            const close=(actual,expected)=>Number.isFinite(actual)&&Math.abs(actual-expected)<=Math.abs(expected)*1e-9
            if(!close(charge.total,amount)||!close(charge.per_correct_reply,amount/stats.successful))return false
          }else if(charge!==undefined)return false
        }
        return Math.max(...starts)<Math.min(...ends)&&Math.max(...starts)-Math.min(...starts)<=skew&&Math.max(...ends)-Math.min(...ends)<=skew
      }
      function matchesTimedEvidence(report,stats,rows,baseline,baseSide){
        const evidence=stats.timed_evidence
        if(evidence===undefined)return baseSide==='single'&&report.workload.timed_calls_per_service===undefined&&!(report.workload.concurrency>1)
        if(report.reason==='receipt_changed')return evidence===null
        if(!evidence||evidence.planned!==rows.length)return false
        const attempted=rows.filter(r=>!['pending','reserved','not_dispatched'].includes(r.status))
        const checked=attempted.filter(referenceChecked)
        const sample=sampleP95(rows)
        if(stats.attempted!==attempted.length||stats.successful!==rows.filter(r=>r.status==='succeeded'&&r.quality_passed===true&&!r.reason).length||
          evidence.quality_checked!==checked.length||evidence.quality_matched!==checked.filter(r=>r.quality_passed&&r.reason!=='quality_mismatch').length||
          evidence.latency_samples!==sample.count)return false
        if(baseSide==='pd'?evidence.delta_vs_single_ms!==null:Object.hasOwn(evidence,'delta_vs_pd_ms'))return false
        const relative=evidence['delta_vs_'+baseSide+'_ms']
        if(report.status!=='measured')return evidence.host_e2e_p95_ms===null&&relative===null
        const delta=sample.p95-baseline
        return sample.count===rows.length&&evidence.host_e2e_p95_ms===sample.p95&&(report.load_comparable===false?relative===null:
          Number.isFinite(relative)&&Math.abs(relative-delta)<=Math.max(1,Math.abs(delta))*1e-9)
      }
      function matchesBatch(stats,limit,requested,rows,measured,sustained){
        if(requested===1)return stats.batch===undefined&&rows.every(r=>r.batch_interval_ns===undefined)
        if(!Number.isSafeInteger(limit)||limit<1||limit>128)return false
        for(const r of rows){
          const span=r.batch_interval_ns
          if(span===null&&!measured)continue
          if(!Array.isArray(span)||span.length!==4||!span.every(v=>Number.isSafeInteger(v)&&v>=0))return false
          const [start,end,sent,done]=span
          if(start>sent||sent>=done||done>end||(end-start)/1e6!==r.elapsed_ms)return false
        }
        if(!measured)return stats.batch===null
        const b=stats.batch,spans=rows.map(r=>r.batch_interval_ns),end=Math.max(...spans.map(s=>s[1]))
        if(!b||b.routing_limit!==limit||b.requested!==requested||Math.min(...spans.map(s=>s[0]))!==0||end<=0)return false
        function overlap(column){
          const events=spans.flatMap(s=>[[s[column],1],[s[column+1],-1]]).sort((a,b)=>a[0]-b[0]||a[1]-b[1])
          let active=0,peak=0,atTarget=0,previous=0,streak=0,longest=0
          for(const [time,change] of events){
            if(active===requested){atTarget+=time-previous;streak+=time-previous;longest=Math.max(longest,streak)}
            else if(time>previous)streak=0
            active+=change;peak=Math.max(peak,active);previous=time
          }
          return [peak,atTarget/end,longest]
        }
        const [client,clientFraction]=overlap(0),[forward,forwardFraction,longest]=overlap(2),seconds=end/1e9
        const mode=client<requested?'host_below_target':forward===requested?'dispatch_overlap':limit===1&&forward===1?'router_serialized':'dispatch_below_target'
        const close=(a,b)=>Number.isFinite(a)&&Number.isFinite(b)&&Math.abs(a-b)<=Math.max(1,Math.abs(b))*1e-9
        return client<=requested&&forward<=Math.min(client,limit)&&b.client_peak===client&&b.dispatch_peak===forward&&b.delivery===mode&&
          b.longest_dispatch_overlap_ns===(sustained===undefined?undefined:longest)&&
          close(b.client_target_fraction,clientFraction)&&close(b.dispatch_target_fraction,forwardFraction)&&close(b.window_seconds,seconds)&&
          close(b.requests_per_second,rows.length/seconds)&&close(b.completion_tokens_per_second,rows.reduce((sum,r)=>sum+r.completion_tokens,0)/seconds)
      }
      function matchesGoodputForecast(report,sides){
        const source=report.workload.forecast_from,validation=report.goodput_validation
        if(source===undefined)return validation===undefined
        if(!jobId(source)||source===report.comparison_id||report.workload.first_content_slo_ms===undefined||
           !validation||!validation.sides||typeof validation.sides!=='object'||Array.isArray(validation.sides))return false
        const values=validation.sides,state=validation.state
        if(state==='source_changed')return Object.keys(values).length===0
        if(Object.keys(values).length!==sides.length||!['measured','holdout_incomparable','awaiting_holdout'].includes(state))return false
        if(state==='awaiting_holdout'&&!['running','ready'].includes(report.status)||
          state==='holdout_incomparable'&&!['measured','incomplete'].includes(report.status)||
          state==='measured'&&(report.status!=='measured'||report.load_comparable===false))return false
        return sides.every(side=>{
          const row=values[side],rate=row?.predicted_rps
          if(!Number.isFinite(rate)||rate<0)return false
          if(state!=='measured')return Object.keys(row).length===1
          const actual=report.summary[side].first_content_goodput?.requests_per_second,delta=actual-rate
          const close=(a,b)=>Number.isFinite(a)&&Number.isFinite(b)&&Math.abs(a-b)<=Math.max(1,Math.abs(b))*1e-9
          return close(row.actual_rps,actual)&&close(row.actual_minus_predicted_rps,delta)&&
            (rate===0?row.change_from_prediction_pct===null:close(row.change_from_prediction_pct,100*delta/rate))
        })
      }
      function comparisonReceipt(value,id,scope){
        const sides=comparisonSides.filter(side=>Object.hasOwn(value?.services??{},side))
        const rounds=value?.workload?.timed_calls_per_service??2
        const concurrency=value?.workload?.concurrency??1,order=[...sides]
        if(Number.isInteger(rounds)&&rounds>=2&&rounds<=20){
          if(concurrency>1)for(const side of sides)order.push(...Array(rounds).fill(side))
          else for(let n=0;n<rounds;n++)order.push(...(n%2?[...sides].reverse():sides))
        }
        const first=value?.first_content_scope==='host_first_nonempty_progress'
        const target=value?.workload?.first_content_slo_ms
        const sustained=value?.workload?.min_sustained_dispatch_ms
        const duration=v=>Number.isFinite(v)&&v>=0
        const check=()=>{throw new Error(T('回执与当前操作不符'))}
        if(value?.comparison_id===id&&value.status==='incomplete'&&value.reason==='receipt_changed'&&value.next_step===null&&
           Array.isArray(value.rows)&&!value.rows.length&&sides.length>=2&&Object.keys(value.services).length===sides.length&&sides.every(side=>value.services?.[side]?.service_id===null&&
             value.other_requests?.[side]===null&&['attempted','successful','elapsed_ms_mean'].every(k=>value.summary?.[side]?.[k]===null)))
          return {comparison_id:id,status:'incomplete',reason:'receipt_changed',services:Object.fromEntries(sides.map(s=>[s,{service_id:null}]))}
        if(!value||value.comparison_id!==id||!['ready','running','measured','incomplete'].includes(value.status)||
           value.timing_scope!=='host_serving_call_e2e'||value.traffic_scope!=='pilot_managed_services_during_calls'||!evidenceSha(value.model_manifest_sha256)||
           !evidenceSha(value.workload?.prompt_sha256)||!evidenceSha(value.workload?.expected_sha256)||
           !Number.isInteger(value.workload.max_tokens)||value.workload.max_tokens<1||value.workload.max_tokens>128||
           !Number.isInteger(value.workload.timeout_seconds)||value.workload.timeout_seconds<1||value.workload.timeout_seconds>20||
           !Number.isSafeInteger(rounds)||rounds<2||rounds>20||value.workload.timed_calls_per_service===null||
           !Number.isSafeInteger(concurrency)||concurrency<1||concurrency>Math.min(4,rounds)||value.workload.concurrency===null||
           sustained!==undefined&&(!Number.isSafeInteger(sustained)||concurrency<2||sustained<1||sustained>200000||sustained*concurrency>rounds*value.workload.timeout_seconds*1000)||
           target!==undefined&&(!first||!Number.isSafeInteger(target)||target<1||target>value.workload.timeout_seconds*1000)||
           scope?.max_tokens!==undefined&&(scope.max_tokens!==value.workload.max_tokens||scope.timeout_seconds!==value.workload.timeout_seconds||scope.first_content_slo_ms!==target||
             scope.timed_calls_per_service!==value.workload.timed_calls_per_service||scope.concurrency!==value.workload.concurrency||
             scope.lifecycle_skew_seconds!==value.workload.lifecycle_skew_seconds||!sameGpuPricing(scope.gpu_pricing,value.workload.gpu_pricing)||
             scope.min_sustained_dispatch_ms!==sustained||scope.forecast_from!==value.workload.forecast_from)||
           scope?.gpu_resources_by_side!==undefined&&!sameFields(scope.gpu_resources_by_side,value.workload.gpu_resources_by_side)||
           scope?.prompt_sha256&&['prompt_sha256','expected_sha256'].some(key=>scope[key]!==value.workload[key])||
           sides.length<2||[value.services,value.summary,value.other_requests].some(obj=>Object.keys(obj??{}).length!==sides.length)||
           scope&&comparisonSides.some(side=>Object.hasOwn(scope,side+'_service_id')!==sides.includes(side)||
             !sides.includes(side)&&Object.hasOwn(scope,side+'_revision'))||
           (sides.includes('ray')||value.first_content_scope!==undefined)&&!first||
           !Array.isArray(value.rows)||value.rows.length!==order.length||
           !(value.status==='ready'?Number.isSafeInteger(value.next_step)&&value.next_step>=0&&value.next_step<order.length&&
             (concurrency===1||value.next_step<sides.length||(value.next_step-sides.length)%rounds===0):value.next_step===null))check()
        for(const side of sides){
          const s=value.services?.[side],stats=value.summary?.[side],other=value.other_requests?.[side]
          if(!s||typeof s.service_id!=='string'||!/^[a-zA-Z0-9_-]{1,64}$/.test(s.service_id)||!jobId(s.task_id)||!Number.isSafeInteger(s.revision)||
             !jobId(s.launch_id)||!jobId(s.test_id)||!evidenceSha(s.acceptance_sha256)||
             scope&&(scope[side+'_service_id']!==s.service_id||scope[side+'_revision']!==undefined&&scope[side+'_revision']!==s.revision)||
             !stats||!Number.isSafeInteger(stats.attempted)||!Number.isSafeInteger(stats.successful)||stats.successful<0||stats.attempted>rounds||stats.successful>stats.attempted||
             !(stats.elapsed_ms_mean===null||Number.isFinite(stats.elapsed_ms_mean)&&stats.elapsed_ms_mean>=0)||
             first&&!(stats.first_content_ms_mean===null||duration(stats.first_content_ms_mean))||
             !Number.isSafeInteger(other)||other<0)check()
        }
        if(new Set(sides.map(s=>value.services[s].service_id)).size!==sides.length||value.rows.some((r,i)=>
          !r||r.side!==order[i]||r.service_id!==value.services[r.side].service_id||r.step!==i||r.phase!==(i<sides.length?'warmup':'measured')||
          r.request_id!=='cmp-'+id+'-'+i||typeof r.status!=='string'||r.elapsed_ms!==null&&(!Number.isFinite(r.elapsed_ms)||r.elapsed_ms<0)||
          first&&r.first_content_ms!==null&&(!duration(r.first_content_ms)||!duration(r.elapsed_ms)||r.first_content_ms>r.elapsed_ms)||
          value.status==='measured'&&(r.status!=='succeeded'||r.quality_passed!==true||r.elapsed_ms===null||first&&r.first_content_ms===null||r.reason))||
          value.status==='measured'&&(value.reason||sides.some(side=>value.summary[side].successful!==rounds||
            first&&(!duration(value.summary[side].first_content_ms_mean)||value.summary[side].first_content_ms_mean>value.summary[side].elapsed_ms_mean)||
            value.summary[side].elapsed_ms_mean===null||value.other_requests[side]!==0)))check()
        const baseSide=sides[0],baseline=sampleP95(value.rows.filter(r=>r.phase==='measured'&&r.side===baseSide)).p95
        const hasEvidence=value.summary[baseSide].timed_evidence!==undefined
        for(const side of sides){
          const timed=value.rows.filter(r=>r.side===side&&r.phase==='measured')
          const stats=value.summary[side]
          if((stats.timed_evidence!==undefined)!==hasEvidence||!matchesBatch(stats,value.services[side].routing_limit,concurrency,timed,value.status==='measured',sustained)||
            !matchesTimedAllocation(stats,timed,value.status==='measured')||!matchesFirstContentGoodput(stats,target,value.status==='measured',timed)||
            !matchesTimedEvidence(value,stats,timed,baseline,baseSide))check()
          if(value.status==='measured')for(const field of first?['elapsed_ms','first_content_ms']:['elapsed_ms']){
            const mean=timed.reduce((sum,r)=>sum+r[field],0)/timed.length
            if(Math.abs(stats[field+'_mean']-mean)>Math.max(1,mean)*1e-9)check()
          }
        }
        if(concurrency>1&&value.load_comparable!==(value.status==='measured'?sides.every(s=>value.summary[s].batch.client_peak===concurrency&&
          (sustained===undefined||value.summary[s].batch.longest_dispatch_overlap_ns>=sustained*1e6)):null)||
          concurrency===1&&value.load_comparable!==undefined)check()
        if(!matchesLifecycleCost(value,sides)||!matchesGoodputForecast(value,sides))check()
        return value
      }
      function comparisonResult(report){
        const name=comparisonName
        if(report.reason==='receipt_changed')return h('p',{role:'status'},comparisonDetail(report.reason)+' · ',h('code',null,report.comparison_id))
        const sides=comparisonSides.filter(s=>report.services[s]),baseSide=sides[0]
        return h('section',null,h('p',{role:'status'},comparisonStatus(report.status)+' · ',h('code',null,report.comparison_id)),
          report.reason&&h('p',{role:'status'},comparisonDetail(report.reason)),
          report.goodput_validation&&h('p',null,T('预测来源')+' · ',h('code',null,report.workload.forecast_from),' · ',
            T(({awaiting_holdout:'等待独立负载复验',measured:'已用独立请求复验达标请求率',holdout_incomparable:'复验负载或输出无法与预测比较',source_changed:'预测来源已失效'})[report.goodput_validation.state])),
          report.lifecycle_allocation&&report.status==='measured'&&h('p',null,report.lifecycle_allocation.reason?
            T(lifecycleReasons[report.lifecycle_allocation.reason]):T('整项卡时计入启动、验收、预热和空闲，按本次正确计时回复数分摊。')),
          report.workload.concurrency>1&&h('p',null,T('批次窗口从首个计时请求开始，到最后一个请求返回。预热单独记录，服务在试验前已启动。')),
          report.load_comparable===false&&h('p',{role:'status'},T(report.workload.min_sustained_dispatch_ms===undefined?
            '有服务未达到请求并发。各端独立展示实测值，跨服务时延差值待复测。':'有服务未维持约定的转发并发时长。请核对各端的独立测量。')),
          report.workload.first_content_slo_ms!==undefined&&h('p',null,T('首段内容目标')+' '+report.workload.first_content_slo_ms+' ms · '+
            T(report.workload.concurrency>1?'每秒达标请求数使用该服务整批计时窗口。':'每秒达标请求数按同一 Host 串行完成该服务计时请求的总耗时计算。')),
          ...sides.map(side=>{
            const stats=report.summary[side],service=report.services[side],goodput=stats.first_content_goodput
            const evidence=stats.timed_evidence,batch=stats.batch
            const forecast=report.goodput_validation?.sides[side]
            const delta=evidence?.['delta_vs_'+baseSide+'_ms']
            return h('div',{key:side},h('p',null,name(side)+' · '+service.service_id+' · '+T('服务版本')+' '+service.revision+' · '+
              T('成功计时请求')+' '+stats.successful+' / '+stats.attempted+
              (report.status==='measured'&&Number.isFinite(stats.elapsed_ms_mean)?' · '+T('平均业务耗时')+' '+stats.elapsed_ms_mean.toFixed(1)+' ms':'')+
              (report.status==='measured'&&Number.isFinite(stats.first_content_ms_mean)?' · '+T('首段内容平均等待')+' '+stats.first_content_ms_mean.toFixed(1)+' ms':'')+
              (evidence?' · '+T('已尝试 / 计划计时请求')+' '+stats.attempted+' / '+evidence.planned+
                ' · '+T('答案匹配 / 已核对')+' '+evidence.quality_matched+' / '+evidence.quality_checked+
                ' · '+T('有效完整回复计时')+' '+evidence.latency_samples:'')+
              (evidence?.host_e2e_p95_ms!=null?' · '+T('Host 完整回复 P95')+' '+evidence.host_e2e_p95_ms.toFixed(1)+' ms'+
                (side===baseSide||delta==null?'':' · '+T(baseSide==='single'?'相对单机 P95 差值':'相对 PD 的 P95 差值')+' '+(delta>0?'+':'')+delta.toFixed(1)+' ms'):'')+
              (goodput?' · '+T('首段内容达标请求')+' '+goodput.met+' / '+goodput.measured+' · '+T('每秒达标请求数')+' '+goodput.requests_per_second.toFixed(2):'')+
              ' · '+T('同期经 Pilot 的其他请求')+' '+report.other_requests[side]),
              forecast&&h('p',null,T('预测达标请求/秒')+' '+measurementNumber(forecast.predicted_rps),
                forecast.actual_rps!==undefined&&' · '+T('实测减预测（请求/秒）')+' '+measurementNumber(forecast.actual_minus_predicted_rps)+
                  (forecast.change_from_prediction_pct===null?'':' ('+forecast.change_from_prediction_pct.toFixed(1)+'%)')),
              report.workload.concurrency>1&&h('p',null,T('请求并发 / 路由上限')+' '+report.workload.concurrency+' / '+service.routing_limit),
              batch?.longest_dispatch_overlap_ns!==undefined&&h('p',null,T('转发并发最长连续时长 / 目标')+' '+(batch.longest_dispatch_overlap_ns/1e6).toFixed(2)+' / '+report.workload.min_sustained_dispatch_ms+' ms'),
              batch&&h('p',null,T(({dispatch_overlap:'转发达到目标并发',router_serialized:'路由限为单流，请求排队',host_below_target:'Host 未达到目标并发',dispatch_below_target:'转发未达到目标并发'})[batch.delivery])+' · '+
                T('Host / 转发峰值')+' '+batch.client_peak+' / '+batch.dispatch_peak+' · '+T('达到目标并发的时间占比（Host / 转发）')+' '+
                (batch.client_target_fraction*100).toFixed(1)+'% / '+(batch.dispatch_target_fraction*100).toFixed(1)+'% · '+
                T('批次时间')+' '+batch.window_seconds.toFixed(3)+' s · '+T('成功请求/秒')+' '+batch.requests_per_second.toFixed(2)+' · '+
                T('输出 token/秒')+' '+batch.completion_tokens_per_second.toFixed(2)),
              stats.timed_allocation&&h('p',null,T('计时窗口占卡（GPU·秒）')+' · '+measurementNumber(stats.timed_allocation.gpu_seconds)+
                ' · '+T('预留 GPU 数')+' '+stats.timed_allocation.gpus+' · '+T('每个正确回复的计时 GPU·秒')+' '+measurementNumber(stats.timed_allocation.gpu_seconds_per_success)),
              report.status==='measured'&&stats.timed_allocation===null&&h('p',null,T('计时窗口缺少完整的逐卡预留记录')),
              report.lifecycle_allocation?.sides[side]&&h('p',null,T('整项 GPU·秒 / 正确计时回复')+' · '+
                measurementNumber(report.lifecycle_allocation.sides[side].gpu_seconds_per_correct_reply)),
              report.lifecycle_allocation?.sides[side]?.estimated_charge&&h('p',null,T('预估 GPU 费用')+' · '+
                measurementNumber(report.lifecycle_allocation.sides[side].estimated_charge.total)+' '+report.workload.gpu_pricing.currency+' · '+
                T('每个正确计时回复')+' '+measurementNumber(report.lifecycle_allocation.sides[side].estimated_charge.per_correct_reply)+' '+report.workload.gpu_pricing.currency),
              stats.task_allocation&&taskAllocationView(stats.task_allocation))
          }),
          report.summary[baseSide].timed_evidence&&h('p',null,T('P95 从每个服务的有效计时样本按最近秩取值。默认两条样本时取较慢的一条，预热单列。')),
          report.rows.length>0&&h('details',null,h('summary',null,T('逐请求核查')),h('ol',null,...report.rows.map(r=>
            h('li',{key:r.step},name(r.side)+' · '+T(r.phase==='warmup'?'预热':'计时样本')+' · '+comparisonDetail(r.status)+' · ',h('code',null,r.request_id),
              Number.isFinite(r.elapsed_ms)&&' · '+T('完整回复')+' '+r.elapsed_ms.toFixed(1)+' ms',
              Number.isFinite(r.first_content_ms)&&' · '+T('首段内容')+' '+r.first_content_ms.toFixed(1)+' ms',
              Number.isSafeInteger(r.prompt_tokens)&&Number.isSafeInteger(r.completion_tokens)&&' · '+T('输入 / 输出 token')+' '+r.prompt_tokens+' / '+r.completion_tokens,
              r.quality_passed!==null&&' · '+(referenceChecked(r)?referenceResult({quality_passed:r.reason!=='quality_mismatch'&&r.quality_passed}):T('没有参考答案核对结果')),
              r.request_reason&&' · '+operationState(r.request_reason),
              r.reason&&' · '+comparisonDetail(r.reason))))),
          h('details',null,h('summary',null,T('查看原始对照回执')),h('pre',null,JSON.stringify(report,null,2))))
      }
      function comparisonHistoryIds(entry){
        if(comparisonSides.some(side=>Object.hasOwn(entry,side+'_revision')&&
          (!Object.hasOwn(entry,side+'_service_id')||!Number.isSafeInteger(entry[side+'_revision'])||entry[side+'_revision']<1)))return []
        const ids=comparisonSides.filter(side=>Object.hasOwn(entry,side+'_service_id')).map(side=>entry[side+'_service_id'])
        return ids.length>=2&&new Set(ids).size===ids.length&&ids.every(id=>typeof id==='string'&&/^[a-zA-Z0-9_-]{1,64}$/.test(id))?ids:[]
      }
      function OnlineServiceComparison({disabled}){
        useLocale()
        const [opened,setOpened]=useState(false),[services,setServices]=useState(null),[history,setHistory]=useState(null)
        const [single,setSingle]=useState(''),[pd,setPD]=useState(''),[ray,setRay]=useState(''),[prompt,setPrompt]=useState(''),[expected,setExpected]=useState('')
        const [limit,setLimit]=useState('8'),[timeout,setTimeoutInput]=useState('10'),[report,setReport]=useState(null),[selected,setSelected]=useState('')
        const [targetInput,setTargetInput]=useState(''),[rounds,setRounds]=useState('2'),[load,setLoad]=useState('1')
        const [lifecycleSkew,setLifecycleSkew]=useState('')
        const [priced,setPriced]=useState(false),[currency,setCurrency]=useState('CNY'),[rates,setRates]=useState({})
        const [sustained,setSustained]=useState('')
        const [forecastSource,setForecastSource]=useState('')
        const [busy,setBusy]=useState(false),[error,setError]=useState('')
        const pending=useRef(false),generation=useRef(0),command=useRef(null)
        useEffect(()=>()=>{generation.current++},[])
        async function act(work){
          if(pending.current)return
          pending.current=true;setBusy(true);setError('')
          const ticket=++generation.current,current=()=>ticket===generation.current
          try{await work(current)}catch(e){if(current())setError(e.message)}
          finally{if(current()){pending.current=false;setBusy(false)}}
        }
        function refresh(){return act(async current=>{
          const [groups,archives]=await Promise.allSettled([rpc('serving-list',{}),rpc('serving-compare-list',{})])
          if(!current())return
          setServices(null);setHistory(null)
          if(groups.status==='fulfilled'&&Array.isArray(groups.value?.services))setServices(groups.value.services)
          if(archives.status==='fulfilled'&&Array.isArray(archives.value?.comparisons))
            setHistory(archives.value.comparisons.filter(r=>jobId(r?.comparison_id)).map(r=>
              ['ready','running','measured','incomplete'].includes(r.status)&&comparisonHistoryIds(r).length?r:
                {comparison_id:r.comparison_id,status:'incomplete',single_service_id:null,pd_service_id:null}))
          else throw archives.reason??new Error(T('回执与当前操作不符'))
          if(groups.status==='rejected'||!Array.isArray(groups.value?.services))throw groups.reason??new Error(T('回执与当前操作不符'))
        })}
        const choices={single:[],pd:[],ray:[]}
        for(const service of services??[]){
          const side=comparisonSide(service)
          if(side&&evidenceSha(service.model_digest))choices[side].push(service)
        }
        const options=side=>choices[side]
        const selectedIds={single,pd,ray},setSide={single:setSingle,pd:setPD,ray:setRay}
        const selectedSides=comparisonSides.filter(side=>selectedIds[side])
        const chosen=Object.fromEntries(selectedSides.map(side=>[side,options(side).find(s=>s.service_id===selectedIds[side])]))
        const selectedServices=Object.values(chosen).filter(Boolean)
        const resourcesBySide=Object.fromEntries(selectedSides.map(side=>[side,pricedMemberResources(chosen[side]?.members.find(m=>m.role==='baseline'&&m.phase==='ready'))]))
        const priceNodes=[...new Set(Object.values(resourcesBySide).flatMap(cards=>cards?.map(card=>card.split(':gpu:')[0])??[]))].sort()
        const canPrice=lifecycleSkew!==''&&selectedServices.length>=2&&Object.values(resourcesBySide).every(Array.isArray)
        const withPrice=canPrice&&priced
        const gpuPricing=withPrice?{currency,hourly_by_node:Object.fromEntries(priceNodes.map(node=>[node,Object.hasOwn(rates,node)?Number(rates[node]):null]))}:undefined
        const availableSides=comparisonSides.filter(side=>options(side).length)
        const models=availableSides.map(side=>new Set(options(side).map(s=>s.model_digest)))
        const hasPair=models.some((group,i)=>[...group].some(model=>models.slice(i+1).some(other=>other.has(model))))
        const compatible=side=>options(side).filter(s=>selectedSides.every(other=>other===side||!chosen[other]||chosen[other].model_digest===s.model_digest))
        const maxTokens=Math.min(128,...selectedServices.flatMap(s=>[s.policy?.max_output_tokens,s.members.find(m=>m.role==='baseline'&&m.phase==='ready')?.max_output_tokens]))
        const tooLong=Array.from(prompt).length>2048||Array.from(expected).length>2048||selectedServices.length>0&&
          new Blob([prompt]).size>Math.min(...selectedServices.map(s=>s.policy?.max_input_bytes))
        const maxTarget=Number.isInteger(+timeout)&&+timeout>=1&&+timeout<=20?+timeout*1000:null
        const validTarget=targetInput===''||Number.isInteger(+targetInput)&&+targetInput>=1&&+targetInput<=maxTarget
        const forecasts=(history??[]).filter(r=>{
          const p=r.forecast_protocol
          return p&&r.status==='measured'&&p.first_content_slo_ms===+targetInput&&p.timeout_seconds===+timeout&&p.max_tokens===+limit&&
            (p.concurrency??1)===+load&&(p.timed_calls_per_service??2)===+rounds&&
            (p.min_sustained_dispatch_ms??null)===(+load>1&&sustained!==''?+sustained:null)&&
            comparisonSides.every(side=>(r[side+'_service_id']??'')===selectedIds[side]&&p[side+'_revision']===chosen[side]?.revision)
        })
        const forecast=targetInput!==''&&forecasts.some(r=>r.comparison_id===forecastSource)?forecastSource:''
        const valid=selectedSides.length>=2&&selectedServices.length===selectedSides.length&&
          selectedServices.every(s=>s.model_digest===selectedServices[0].model_digest)&&
          prompt.length&&expected.length&&!tooLong&&Number.isInteger(+limit)&&+limit>0&&
          +limit<=maxTokens&&maxTarget!==null&&validTarget&&Number.isInteger(+rounds)&&+rounds>=2&&+rounds<=20&&
          Number.isInteger(+load)&&+load>=1&&+load<=Math.min(4,+rounds)&&
          (+load<=1||sustained===''||Number.isSafeInteger(+sustained)&&+sustained>=1&&+sustained<=200000&&+sustained*+load<=+rounds*+timeout*1000)&&
          (lifecycleSkew===''||Number.isInteger(+lifecycleSkew)&&+lifecycleSkew>=0&&+lifecycleSkew<=14400)&&
          (!withPrice||priceNodes.every(node=>Object.hasOwn(rates,node)&&rates[node].trim()!=='')&&validGpuPricing(gpuPricing))
        function keep(row){
          setSelected(row.comparison_id);setReport(row)
          if(command.current?.id===row.comparison_id&&['measured','incomplete'].includes(row.status))command.current=null
          const entry={...row.workload,...comparisonFields(row.services),comparison_id:row.comparison_id,status:row.status}
          if(row.status==='measured'&&row.load_comparable!==false&&row.workload.first_content_slo_ms!==undefined)
            entry.forecast_protocol={...row.workload,...comparisonFields(row.services)}
          setHistory(previous=>previous?.some(r=>r.comparison_id===entry.comparison_id)?previous.map(r=>r.comparison_id===entry.comparison_id?entry:r):
            [entry,...(previous??[])].slice(0,20))
        }
        const get=(id,scope)=>rpc('serving-compare-get',{comparison_id:id}).then(row=>comparisonReceipt(row,id,scope))
        async function submit(method,args,id,scope,current){
          try{return comparisonReceipt(await rpc(method,args),id,scope)}
          catch(e){
            if(current()){
              setReport(null)
              try{const original=await get(id,scope);if(current())keep(original)}catch{}
            }
            throw e
          }
        }
        async function advance(row,current){
          for(let count=0;current()&&row.status==='ready'&&count<row.rows.length;count++){
            const step=row.next_step,id=row.comparison_id
            const scope={...row.workload,...comparisonFields(row.services)}
            const jump=row.workload.concurrency>1&&row.rows[step].phase==='measured'?row.workload.timed_calls_per_service??2:1
            row=await submit('serving-compare-step',{comparison_id:id,step},id,scope,current)
            if(!current())return
            if(row.status==='ready'&&row.next_step!==step+jump)throw new Error(T('回执与当前操作不符'))
            keep(row)
          }
        }
        function start(){return act(async current=>{
          if(disabled||!valid)return
          if(selectedSides.some(side=>comparisonSide(chosen[side])!==side))throw new Error('The selected online service changed')
          const args={...comparisonFields(chosen),prompt,expected_output:expected,max_tokens:+limit,timeout_seconds:+timeout,
            ...(targetInput===''?{}:{first_content_slo_ms:+targetInput}),...(+rounds===2?{}:{timed_calls_per_service:+rounds}),...(+load===1?{}:{concurrency:+load}),
            ...(lifecycleSkew===''?{}:{lifecycle_skew_seconds:+lifecycleSkew})}
          if(+load>1&&sustained!=='')args.min_sustained_dispatch_ms=+sustained
          if(forecast)args.forecast_from=forecast
          if(gpuPricing)args.gpu_pricing=gpuPricing
          const scope=gpuPricing?{...args,gpu_resources_by_side:resourcesBySide}:args
          const key=JSON.stringify(scope)
          const retry=command.current?.key===key
          if(!retry)command.current={key,id:crypto.randomUUID().replaceAll('-','')}
          const id=command.current.id
          setReport(null);setSelected(id)
          let row
          if(retry){
            try{row=await get(id,scope)}
            catch(e){if(e.message!=='Unknown online comparison')throw e}
          }
          if(!current())return
          row??=await submit('serving-compare',{...args,comparison_id:id},id,scope,current)
          if(!current())return
          keep(row)
          await advance(row,current)
        })}
        function read(id,run=false){return act(async current=>{
          if(!jobId(id)||run&&disabled)return
          const scope=history?.find(r=>r.comparison_id===id)
          setSelected(id);setReport(null)
          const row=await get(id,scope)
          if(!current())return
          keep(row)
          if(run)await advance(row,current)
        })}
        function choose(side){
          const choices=compatible(side),id=selectedIds[side]
          return h('label',{key:side},comparisonName(side),h('select',{value:id,disabled:busy,onChange:e=>setSide[side](e.target.value)},
            h('option',{value:''},T('不参与对照')),
            id&&!choices.some(s=>s.service_id===id)&&h('option',{value:id,disabled:true},id+' · '+T('服务版本或基线副本已变化')),
            ...choices.map(s=>h('option',{value:s.service_id,key:s.service_id},s.service_id+' · '+T('服务版本')+' '+s.revision))))
        }
        return h('details',{'aria-label':T('在线服务时延对照'),onToggle:e=>{if(e.currentTarget.open&&!opened){setOpened(true);refresh()}}},
          h('summary',null,T('在线服务时延对照')),opened&&h('div',null,
            h('p',null,T(+load>1?'各服务预热一次，再分别用固定数量的并发请求连续补位。Host 转发计时包含传输和站点轮询。服务启动耗时和引擎批处理需要独立测量。':'各服务使用相同的输入和参考答案，每端预热一次，再逐轮交替顺序调用。Host 计时包含排队、传输和站点轮询。')),
            btn(T('刷新服务与对照记录'),refresh,busy),error&&h('p',{role:'alert'},domainDiagnostic(error)),
            services&&(hasPair?h('div',null,h('div',{className:'infra-form-grid'},
              ...comparisonSides.filter(side=>availableSides.includes(side)||selectedIds[side]).map(choose)),
              h('label',null,T('对照输入'),h('textarea',{value:prompt,disabled:busy,maxLength:4096,onChange:e=>setPrompt(e.target.value)})),
              h('label',null,T('参考输出（须完全一致）'),h('textarea',{value:expected,disabled:busy,maxLength:4096,onChange:e=>setExpected(e.target.value)})),
              tooLong&&h('p',{role:'status'},T('对照输入和参考输出各限 2048 字符，输入还须满足所选服务的字节上限。')),
              h('div',{className:'infra-form-grid'},h('label',null,T('本次请求输出 token 上限'),h('input',{type:'number',min:1,max:Number.isFinite(maxTokens)?maxTokens:128,step:1,value:limit,disabled:busy,onChange:e=>setLimit(e.target.value)})),
                h('label',null,T('单个请求时限（秒）'),h('input',{type:'number',min:1,max:20,step:1,value:timeout,disabled:busy,onChange:e=>setTimeoutInput(e.target.value)})),
                h('label',null,T('每个服务计时请求数'),h('input',{type:'number',min:2,max:20,step:1,value:rounds,disabled:busy,onChange:e=>setRounds(e.target.value)})),
                h('label',null,T('每个服务并发请求数'),h('input',{type:'number',min:1,max:Math.max(1,Math.min(4,+rounds||1)),step:1,value:load,disabled:busy,onChange:e=>setLoad(e.target.value)})),
                +load>1&&h('label',null,T('目标转发并发的最短连续时长（毫秒，可留空）'),h('input',{type:'number',min:1,max:Math.min(200000,Math.floor(+rounds*+timeout*1000/+load)),step:1,value:sustained,disabled:busy,onChange:e=>setSustained(e.target.value)})),
                h('label',null,T('整项成本对照允许的预留与归还时间差（秒，可留空）'),h('input',{type:'number',min:0,max:14400,step:1,value:lifecycleSkew,disabled:busy,onChange:e=>setLifecycleSkew(e.target.value)})),
                canPrice&&h('label',null,T('按节点单价估算 GPU 费用'),h('input',{type:'checkbox',checked:priced,disabled:busy,onChange:e=>setPriced(e.target.checked)})),
                withPrice&&h('label',null,T('计价币种'),h('input',{value:currency,maxLength:3,disabled:busy,onChange:e=>setCurrency(e.target.value.toUpperCase())})),
                ...(withPrice?priceNodes.map(node=>h('label',{key:node},T('每卡每小时单价')+' · '+node,h('input',{type:'number',value:Object.hasOwn(rates,node)?rates[node]:'',min:0,max:1e6,step:'any',disabled:busy,
                  onChange:e=>{const value=e.target.value;setRates(previous=>({...previous,[node]:value}))}}))):[]),
                h('label',null,T('首段内容目标（毫秒，可留空）'),h('input',{type:'number',min:1,max:maxTarget??undefined,step:1,value:targetInput,disabled:busy,'aria-invalid':!validTarget,onChange:e=>setTargetInput(e.target.value)})),
                targetInput!==''&&forecasts.length>0&&h('label',null,T('使用历史对照预测本轮达标请求率'),h('select',{value:forecast,disabled:busy,onChange:e=>setForecastSource(e.target.value)},
                  h('option',{value:''},T('仅测量本轮')),...forecasts.map(r=>h('option',{key:r.comparison_id,value:r.comparison_id},r.comparison_id))))),
              !validTarget&&h('p',{role:'status'},T('首段内容目标须为正整数，且不能超过单个请求时限。')),
              btn(selectedSides.length<2?T('运行对照请求'):+rounds===2?T(selectedSides.length===3?'运行九次对照请求':'运行六次对照请求'):
                (Number.isInteger(+rounds)&&+rounds>=2&&+rounds<=20?T('运行 {count} 次对照请求').replace('{count}',String(selectedSides.length*(1+ +rounds))):T('运行对照请求')),start,disabled||busy||!valid)):
              h('p',null,T('至少需要两种拓扑使用同一模型。每个服务须有一个就绪的基线副本，跨机服务的租约须有效。'))),
            history?.length>0&&h('label',null,T('最近的对照记录'),h('select',{value:history.some(r=>r.comparison_id===selected)?selected:'',disabled:busy,onChange:e=>{
              if(e.target.value)read(e.target.value);else{setSelected('');setReport(null)}
            }},h('option',{value:''},T('请选择')),...history.map(r=>h('option',{key:r.comparison_id,value:r.comparison_id},
              (comparisonHistoryIds(r).join(' / ')||comparisonDetail('receipt_changed'))+' · '+comparisonStatus(r.status)+' · '+r.comparison_id)))),
            history?.length===0&&h('p',null,T('尚无业务时延对照记录。')),
            selected&&btn(T('读取当前对照回执'),()=>read(selected),busy),report&&comparisonResult(report),
            report?.status==='ready'&&btn(T('继续剩余对照请求'),()=>read(selected,true),busy||disabled)))
      }
      function rollbackEvidence(report,lookup,busy){
        if(!report)return null
        const reply=report.first_baseline_reply
        const states={unrecorded:T('这次回切缺少请求级恢复记录。'),closed_without_reply:T('回切版本已结束，未观察到合格的原基线回复。'),
          awaiting_reply:report.reference_required?T('等待回切版本的原基线回复通过参考答案核对。'):T('等待回切版本的原基线成功回复。')}
        return h('details',null,h('summary',null,T('最近一次灰度回切')+' · '+T('服务版本')+' '+report.revision),
          report.trigger&&h('p',null,report.trigger.split(',').map(operationState).join(' / '),
            Number.isInteger(report.from_percent)&&' · '+T('触发时的灰度流量比例')+' '+report.from_percent+'%'),
          Number.isFinite(report.routed_at)&&h('p',null,acceptanceTime(report.routed_at),
            Number.isFinite(report.route_switch_ms)&&' · '+T('触发至切回原基线路由')+' '+measurementNumber(report.route_switch_ms)+' ms'),
          states[report.status]&&h('p',null,states[report.status]),
          reply&&h('p',null,T('首个合格的原基线回复')+' · ',btn(reply.request_id,()=>lookup(reply.request_id),busy),
            Number.isFinite(report.recovery_ms)&&' · '+T('触发至回复完成（含等待业务请求）')+' '+measurementNumber(report.recovery_ms)+' ms'),
          Array.isArray(report.inflight)&&h('p',null,T('切回时的在途请求')+' · '+report.inflight.length),
          report.inflight?.length>0&&h('ul',null,...report.inflight.map(r=>h('li',{key:r.request_id},
            btn(r.request_id,()=>lookup(r.request_id),busy),' · ',r.task_id===report.candidate_task_id?operationState('canary'):r.task_id,
            ' · ',r.status?operationState(r.status):T('缺少原始回执'),r.quality_passed!==null&&' · '+referenceResult(r)))))
      }
      function onlinePdTransfer(receipt){
        const deployment=receipt.deployment,proof=receipt.pd_transfer
        if(deployment?.backend!=='pd_site_v1')return null
        if(!proof)return h('p',null,T('此在线请求未记录逐 rank 传输原件。'))
        const {collection,decision}=proof
        if(decision?.status==='unconfirmed')return transferVerification(decision,false,'ssh_tcp')
        const attempt=receipt.attempt_id,nodes=deployment.allocated_nodes,observed=collection?.prefill?.receipt?.diagnostic,decoded=collection?.decode?.receipt
        if(!collection&&verifiedTransfer(decision,'ssh_tcp')&&jobId(attempt)&&proof.attempt_id===attempt&&jobId(deployment.run_id)&&
          proof.run_id===deployment.run_id&&evidenceSha(proof.collection_sha256)&&Array.isArray(nodes)&&nodes.length===2&&
          ['prefill','decode'].every(role=>nodes.some(n=>n?.role===role&&Array.isArray(n.gpu_ids)&&n.gpu_ids.length===decision.verified_ranks))){
          return h('p',null,T('Host 已核验的 rank 数')+' '+decision.verified_ranks+' · '+T('完整原件可在 Owner 的单条请求详情中查看。'))
        }
        const concurrent=deployment.pd_online_protocol==='pd-sse-v3'
        const bound=jobId(attempt)&&proof.attempt_id===attempt&&proof.run_id===deployment.run_id&&
          evidenceSha(proof.collection_sha256)&&jobId(deployment.run_id)&&evidenceSha(deployment.digest)&&
          collection?.run_id===deployment.run_id&&collection.review_digest===deployment.digest&&collection.service_id===receipt.service_id&&
          collection.serving_request_id===receipt.request_id&&collection.request_id===attempt&&Array.isArray(nodes)&&nodes.length===2&&
          collection.prefill?.status==='collected'&&collection.decode?.status==='collected'&&observed?.status==='observed'&&
          observed.request_id===attempt&&decoded?.route?.observed_marker===attempt&&['prefill','decode'].every(role=>{
            const node=nodes.find(n=>n?.role===role),rows=role==='prefill'?observed.ranks:decoded.ranks
            const window=collection[role].capture_window
            if(concurrent){
              if(receipt.generation_protocol?.version!=='pd-sse-v3'||!window||window.version!=='pd-sse-v3'||window.role!==role||
                window.attempt!==attempt||!jobId(window.epoch)||!evidenceSha(window.trace_sha256)||typeof window.room!=='string'||
                !/^[1-9][0-9]{0,19}$/.test(window.room)||BigInt(window.room)>=(1n<<64n)||
                window.room!==collection.prefill.capture_window?.room||Number(window.room)!==observed.route?.bootstrap_room||Number(window.room)!==decoded.route?.bootstrap_room||
                !Array.isArray(window.start)||!Array.isArray(window.end)||window.start.length!==1+decision?.verified_ranks||
                window.end.length!==window.start.length||!window.start.every((a,i)=>Number.isInteger(a)&&Number.isInteger(window.end[i])&&
                  a>=0&&a<window.end[i]&&window.end[i]<=512))return false
            }else if(window!==undefined)return false
            return Array.isArray(node?.gpu_ids)&&node.gpu_ids.length===decision?.verified_ranks&&Array.isArray(rows)&&rows.length===node.gpu_ids.length&&
              node.gpu_ids.every((id,i)=>Number.isSafeInteger(id)&&id>=0&&rows.some(r=>r?.rank===i&&r.gpu_id===id&&
                (role==='prefill'||r.request_id===attempt&&r.status==='committed')))
          })
        return transferVerification(bound?decision:{status:'unconfirmed',reason:concurrent?'capture_window_mismatch':'request_mismatch'},false,'ssh_tcp')
      }
      function ServingObservation({service,sessionId,taskId}){
        const [query,setQuery]=useState(''),[result,setResult]=useState(null),[error,setError]=useState(''),[busy,setBusy]=useState(false)
        const generation=useRef(0)
        useEffect(()=>()=>{generation.current++},[])
        async function lookup(rid){
          const ticket=++generation.current
          setQuery(rid);setBusy(true);setError('');setResult(null)
          try{
            const response=await rpc('serving-view',{session_id:sessionId,service_id:service.service_id,request_id:rid,...(taskId?{task_id:taskId}:{})})
            const reply=taskId?(response?.services?.length===1?response.services[0]:null):response
            if(reply?.service_id!==service.service_id||!Object.hasOwn(reply,'receipt')||
              reply.receipt!==null&&(reply.receipt?.service_id!==service.service_id||reply.receipt?.request_id!==rid||taskId&&reply.receipt?.task_id!==taskId))
              throw new Error(T('回执与当前操作不符'))
            if(ticket===generation.current)setResult(reply)
          }catch(e){if(ticket===generation.current)setError(e.message)}
          finally{if(ticket===generation.current)setBusy(false)}
        }
        const receipt=result?.receipt
        return h('details',null,h('summary',null,T('请求追踪与近期告警')+(service.alerts?.length?' · '+service.alerts.length:'')),
          rollbackEvidence(service.rollback_recovery,lookup,busy),
          service.alerts?.length>0&&h('ul',null,...service.alerts.map(a=>h('li',{key:a.kind},operationState(a.kind)+' × '+a.occurrences+' · ',
            btn(a.request_id,()=>lookup(a.request_id),busy)))),
          h('label',null,T('请求编号'),h('input',{value:query,maxLength:100,onChange:e=>{generation.current++;setQuery(e.target.value.trim());setBusy(false);setResult(null);setError('')}})),
          btn(T('查询请求回执'),()=>lookup(query),busy||!/^[a-zA-Z0-9_-]{1,100}$/.test(query)),error&&h('p',{role:'alert'},domainDiagnostic(error)),
          result&&!receipt&&h('p',{role:'status'},T('未找到这条请求的回执。')),
          receipt&&h('div',null,h('p',null,receipt.request_id+' · '+operationState(receipt.status)),
            h('p',null,referenceResult(receipt)),generationSettings(receipt.generation_protocol),onlinePdTransfer(receipt),
            receipt.deployment&&(Array.isArray(receipt.deployment.allocated_nodes)?allocationList(receipt.deployment.allocated_nodes):
              h('p',null,[receipt.deployment.machine_id,receipt.deployment.candidate_id,
                Array.isArray(receipt.deployment.allocated_gpu_ids)&&'GPU '+receipt.deployment.allocated_gpu_ids.join(', ')].filter(Boolean).join(' · '))),
            h('details',null,h('summary',null,T('查看原始请求回执')),h('pre',null,JSON.stringify(receipt,null,2)))))
      }
      function allocationList(nodes){
        return h('ul',null,...nodes.filter(n=>['prefill','decode','head','worker'].includes(n?.role)&&Array.isArray(n.gpu_ids)).map(n=>
          h('li',{key:n.role},n.role+' · '+n.server_id+' · GPU '+n.gpu_ids.join(', '))))
      }
      function TaskServiceSummary({service,sessionId,taskId}){
        return h('section',null,h('h4',null,service.service_id),h('p',null,T('此处显示当前任务的副本和请求。')),
          service.detailError&&h('p',{role:'alert'},domainDiagnostic(service.detailError)),
          h('ul',null,...service.members.map(m=>h('li',{key:m.task_id},m.task_id+' · '+operationState(m.role)+' · '+operationState(m.phase),
            m.reason&&' · '+operationState(m.reason)))),
          Number.isSafeInteger(service.metrics?.sample_count)&&h('p',null,T('已结算请求')+' '+service.metrics.sample_count),
          h(ServingObservation,{service,sessionId,taskId}))
      }
      function OrdinaryCandidatePicker({service,disabled,onTarget}){
        const [rows,setRows]=useState(null),[chosen,setChosen]=useState(''),[error,setError]=useState(''),[busy,setBusy]=useState(false)
        const generation=useRef(0),pending=useRef(false)
        useEffect(()=>()=>{generation.current++},[])
        async function read(verify){
          if(pending.current||disabled)return
          const ticket=++generation.current,id=service.service_id,row=rows?.find(r=>r.task_id===chosen)
          if(verify&&!row)return
          pending.current=true;setBusy(true);setError('');onTarget(null)
          if(!verify){setRows(null);setChosen('')}
          try{
            const reply=await rpc(verify?'serving-target':'serving-candidates',{service_id:id,expected_revision:service.revision,...(verify?{task_id:chosen}:{})})
            if(ticket!==generation.current)return
            if(reply?.service_id!==id||reply.revision!==service.revision||!evidenceSha(reply.model_digest)||reply.model_digest!==service.model_digest)
              throw new Error(T('回执与当前操作不符'))
            if(verify){
              if(!sameFields(row,reply)||!jobId(reply.launch_id)||!evidenceSha(reply.sha256)||reply.deadline<=Date.now()/1000)
                throw new Error(T('所选部署在验收后已变化。'))
              onTarget(reply)
            }else{
              if(!Array.isArray(reply.candidates)||reply.candidates.some(r=>!jobId(r.task_id)||!jobId(r.test_id)||typeof r.candidate_id!=='string'||
                typeof r.title!=='string'||!Number.isFinite(r.deadline)))throw new Error(T('回执与当前操作不符'))
              setRows(reply.candidates.filter(r=>r.deadline>Date.now()/1000))
            }
          }catch(e){if(ticket===generation.current)setError(e.message)}
          finally{if(ticket===generation.current){pending.current=false;setBusy(false)}}
        }
        return h('section',null,btn(T('查找同模型的普通部署'),()=>read(false),disabled||busy),
          rows?.length===0&&h('p',null,T('当前没有符合模型、验收和资源条件的普通部署。')),
          rows?.length>0&&h('div',null,h('label',null,T('有验收记录的普通部署'),h('select',{value:chosen,disabled:disabled||busy,onChange:e=>{
            setChosen(e.target.value);setError('');onTarget(null)}},h('option',{value:''},T('请选择')),
            ...rows.map(r=>h('option',{key:r.task_id,value:r.task_id},r.title+' · '+r.task_id)))),
            btn(T('核对所选部署的当前实例'),()=>read(true),disabled||busy||!chosen)),error&&h('p',{role:'alert'},domainDiagnostic(error)))
      }
      function taskAllocationView(ledger){
        if(!ledger||ledger.scope!=='task_device_reservations'||!['settled','open','unmeasured'].includes(ledger.status))return null
        const online=ledger.online_requests
        if(!online||!['assigned','succeeded','unsuccessful','unresolved','quality_checked','quality_passed'].every(
          key=>Number.isSafeInteger(online[key])&&online[key]>=0)||online.assigned!==online.succeeded+online.unsuccessful+online.unresolved||
          online.quality_checked>online.succeeded||online.quality_passed>online.quality_checked)return null
        const accounted=ledger.status==='settled'&&Number.isFinite(ledger.gpu_seconds)&&ledger.gpu_seconds>=0
        const perRequest=online.gpu_seconds_per_success
        return h('div',null,h('p',null,accounted?T('任务累计占卡（GPU·秒）')+' · '+measurementNumber(ledger.gpu_seconds):
          ledger.status==='open'?T('GPU 预留尚未结算'):T('缺少完整的 GPU 预留记录')),
          h('p',null,T('成功生成 / 已分配请求')+' · '+online.succeeded+' / '+online.assigned),
          accounted&&online.succeeded>0&&online.unresolved===0&&perRequest===ledger.gpu_seconds/online.succeeded&&
            h('p',null,T('每个成功在线请求分摊的任务 GPU·秒')+' · '+measurementNumber(perRequest)))
      }
      function ServiceControlPanel({service,sessionId,tasks=[],distributedTarget,attachOnly=false,act,busy,disabled}){
        const [target,setTarget]=useState(''),[latency,setLatency]=useState(''),[firstToken,setFirstToken]=useState(''),[quality,setQuality]=useState(''),[samples,setSamples]=useState('8')
        const [accepted,setAccepted]=useState(null)
        useEffect(()=>{
          if(!accepted)return
          const timer=setTimeout(()=>{if(accepted.deadline<=Date.now()/1000)setAccepted(null)},Math.max(1,Math.ceil(accepted.deadline*1000-Date.now())))
          return ()=>clearTimeout(timer)
        },[accepted])
        const id=service.service_id, fields={service_id:id,expected_revision:service.revision}
        const live=service.members.filter(m=>m.phase!=='released')
        const baseline=live.filter(m=>m.role==='baseline').map(m=>m.task_id)
        const standby=live.filter(m=>m.role==='standby').map(m=>m.task_id)
        const members=new Set(live.map(m=>m.task_id))
        const options=matchingInputProtocol(service,{})?tasks.map(t=>t.task??t).filter(t=>t.plan?.kind==='deploy_verify'&&t.state?.session_id&&!members.has(t.id)):[]
        if(distributedTarget&&!members.has(distributedTarget.task_id)&&distributedTarget.model_digest===service.model_digest&&
          matchingInputProtocol(service,distributedTarget)&&distributedTarget.deadline>Date.now()/1000)
          options.push({id:distributedTarget.task_id,plan:{title:distributedTarget.backend==='vllm_ray_cuda_v1'?T('已核验的 Ray 运行'):T('已核验的 PD 运行')}})
        const release=service.release?.state
        const retired=service.lifecycle==='retired',retiring=service.lifecycle==='retiring'
        const ordinaryOpen=!sessionId&&!attachOnly&&service.lifecycle==='active'&&!['active','retained'].includes(release)&&
          live.some(m=>m.role==='baseline'&&m.phase==='ready'&&m.backend==='pd_site_v1'&&m.deadline>Date.now()/1000)
        const pinned=ordinaryOpen&&accepted?.service_id===id&&accepted.revision===service.revision&&accepted.model_digest===service.model_digest&&
          accepted.deadline>Date.now()/1000&&!members.has(accepted.task_id)?accepted:null
        if(pinned)options.push({id:pinned.task_id,plan:{title:pinned.title}})
        const choose=(action,payload)=>{
          const attach=pinned&&(action==='release'&&payload.candidate_task_id===pinned.task_id||action==='scale'&&payload.task_ids.includes(pinned.task_id))
          if(attach&&pinned.deadline<=Date.now()/1000)return
          return act('serving-'+action,{...fields,...payload,...(attach?{expected_candidate:{task_id:pinned.task_id,sha256:pinned.sha256}}:{})})
        }
        return h('section',null,h('h4',null,id),h('p',null,T('服务版本')+' '+service.revision+' · '+T('已结算请求')+' '+service.metrics.sample_count+
          (Number.isFinite(service.metrics.p95_ms)?' · E2E P95 '+service.metrics.p95_ms.toFixed(1)+' ms':'')+
          (Number.isFinite(service.metrics.router_ttft_p95_ms)?' · TTFT P95 '+service.metrics.router_ttft_p95_ms.toFixed(1)+' ms':'')),
          h('ul',null,...live.map(m=>h('li',{key:m.task_id},m.task_id+' · '+operationState(m.role)+' · '+operationState(m.phase),
            m.reason&&' · '+operationState(m.reason),
            m.allocated_nodes&&allocationList(m.allocated_nodes),
            !attachOnly&&!['active','retained'].includes(release)&&m.role==='baseline'&&baseline.length>1&&btn(T('排空并移除此副本'),()=>choose('scale',{task_ids:baseline.filter(t=>t!==m.task_id),standby_task_ids:standby}),busy||disabled),
            !attachOnly&&!retired&&!retiring&&!['active','retained'].includes(release)&&m.role==='standby'&&m.phase==='cold'&&
              btn(T('撤回备用副本'),()=>choose('scale',{task_ids:baseline,standby_task_ids:standby.filter(t=>t!==m.task_id)}),busy||disabled)))),
          release&&h('p',null,T('灰度阶段')+' · '+(release==='expired'?T('租约到期'):operationState(release))+' · '+service.release.percent+'%',
            service.release.reason&&' · '+service.release.reason.split(',').map(operationState).join(' / ')),
          service.release?.rollback_pending&&h('p',{role:'status'},T('已触发回切，等待原基线就绪。'),' ',
            acceptanceTime(service.release.rollback_detected_at),' · ',service.release.rollback_pending.split(',').map(operationState).join(' / ')),
          !attachOnly&&!retired&&btn(T('核对副本并推进发布'),()=>act('serving-reconcile',{service_id:id}),busy||disabled),
          retiring&&h('p',{role:'status'},T('正在排空本服务')),
          retired&&h('p',{role:'status'},T('服务已退役')),
          !attachOnly&&service.members.some(m=>m.task_allocation)&&h('details',null,h('summary',null,T('任务占卡明细')),
            ...service.members.filter(m=>m.task_allocation).map(m=>h('section',{key:m.task_id},h('code',null,m.task_id),taskAllocationView(m.task_allocation)))),
          !attachOnly&&h(ServingObservation,{key:id,service,sessionId}),
          !attachOnly&&['active','retained'].includes(release)&&btn(T('回切原基线'),()=>choose('rollback',{}),busy||disabled),
          ordinaryOpen&&h(OrdinaryCandidatePicker,{key:id+'/'+service.revision,service,disabled:busy||disabled,onTarget:value=>{setAccepted(value);setTarget(value?.task_id??'')}}),
          pinned&&h('p',null,T('启动作业')+' · ',h('code',null,pinned.launch_id),' · '+T('验收作业')+' · ',h('code',null,pinned.test_id),
            ' · '+T('租约到期时间')+' · ',acceptanceTime(pinned.deadline)),
          !retired&&!retiring&&!['active','retained'].includes(release)&&options.length>0&&h('details',null,h('summary',null,T('变更服务副本')),
            h('label',null,T('目标部署任务'),h('select',{value:target,disabled:busy||disabled,onChange:e=>setTarget(e.target.value)},
              h('option',{value:''},T('请选择')),...options.map(t=>h('option',{value:t.id,key:t.id},t.plan.title+' · '+t.id)))),
            btn(T('加入基线副本'),()=>choose('scale',{task_ids:[...baseline,target],standby_task_ids:standby}),busy||disabled||!options.some(t=>t.id===target)),
            !pinned&&(!distributedTarget||target!==distributedTarget.task_id&&options.some(t=>t.id!==distributedTarget.task_id))&&btn(T('登记弹性备用副本'),
              ()=>choose('scale',{task_ids:baseline,standby_task_ids:[...standby,target]}),busy||disabled||!options.some(t=>t.id===target)),
            h('label',null,T('灰度 P95 上限（毫秒，可留空）'),h('input',{type:'number',min:1,max:600000,value:latency,onChange:e=>setLatency(e.target.value)})),
            h('label',null,T('灰度首 token P95 上限（毫秒，可留空）'),h('input',{type:'number',min:1,max:600000,value:firstToken,onChange:e=>setFirstToken(e.target.value)})),
            h('label',null,T('每组最少样本'),h('input',{type:'number',min:1,max:10000,value:samples,onChange:e=>setSamples(e.target.value)})),
            h('label',null,T('最低正确率（%，可留空）'),h('input',{type:'number',min:0,max:100,value:quality,onChange:e=>setQuality(e.target.value)})),
            btn(T('开始灰度发布'),()=>choose('release',{candidate_task_id:target,min_samples:Number(samples),
              ...(quality!==''?{min_quality_rate:Number(quality)/100}:{}),...(latency?{max_p95_ms:Number(latency)}:{}),
              ...(firstToken?{max_ttft_p95_ms:Number(firstToken)}:{})}),
              busy||disabled||!options.some(t=>t.id===target)||!(Number.isInteger(+samples)&&+samples>0&&+samples<=10000)||
              latency!==''&&!(+latency>0&&+latency<=600000)||firstToken!==''&&!(+firstToken>0&&+firstToken<=600000)||quality!==''&&!(+quality>=0&&+quality<=100))),
          !attachOnly&&!retired&&!retiring&&h(OnlineRequest,{key:id,service,sessionId,disabled}),
          !attachOnly&&!retired&&!retiring&&h('details',null,h('summary',null,T('退役在线服务')),h('p',null,T('停止接收新请求，等待在途请求结束，再逐个回收服务副本。')),
            btn(T('确认排空并退役'),()=>choose('retire',{}),busy||disabled)),
          !attachOnly&&h('details',null,h('summary',null,T('路由策略与近期回执')),h('pre',null,JSON.stringify({policy:service.policy,release:service.release,
            metrics:service.metrics,history:service.history,requests:service.recent_requests},null,2))))
      }
      function distributedBackend(plan){
        if(plan?.mode==='sglang_pd'&&plan.pd_online_serving===true&&plan.pd_transport==='ssh_tcp')return 'pd_site_v1'
        if(plan?.mode==='vllm_ray'&&plan.ray_online_serving===true&&plan.ray_site)return 'vllm_ray_cuda_v1'
        return null
      }
      function matchingInputProtocol(service,target){
        const legacyChat='openai_chat_messages_v1'
        const protocol=target.input_protocol??(target.backend==='vllm_ray_cuda_v1'?null:legacyChat)
        return ['openai_text_completion_v1',legacyChat].includes(protocol)&&protocol===(service.input_protocol??legacyChat)
      }
      function onlineLeaseOpen(task){
        return task.status==='running'&&!task.restored&&task.execution_backend&&task.execution_backend===distributedBackend(task.plan)&&
          jobId(task.id)&&jobId(task.run_id)&&Number.isFinite(task.deadline)&&task.deadline>Date.now()/1000&&
          evidenceSha(task.plan_digest)&&task.review?.scope?.plan_digest===task.plan_digest
      }
      function matchesDistributedAllocation(task,receipt){
        const allocated=receipt.allocated_nodes,approved=task.plan.nodes,reviewed=task.review.scope.nodes
        const roles=task.plan.mode==='vllm_ray'?['head','worker']:['prefill','decode']
        return [allocated,approved,reviewed].every(rows=>Array.isArray(rows)&&rows.length===2)&&roles.every(role=>{
          const planned=approved.find(n=>n.role===role),actual=allocated.find(n=>n.role===role)
          return planned&&actual&&planned.server_id===actual.server_id&&Array.isArray(planned.gpu_ids)&&planned.gpu_ids.length>0&&
            sameFields(planned.gpu_ids,actual.gpu_ids)&&reviewed.find(n=>n.server_id===planned.server_id)?.model_digest===receipt.model_digest
        })
      }
      function currentOnlineTarget(task,receipt){
        return receipt&&onlineLeaseOpen(task)&&receipt.task_id===task.id&&receipt.run_id===task.run_id&&receipt.deadline===task.deadline&&
          (receipt.backend===task.execution_backend||receipt.backend===undefined&&task.execution_backend==='pd_site_v1')&&
          (task.execution_backend==='vllm_ray_cuda_v1'?
            (task.plan.ray_online_protocol===undefined&&receipt.input_protocol==='openai_text_completion_v1')||
            (task.plan.ray_online_protocol==='ray-chat-sse-v1'&&receipt.input_protocol==='openai_chat_messages_v1'):
            (receipt.input_protocol??'openai_chat_messages_v1')==='openai_chat_messages_v1')&&
          evidenceSha(receipt.model_digest)&&Number.isSafeInteger(receipt.max_concurrency)&&receipt.max_concurrency===task.plan.max_concurrency&&
          Number.isSafeInteger(receipt.max_output_tokens)&&receipt.max_output_tokens===task.plan.max_new_tokens&&matchesDistributedAllocation(task,receipt)
      }
      function DistributedStandbyEnrollment({task,disabled,onRegistered}){
        const [groups,setGroups]=useState(null),[selected,setSelected]=useState(''),[proof,setProof]=useState(null)
        const [busy,setBusy]=useState(false),[error,setError]=useState('')
        const generation=useRef(0),pending=useRef(false),command=useRef(null)
        const group=groups?.find(s=>s.service_id===selected)
        const ray=task.plan.mode==='vllm_ray'
        const protocol=ray&&task.plan.ray_online_protocol!=='ray-chat-sse-v1'?'openai_text_completion_v1':'openai_chat_messages_v1'
        useEffect(()=>()=>{generation.current++},[])
        useEffect(()=>{
          if(!proof)return
          const timer=setTimeout(()=>{if(proof.deadline<=Date.now()/1000)setProof(null)},Math.max(1,Math.ceil(proof.deadline*1000-Date.now())))
          return ()=>clearTimeout(timer)
        },[proof])
        function matches(receipt){
          return receipt&&group&&receipt.task_id===task.id&&receipt.service_id===selected&&receipt.revision===group.revision&&
            (ray?receipt.backend==='vllm_ray_cuda_v1'&&receipt.input_protocol===protocol:
              (receipt.backend??'pd_site_v1')==='pd_site_v1'&&(receipt.input_protocol??protocol)===protocol)&&
            receipt.review_digest===task.review.digest&&evidenceSha(receipt.standby_pin)&&receipt.model_digest===group.model_digest&&
            Number.isFinite(receipt.deadline)&&receipt.deadline>Date.now()/1000&&
            receipt.max_concurrency===task.plan.max_concurrency&&receipt.max_output_tokens===task.plan.max_new_tokens&&
            matchesDistributedAllocation(task,receipt)
        }
        async function run(action){
          if(disabled||pending.current||action==='verify'&&!group||action==='enroll'&&!matches(proof))return
          pending.current=true;setBusy(true);setError('')
          const ticket=++generation.current
          try{
            if(action==='list'){
              setProof(null);setGroups(null);setSelected('')
              const list=await rpc('serving-list',{})
              if(ticket!==generation.current)return
              const model=task.review.scope.nodes[0].model_digest
              setGroups(list.services.filter(s=>s.lifecycle==='active'&&s.model_digest===model&&matchingInputProtocol(s,{input_protocol:protocol})&&
                !['active','retained'].includes(s.release?.state)&&!s.members.some(m=>m.task_id===task.id&&m.phase!=='released')))
            }else if(action==='verify'){
              setProof(null)
              const receipt=await rpc('distributed-standby-target',{task_id:task.id,service_id:selected,expected_revision:group.revision})
              if(ticket!==generation.current)return
              if(!matches(receipt))throw new Error(T('回执与当前操作不符'))
              setProof(receipt)
            }else{
              const ids=role=>group.members.filter(m=>m.phase!=='released'&&m.role===role).map(m=>m.task_id)
              const args={service_id:selected,expected_revision:group.revision,task_ids:ids('baseline'),
                standby_task_ids:[...ids('standby'),task.id],[ray?'standby_reviews':'standby_pd_reviews']:{[task.id]:proof.standby_pin}}
              const key=JSON.stringify(args)
              if(command.current?.key!==key)command.current={key,id:crypto.randomUUID()}
              await rpc('serving-scale',{...args,request_id:command.current.id})
              if(ticket!==generation.current)return
              const list=await rpc('serving-list',{})
              if(ticket!==generation.current)return
              const current=list.services.find(s=>s.service_id===selected)
              if(!current?.members.some(m=>m.task_id===task.id&&['standby','baseline'].includes(m.role)&&m.phase!=='released'))
                throw new Error(T('回执与当前操作不符'))
              onRegistered(selected)
            }
          }catch(e){if(ticket===generation.current)setError(e.message)}
          finally{if(ticket===generation.current){pending.current=false;setBusy(false)}}
        }
        return h('details',null,h('summary',null,ray?T('按负载冷启动这套 Ray 拓扑'):T('按负载冷启动这套 PD 拓扑')),
          btn(T('查找同模型在线服务'),()=>run('list'),disabled||busy),groups?.length===0&&h('p',null,T('没有可接入的同模型在线服务。')),
          groups?.length>0&&h('label',null,T('选择在线服务'),h('select',{value:selected,disabled:disabled||busy,onChange:e=>{setSelected(e.target.value);setProof(null);setError('')}},
            h('option',{value:''},T('请选择')),...groups.map(s=>h('option',{key:s.service_id,value:s.service_id},s.service_id)))),
          group&&btn(T('核对冷启动范围'),()=>run('verify'),disabled||busy),
          matches(proof)&&h('div',null,allocationList(proof.allocated_nodes),
            h('p',null,T('冷启动授权截止时间')+' · ',acceptanceTime(proof.deadline)),
            btn(T('批准一次按需冷启动'),()=>run('enroll'),disabled||busy)),
          error&&h('p',{role:'alert'},domainDiagnostic(error)))
      }
      function DistributedOnlineOperations({task,disabled}){
        const ray=task.plan.mode==='vllm_ray'
        const staleTarget=()=>ray?T('当前 Ray 运行的接流资格已失效。'):T('当前 PD 运行的接流资格已失效。')
        const [open,setOpen]=useState(false),[services,setServices]=useState(null),[target,setTarget]=useState(null)
        const [name,setName]=useState(''),[selected,setSelected]=useState(''),[gpuLimit,setGpuLimit]=useState('')
        const [error,setError]=useState(''),[busy,setBusy]=useState(false),[,setClock]=useState(0)
        const generation=useRef(0),pending=useRef(false),command=useRef(null),current=useRef(task)
        current.current=task
        useEffect(()=>()=>{generation.current++},[])
        useEffect(()=>{
          if(!open||!onlineLeaseOpen(task))return
          const timer=setTimeout(()=>{
            if(Date.now()/1000>=task.deadline){setTarget(null);setClock(n=>n+1)}
          },Math.max(1,Math.ceil(task.deadline*1000-Date.now())))
          return ()=>clearTimeout(timer)
        },[open,task.deadline,task.status])
        async function operate(method,args={}){
          if(pending.current||disabled&&method&&method!=='distributed-online-target')return
          const ticket=++generation.current
          pending.current=true;setBusy(true);setError('')
          try{
            const verify=method==='distributed-online-target'
            if(verify){
              setTarget(null)
              if(!onlineLeaseOpen(current.current))throw new Error(staleTarget())
            }else if(method){
              const isBinding=method==='serving-create'||method==='serving-release'&&args.candidate_task_id===task.id||method==='serving-scale'&&args.task_ids.includes(task.id)&&
                !services?.some(s=>s.service_id===args.service_id&&s.members.some(m=>m.task_id===task.id&&m.phase!=='released'))
              if(isBinding&&!currentOnlineTarget(current.current,target))throw new Error(staleTarget())
              const payload={...args}
              if(['serving-release','serving-scale','serving-retire','serving-rollback'].includes(method)){
                const key=JSON.stringify([method,args])
                if(command.current?.key!==key)command.current={key,id:crypto.randomUUID()}
                payload.request_id=command.current.id
              }
              await rpc(method,payload)
              if(ticket!==generation.current)return
              command.current=null
            }
            setTarget(null);setServices(null)
            const listed=await rpc('serving-list',{})
            if(ticket!==generation.current)return
            if(!Array.isArray(listed?.services)||!listed.services.every(s=>typeof s?.service_id==='string'&&Array.isArray(s.members)&&s.metrics&&s.policy))
              throw new Error(T('回执与当前操作不符'))
            setServices(listed.services)
            if(verify){
              const result=await rpc('distributed-online-target',{task_id:task.id})
              if(ticket!==generation.current)return
              if(!currentOnlineTarget(current.current,result))throw new Error(staleTarget())
              setTarget(result)
            }
          }catch(e){if(ticket===generation.current){setTarget(null);setError(e.message)}}
          finally{if(ticket===generation.current){pending.current=false;setBusy(false)}}
        }
        const eligible=currentOnlineTarget(task,target)
        const attached=(services??[]).filter(s=>s.members.some(m=>m.task_id===task.id))
        const available=eligible&&services&&!attached.some(s=>s.members.some(m=>m.task_id===task.id&&m.phase!=='released'))
        const candidates=available?services.filter(s=>s.lifecycle==='active'&&s.model_digest===target.model_digest&&matchingInputProtocol(s,target)&&
          !['active','retained'].includes(s.release?.state)&&!s.members.some(m=>m.task_id===task.id)): []
        const chosen=candidates.find(s=>s.service_id===selected)
        const gpus=eligible?target.allocated_nodes.reduce((sum,n)=>sum+n.gpu_ids.length,0):0,cap=gpuLimit===''?gpus:Number(gpuLimit)
        return h('details',{onToggle:e=>{if(e.currentTarget.open&&!open){setOpen(true);operate()}}},h('summary',null,ray?T('Ray 在线接流与退役'):T('PD 在线接流与退役')),
          open&&h('div',null,btn(T('刷新状态'),()=>operate(),busy),
            onlineLeaseOpen(task)&&btn(ray?T('核对当前 Ray 接流资格'):T('核对当前 PD 接流资格'),()=>operate('distributed-online-target'),busy||disabled),
            error&&h('p',{role:'alert'},domainDiagnostic(error)),
            eligible&&h('section',null,h('h4',null,ray?T('已核验的 Ray 运行'):T('已核验的 PD 运行')),h('code',null,target.run_id),
              allocationList(target.allocated_nodes),onlineRunScope(task.plan),
              h('p',null,T('租约到期时间')+' · ',h('time',{dateTime:new Date(task.deadline*1000).toISOString()},
                new Date(task.deadline*1000).toLocaleString(locale?.getSnapshot().active??'zh-CN')))),
            available&&h('div',null,h('label',null,T('在线服务名称'),h('input',{maxLength:64,value:name,disabled:busy,onChange:e=>setName(e.target.value)})),
              h('label',null,T('GPU 总数上限'),h('input',{type:'number',value:gpuLimit,placeholder:String(gpus),min:gpus,max:256,step:1,disabled:busy,onChange:e=>setGpuLimit(e.target.value)})),
              btn(T('绑定已验收部署'),()=>operate('serving-create',{service_id:name,task_id:task.id,policy:{max_concurrency:target.max_concurrency,
                per_replica:target.max_concurrency,max_output_tokens:target.max_output_tokens,max_gpus:cap}}),
                busy||disabled||!/^[a-zA-Z0-9_-]{1,64}$/.test(name)||services.some(s=>s.service_id===name)||!Number.isInteger(cap)||cap<gpus||cap>256),
              candidates.length>0&&h('label',null,T('加入同一模型的服务'),h('select',{value:selected,disabled:busy,onChange:e=>setSelected(e.target.value)},
                h('option',{value:''},T('请选择')),...candidates.map(s=>h('option',{key:s.service_id,value:s.service_id},s.service_id)))),
              chosen&&h(ServiceControlPanel,{key:chosen.service_id,service:chosen,distributedTarget:target,attachOnly:true,busy,disabled,act:operate})),
            ...attached.map(s=>h(ServiceControlPanel,{key:s.service_id,service:s,act:operate,busy,disabled})),
            services&&!attached.length&&!eligible&&h('p',null,T('此运行尚未绑定在线服务。'))))
      }
      function interruptedProfile(job){
        const result=job?.result,counts=result?.pre_profile_counts
        if(result?.failure_layer!=='operator_profile'||result.passed!==false)return null
        const phases=[['quality',T('质量探针')],['warmup',T('预热请求')],['measured',T('计时请求')]]
        const valid=phases.every(([key])=>{
          const item=counts?.[key]
          return Number.isSafeInteger(item?.successful)&&Number.isSafeInteger(item.attempted)&&
            item.successful>=0&&item.successful<=item.attempted
        })
        return h('div',null,profileFailure(result),valid&&h('p',null,T('采样中断前的请求记录（验收未完成）')+' · '+
          phases.map(([key,label])=>label+' '+counts[key].successful+'/'+counts[key].attempted).join(' · ')))
      }
      function profileFailure(profile){
        const diagnostic=profile?.diagnostic
        if(!diagnostic)return null
        const stages={start:T('启动采样'),stop:T('停止采样'),download:T('下载采样文件'),parse:T('解析采样文件')}
        if(!Object.hasOwn(stages,diagnostic.stage))return null
        const messages={
          node_operation_unconfirmed:T('节点文件操作未获确认'),scope_mismatch:T('回执归属不符'),
          invalid_manifest:T('文件清单无效'),manifest_changed:T('文件清单发生变化'),invalid_chunk:T('传输分块不完整'),
          digest_mismatch:T('文件摘要不一致'),download_byte_limit:T('下载大小超过字节上限'),
          uncompressed_byte_limit:T('解压大小超过字节上限'),invalid_compression:T('压缩文件无效'),
          invalid_json:T('采样文件无法解析为 JSON'),missing_events:T('缺少事件列表'),event_limit:T('事件数超过上限'),
          group_limit:T('设备事件分组数超过上限'),no_gpu_events:T('缺少有效 GPU 计时事件'),
          string_limit:T('采样字符串超过字节上限'),number_limit:T('采样数值超过字节上限'),depth_limit:T('采样 JSON 嵌套过深'),
          event_field_limit:T('单个采样事件过大'),group_name_limit:T('设备事件名称总量超过上限'),invalid_gpu_event:T('GPU 计时事件不完整'),
          parser_unavailable:T('控制端缺少大型采样文件的解析依赖'),
          unsupported_labels:T('采样标签无法公开展示'),http_rejected:T('采样请求被拒绝'),
        }
        const detail=Object.hasOwn(messages,diagnostic.code)?messages[diagnostic.code]:T('采样原件未通过核验')
        const limit=Number.isSafeInteger(diagnostic.limit)&&diagnostic.limit>0?' ('+diagnostic.limit+')':''
        const status=Number.isInteger(diagnostic.http_status)&&diagnostic.http_status>=100&&diagnostic.http_status<600?' · HTTP '+diagnostic.http_status:''
        const archived=profile.status==='trace_unverified'&&Array.isArray(profile.retained_files)&&profile.retained_files.length>0
        return h('p',{className:'infra-meta'},stages[diagnostic.stage]+' · '+detail+limit+status+
          (archived?' · '+T('原作业保留了已核对摘要的压缩文件'):''))
      }
      function ServiceProfileEvidence({taskId,sessionId,jobs}){
        const [selected,setSelected]=useState(jobs.at(-1).job_id),[build,setBuild]=useState('')
        const [receipt,setReceipt]=useState(null),[error,setError]=useState(''),[busy,setBusy]=useState(false)
        async function inspect(){
          setBusy(true);setError('');setReceipt(null)
          try{
            const record=await rpc('optimization-inspect',{task_id:taskId,session_id:sessionId,profile_job_id:selected,
              ...(build?{operator_build_task_id:build}:{})})
            if(record.task_id!==taskId||record.job_id!==selected||record.status!=='verified_service_profile'||
              (build&&record.operator?.task_id!==build))throw new Error(T('回执与当前操作不符'))
            setReceipt(record)
          }catch(e){setError(e.message)}finally{setBusy(false)}
        }
        const ranking=receipt?.analysis_scope==='pilot-gpu-duration-ranking-v1'
        const coverage=receipt?.compute_coverage
        const diagnostic=coverage?.profiler_diagnostic
        const mtPerf=diagnostic?.code==='musa_mt_perf_connection_failed'&&
          [diagnostic.km_errors,diagnostic.hw_errors].every(n=>Number.isSafeInteger(n)&&n>=0)&&
          (diagnostic.km_errors>0||diagnostic.hw_errors>0)
        const incomplete=coverage&&coverage.status!=='compute_kernels_observed'
        const count=n=>Number.isSafeInteger(n)&&n>=0?n:'—'
        const primaryInputs=ranking||incomplete?[]:[...new Set((receipt?.traces??[]).flatMap(trace=>{
          const first=trace.summary?.top?.find(row=>row.category==='kernel')?.name
          return (trace.summary?.operator_shapes??[]).filter(row=>row.kernel===first&&row.input_shapes?.[0]?.length&&row.input_dtypes?.[0])
            .map(row=>row.operator+' · '+row.input_dtypes[0]+' · '+row.input_shapes[0].join(' × '))
        }))]
        return h('details',null,h('summary',null,T('核对服务算子采样')),h('label',null,T('验收作业'),h('select',{
          value:selected,disabled:busy,onChange:e=>{setSelected(e.target.value);setReceipt(null);setError('')}},
          ...jobs.map(job=>h('option',{key:job.job_id,value:job.job_id},job.candidate_id+' · '+job.job_id)))),
          h('label',null,T('算子构建任务编号（可留空）'),h('input',{value:build,disabled:busy,onChange:e=>{setBuild(e.target.value.trim());setReceipt(null);setError('')}})),
          btn(T('核对采样原件'),inspect,busy||!jobs.some(job=>job.job_id===selected)||!!build&&!/^[a-f0-9]{32}$/.test(build)),
          error&&(error.startsWith('profile_parse_')?profileFailure({diagnostic:{stage:'parse',code:error.slice('profile_parse_'.length)}}):
            h('p',{role:'alert'},domainDiagnostic(error))),receipt&&h('div',null,h('p',null,T('请求编号')+' · '+receipt.request_id),
            coverage&&h('section',null,h('h4',null,T('设备计算内核证据')),
              h('p',null,coverage.status==='compute_kernels_observed'?T('全部要求核验的 rank 均有设备计算内核计时。'):
                coverage.status==='compute_kernels_missing'?T('采样缺少设备计算内核计时。'):T('采样文件与要求核验的 rank 尚未完全对应。')),
              h('p',null,T('原作业采样门槛')+' · '+(receipt.recorded_operator_gate===true?T('通过'):receipt.recorded_operator_gate===false?T('未通过'):T('未记录'))+
                ' · '+T('按当前规则复核')+' · '+(receipt.operator_gate_qualified===true?T('通过'):T('未通过'))),
              ...(receipt.traces??[]).map(t=>h('p',{key:t.file},t.file+' · rank '+count(coverage.ranks?.find(r=>r.file===t.file)?.rank)+' · '+T('设备计算内核')+' '+count(t.summary?.kernel_events)+
                ' · '+T('设备传输')+' '+count(t.activity?.transfers)+' · '+T('主机内核发射')+' '+count(t.activity?.host_kernel_launches)+' · '+T('GPU 注解事件')+' '+count(t.activity?.gpu_annotations))),
              mtPerf&&h('p',null,T('本作业日志中的 MUPTI MT-Perf 连接失败次数')+' · km '+diagnostic.km_errors+' · hw '+diagnostic.hw_errors),
              mtPerf?h('p',null,T('在相同镜像和 GPU 上单独采样一个已知计算算子，核对 MUPTI 日志、设备内核时长和关联 ID。')):
                coverage.next_step==='profile_known_device_kernel'&&h('p',null,T('在同一镜像和设备上采样一个已知计算算子，核对设备内核时长和关联 ID 后，再决定是否重测服务。')),
              coverage.next_step==='verify_rank_metadata'&&h('p',null,T('逐份核对采样文件中的 rank、进程总数与获批 GPU 布局。'))),
            (ranking||incomplete)&&h('div',null,ranking&&!incomplete&&h('p',null,T('大型服务 trace 可按 rank 查看 GPU 内核和传输事件的调用次数与累计时长。该排名用于定位热点，算子替换还须核对输入形状、源码和实际设备调用。')),
              ...(receipt.traces??[]).map(trace=>h('section',{key:trace.file},h('strong',null,trace.file),
                h('ul',null,...(trace.summary?.top??[]).filter(r=>typeof r.name==='string'&&Number.isSafeInteger(r.count)&&r.count>0&&Number.isFinite(r.total_us))
                  .slice(0,10).map(r=>h('li',{key:r.category+' '+r.name},r.name+' · ×'+r.count+' · '+r.total_us+' µs')))))),
            primaryInputs.length>0&&h('section',null,h('h4',null,T('首位内核关联的主输入')),h('ul',null,...primaryInputs.map(input=>h('li',{key:input},input)))),
            !ranking&&!incomplete&&receipt.operator_recipe_requirement==='unweighted_bf16_rmsnorm_arguments'&&h('p',null,T('要使用 BF16 无权重配方，服务采样须同时记录设备内核、主输入、单末维归一化、空权重和 epsilon 1e-6。')),
            !ranking&&!incomplete&&receipt.operator_recipe_requirement==='musa_weighted_rmsnorm'&&h('p',null,T('这个 MUSA 热点使用模型权重或原位更新残差，需要与原生实现对照的专用配方。')),
            !ranking&&!incomplete&&Array.isArray(receipt.suggested_operator_recipes)&&receipt.suggested_operator_recipes.filter(p=>['rmsnorm_bf16_cuda','rmsnorm_bf16_musa','swiglu_bf16_cuda'].includes(p?.template)&&validOperatorShape(p.template,p.benchmark_shape)).map(p=>
              h('p',{key:p.template+String(p.benchmark_shape)},({swiglu_bf16_cuda:T('建议在软件工作区登记 CUDA BF16 SwiGLU 配方'),
                rmsnorm_bf16_musa:T('建议在软件工作区登记 MUSA BF16 RMSNorm 配方'),rmsnorm_bf16_cuda:T('建议在软件工作区登记 CUDA BF16 RMSNorm 配方')})[p.template]+' · '+p.benchmark_shape.join(' × '))),
            h('details',null,h('summary',null,T('实验与作业证据')),h('pre',null,JSON.stringify(receipt,null,2)))))
      }
      function DeploymentOperations({view,sessionId,tasks,baseline,disabled,run,machine}){
        const taskId=view.task.id,scope={task_id:taskId,session_id:sessionId}
        const state=view.task.state
        const [opened,setOpened]=useState(false),[data,setData]=useState(null),[error,setError]=useState(''),[busy,setBusy]=useState(false)
        const [serviceId,setServiceId]=useState(''),[selection,setFactor]=useState(''),[value,setValue]=useState('')
        const [policy,setPolicy]=useState({})
        const [objective,setObjective]=useState('ttft_p95_ms'),[gain,setGain]=useState('5'),[price,setPrice]=useState('')
        const [rollbackTolerance,setRollbackTolerance]=useState('')
        const allocation=data?.optimization?.allocation,online=allocation?.online_requests
        const generation=useRef(0),command=useRef(null),inflight=useRef(false)
        useEffect(()=>()=>{generation.current++},[])
        async function read(){
          const ticket=++generation.current
          setData(null)
          const [optimization,listed]=await Promise.all([rpc('optimization-inspect',scope),rpc('serving-view',scope)])
          if(optimization?.task_id!==taskId||!Array.isArray(optimization.experiments)||!Array.isArray(listed?.services))
            throw new Error(T('回执与当前操作不符'))
          const services=await Promise.all(listed.services.map(async summary=>{
            if(!summary.service_id||!Array.isArray(summary.members)||!summary.members.length||!summary.members.every(m=>m.task_id===taskId))
              throw new Error(T('回执与当前操作不符'))
            try{
              const service=await rpc('serving-view',{service_id:summary.service_id,session_id:sessionId})
              if(service?.service_id!==summary.service_id||!service.policy||!service.metrics||!service.members?.some(m=>m.task_id===taskId))
                throw new Error(T('回执与当前操作不符'))
              return service
            }catch(e){
              const scoped=['Select the owning Pilot task Session','Online PD service belongs to another session'].includes(e.message)
              return {...summary,taskScoped:true,detailError:scoped?'':e.message}
            }
          }))
          if(ticket===generation.current)setData({optimization,services})
        }
        async function act(method,args={}){
          if(inflight.current)return
          inflight.current=true;setBusy(true);setError('')
          try{
            if(method){
              const payload={...args,session_id:sessionId}
              if(['serving-release','serving-scale','serving-rollback','serving-retire','optimization-prepare'].includes(method)){
                const key=JSON.stringify([method,payload])
                if(command.current?.key!==key)command.current={key,id:crypto.randomUUID()}
                payload.request_id=command.current.id
              }
              await rpc(method,payload)
              command.current=null
            }
            await read()
          }catch(e){setError(e.message)}finally{inflight.current=false;setBusy(false)}
        }
        async function settleOwner(method,id){
          if(inflight.current||disabled||view.owner_optimization_ready!==true||state.owner_optimization_id!==id)return
          inflight.current=true;setBusy(true)
          try{await run(method,{experiment_id:id})}finally{inflight.current=false;setBusy(false)}
        }
        const factors={mem_fraction_static:T('静态显存比例'),context_length:T('上下文长度'),disable_cuda_graph:T('禁用 CUDA Graph'),operator_build:T('算子构建任务编号'),
          attention_backend:T('注意力后端'),max_running_requests:T('最大在途请求数'),chunked_prefill_size:T('分块 Prefill 大小'),disable_radix_cache:T('禁用前缀缓存'),
          speculative_algorithm:T('推测解码方式')}
        const profileJobs=(view.task.state.experiments??[]).filter(row=>row.operator_profile?.status==='captured'&&/^[a-f0-9]{32}$/.test(row.job_id))
        const available=view.task.plan.engine_source_profile
          ?(profileJobs.some(job=>job.job_id===baseline?.job_id)?['operator_build']:[])
          :Object.keys(factors).filter(key=>['docker','remote-docker'].includes(baseline?.identity?.runtime)&&Object.hasOwn(baseline?.runtime_settings??{},key)&&
            (key!=='speculative_algorithm'||baseline.runtime_settings[key]==='disabled'))
        const factor=available.includes(selection)?selection:available[0]
        const bool=['disable_radix_cache','disable_cuda_graph'].includes(factor)
        const stringFactor=['operator_build','attention_backend','speculative_algorithm'].includes(factor)
        const parsed=bool?value==='true':stringFactor?value.trim():Number(value)
        const approved=Boolean(view.task.plan.authorization_id)
        const candidateMemoryLimit=Math.min(deploymentMemoryLimit(machine),approved?(view.task.plan.serving?.mem_fraction_static??.18):.6)
        const candidateMemoryIssue=factor==='mem_fraction_static'&&value.trim()&&(
          memoryFractionIssue(parsed,machine,approved)||(parsed>candidateMemoryLimit?T('候选显存比例超过获批方案'): ''))
        function draftCounts(row){
          const counts=row.assessment?.speculative_decoding
          if(row.factor!=='speculative_algorithm'||!counts)return null
          const {accepted_drafts,proposed_drafts,verify_steps}=counts
          if(![accepted_drafts,proposed_drafts,verify_steps].every(Number.isSafeInteger)||accepted_drafts<0||proposed_drafts<1||accepted_drafts>proposed_drafts||verify_steps<1)return null
          const batch=counts.measured_workload
          return h('div',null,h('p',null,T('独立请求接受的草稿 token')+' · '+accepted_drafts+' / '+proposed_drafts+' · '+T('验证步数')+' '+verify_steps),
            batch&&[batch.requests,batch.accepted_drafts,batch.proposed_drafts,batch.verify_steps].every(Number.isSafeInteger)&&
            batch.requests>0&&batch.verify_steps>0&&batch.proposed_drafts>0&&batch.accepted_drafts>=0&&batch.accepted_drafts<=batch.proposed_drafts&&
            h('p',null,T('计时请求接受的草稿 token')+' · '+batch.accepted_drafts+' / '+batch.proposed_drafts+' · '+T('请求数')+' '+batch.requests))
        }
        function cacheReplay(row){
          if(row.factor!=='disable_radix_cache'||!row.jobs?.confirm||row.assessment?.job_id!==row.jobs.confirm||
            row.initial_assessment?.job_id!==row.jobs.test)return null
          const groups=(row.assessment?.cases??[]).flatMap(group=>{
            const first=row.initial_assessment?.cases?.find(test=>test.input_length===group.input_length&&test.concurrency===group.concurrency)
            const counts=[group.baseline_cached_input_tokens,first?.candidate_cached_input_tokens,group.candidate_cached_input_tokens]
            if(!counts.every(batch=>['warmup','measured'].every(phase=>Array.isArray(batch?.[phase])&&batch[phase].length&&
              batch[phase].every(n=>Number.isSafeInteger(n)&&n>=0&&n<=group.input_length))))return []
            return h('div',{key:group.input_length+'-'+group.concurrency},h('p',null,T('每请求输入 token')+' '+group.input_length+' · '+T('并发')+' '+group.concurrency),
              ...[T('基线'),T('候选首次测量'),T('候选复测')].map((label,i)=>h('p',{key:label},label+' · '+T('预热请求')+' ['+counts[i].warmup.join(', ')+'] · '+
                T('计时请求')+' ['+counts[i].measured.join(', ')+']')))
          })
          return groups.length?h('details',null,h('summary',null,T('每个请求命中的输入 token 数')),...groups):null
        }
        return h('details',{className:'infra-card',onToggle:e=>{if(e.currentTarget.open&&!opened){setOpened(true);act()}}},
          h('summary',null,T('在线服务与优化实验')),
          opened&&btn(T('刷新状态'),()=>act(),busy),error&&h('p',{role:'alert'},domainDiagnostic(error)),
          data&&h('div',null,...data.services.map(s=>s.taskScoped?h(TaskServiceSummary,{key:s.service_id,service:s,sessionId,taskId}):
            h(ServiceControlPanel,{key:s.service_id,service:s,sessionId,tasks,act,busy,disabled})),
            !data.services.some(s=>s.members.some(m=>m.task_id===taskId&&m.phase!=='released'))&&baseline&&h('div',null,h('label',null,T('在线服务名称'),h('input',{value:serviceId,maxLength:64,disabled,onChange:e=>setServiceId(e.target.value)})),
              h('details',null,h('summary',null,T('并发和资源上限')),...Object.entries({
                max_concurrency:[T('并发数'),4,1,128],max_queue:[T('队列上限'),16,0,512],max_gpus:[T('GPU 总数上限'),16,1,256],
                requests_per_minute:[T('每分钟请求上限'),120,1,10000]
              }).map(([key,[label,fallback,min,max]])=>h('label',{key},label,h('input',{type:'number',min,max,disabled,value:policy[key]??fallback,
                onChange:e=>setPolicy({...policy,[key]:Number(e.target.value)})})))),
              btn(T('绑定已验收部署'),()=>act('serving-create',{task_id:taskId,service_id:serviceId,policy}),busy||disabled||!/^[a-zA-Z0-9_-]{1,64}$/.test(serviceId))),
            ...data.optimization.experiments.map(row=>{
              const owned=Boolean(state.owner_optimization_id)&&state.owner_optimization_id===row.experiment_id&&state.execution_mode==='manual'&&state.status==='running'&&!state.active_job
              const finalJob=row.status==='accepted'?row.jobs?.confirm:row.status==='restored'?row.jobs?.rollback_test:null
              const delivered=Boolean(finalJob)&&baseline?.job_id===finalJob&&view.current_acceptance?.job_id===finalJob&&view.current_acceptance?.passed===true&&view.current_acceptance?.operator_gate_qualified!==false
              return h('section',{key:row.experiment_id},h('h4',null,(factors[row.factor]??row.factor)+' · '+String(row.value)),
              h('p',null,T('实验状态')+' · '+operationState(row.status)),
              [row.reason,row.rollback_reason].includes('holdout_cache_conditions_changed')&&h('p',null,T('两次候选测量的逐请求缓存命中数不同')),
              row.restoration?.configuration_verified&&h('p',null,T('原配置已核验')+' · '+
                (row.restoration.objective_recovered?T('目标指标已恢复'):T('回滚后的目标指标超出容差'))+' · '+
                T('回滚容差')+' '+row.restoration.maximum_rollback_regression_pct+'%',
                row.reason==='rollback_ttft_slo_unmet'&&' · '+operationState(row.reason)),
              draftCounts(row),
              cacheReplay(row),
              h('details',null,h('summary',null,T('实验与作业证据')),h('pre',null,JSON.stringify(row,null,2))),
              ['prepared','test_required','confirm_required','rollback_required','rollback_test_required'].includes(row.status)&&
                btn(T('推进原实验'),()=>act('optimization-advance',{task_id:taskId,experiment_id:row.experiment_id}),busy||disabled||view.owner_optimization_ready===false||
                  state.status!=='running'&&!(state.status==='paused'&&view.owner_optimization_ready===true&&row.owner_idle_recovery===true)),
              owned&&h('div',{className:'infra-actions'},btn(T('交回智能体执行'),()=>settleOwner('engine-agent',row.experiment_id),busy||disabled||view.owner_optimization_ready!==true),
                delivered&&btn(T('确认当前验收并交付'),()=>settleOwner('engine-finish',row.experiment_id),busy||disabled||view.owner_optimization_ready!==true,true)))
            }),
            profileJobs.length>0&&h(ServiceProfileEvidence,{key:profileJobs.map(job=>job.job_id).join('/'),taskId,sessionId,jobs:profileJobs}),
            baseline&&factor&&['running','completed'].includes(view.task.state.status)&&view.service_candidate===baseline.candidate_id&&
              !data.services.some(s=>s.members.some(m=>m.task_id===taskId&&m.phase!=='released'))&&
              h('details',null,h('summary',null,T('创建单因素优化实验')),h('p',null,T('基线验收作业')+' · '+baseline.job_id),
              h('label',null,T('待验证因素'),h('select',{value:factor,onChange:e=>{setFactor(e.target.value);setValue('')}},...available.map(k=>h('option',{key:k,value:k},factors[k])))),
              h('label',null,T('候选值'),factor==='speculative_algorithm'?h('select',{value,onChange:e=>setValue(e.target.value)},h('option',{value:''},T('请选择')),h('option',{value:'NGRAM'},'NGRAM')):
                bool?h('select',{value,onChange:e=>setValue(e.target.value)},...['','true','false'].map(k=>h('option',{key:k,value:k},k||T('请选择')))):
                h('input',{value,type:stringFactor?'text':'number',step:'any',...(factor==='mem_fraction_static'?{min:.05,max:candidateMemoryLimit}:{}),onChange:e=>setValue(e.target.value)})),
              candidateMemoryIssue&&h('p',{role:'alert'},candidateMemoryIssue),
              h('label',null,T('比较指标'),h('select',{value:objective,onChange:e=>setObjective(e.target.value)},...Object.entries({
                ttft_p95_ms:'TTFT P95',latency_p95_ms:'E2E P95',output_tokens_per_second:'Output token/s',gpu_seconds_per_success:T('每个成功请求的 GPU·秒')
              }).map(([k,v])=>h('option',{key:k,value:k},v)))),
              h('label',null,T('最小收益（%）'),h('input',{type:'number',min:0,max:100,step:'any',value:gain,onChange:e=>setGain(e.target.value)})),
              h('label',null,T('回滚允许的指标退化（%，默认 0）'),h('input',{type:'number',min:0,max:100,step:'any',placeholder:'0',
                value:rollbackTolerance,onChange:e=>setRollbackTolerance(e.target.value)})),
              h('label',null,T('每 GPU·小时单价（可留空）'),h('input',{type:'number',min:0,max:1000000,step:'any',value:price,onChange:e=>setPrice(e.target.value)})),
              btn(T('冻结实验方案'),()=>!candidateMemoryIssue&&act('optimization-prepare',{task_id:taskId,baseline_job_id:baseline.job_id,factor,value:parsed,objective,
                minimum_gain_pct:Number(gain),...(rollbackTolerance!==''?{maximum_rollback_regression_pct:Number(rollbackTolerance)}:{}),
                ...(price!==''?{gpu_hour_price:Number(price)}:{})}),
                busy||disabled||!!candidateMemoryIssue||!value.trim()||!(Number(gain)>0&&Number(gain)<=100)||!(+rollbackTolerance>=0&&+rollbackTolerance<100)||price!==''&&!(+price>=0&&+price<=1e6)||
                factor==='operator_build'&&!/^[a-f0-9]{32}$/.test(value.trim())||factor==='speculative_algorithm'&&value!=='NGRAM')),
            h('details',null,h('summary',null,T('诊断与占卡时间')),
              allocation?.status==='open'&&h('p',null,T('设备仍在预留，归还后结算占卡时间。')),
              Number.isFinite(allocation?.gpu_seconds)&&h('p',null,T('任务累计占卡（GPU·秒）')+' · '+measurementNumber(allocation.gpu_seconds)),
              online?.assigned>0&&h('p',null,T('在线生成成功 / 已分配请求')+' · '+online.succeeded+' / '+online.assigned,
                online.unresolved>0&&' · '+T('结果待核对')+' '+online.unresolved,
                online.quality_checked>0&&' · '+T('参考答案通过 / 已检查')+' '+online.quality_passed+' / '+online.quality_checked),
              Number.isFinite(online?.gpu_seconds_per_success)&&h('p',null,T('每个成功在线请求分摊的任务 GPU·秒')+' · '+measurementNumber(online.gpu_seconds_per_success)),
              h('details',null,h('summary',null,T('实验与作业证据')),h('pre',null,JSON.stringify({diagnostics:data.optimization.diagnostics,allocation},null,2))))))
      }
      function serviceExitView(row,evidence,busy){
        if(!jobId(row?.job_id))return null
        const known=row.status==='verified'&&evidenceSha(row.sha256)&&typeof row.oom_killed==='boolean'&&
          Number.isInteger(row.exit_code)&&row.exit_code>=0&&row.exit_code<=255&&
          typeof row.started_at==='string'&&typeof row.finished_at==='string'&&Date.parse(row.started_at)<=Date.parse(row.finished_at)
        return h('section',{className:'infra-evidence',key:row.job_id},h('strong',null,T('服务容器退出状态')),h('code',null,row.job_id),
          known?h('div',null,h('p',null,'OOMKilled '+String(row.oom_killed)+' · '+T('容器退出码')+' '+row.exit_code),
            h('p',null,'StartedAt '+row.started_at+' · FinishedAt '+row.finished_at),btn(T('查看退出回执'),()=>evidence('jobs/'+row.job_id+'/service-exit.json'),busy)):
            h('p',null,T('该作业的容器退出状态尚未核实。')))
      }
      function Task({ view, sessionId, busy, run, edit, evidence, openChat,assets={},tasks=[] }) {useLocale();
        const {task:t,candidates,budget}=view,s=t.state,p=t.plan
        const actions=assets.ready===false?view.actions.filter(a=>!['start','resume','edit','test-current-service','launch-reviewed-baseline'].includes(a)):view.actions
        const [quota,setQuota]=useState(budget.max_tokens??'')
        useEffect(()=>setQuota(budget.max_tokens??''),[budget.max_tokens])
        const binding=acceptanceBinding(view,sessionId),receipt=view.current_acceptance
        const [check,setCheck]=useState(null),inFlight=useRef(null)
        useEffect(()=>{setCheck(null);return ()=>{inFlight.current=null}},[binding])
        const latest=binding&&check?.binding===binding?check:null
        const recorded=receipt?.verification==='recorded',verified=latest?.receipt
        const observedAt=acceptanceTime(receipt?.observed_at)
        const last=s.experiments.at(-1),current=Boolean(verified||receipt?.current===true&&!recorded)
        async function verifyService(){
          if(!binding||inFlight.current)return
          const request={binding}
          inFlight.current=request;setCheck({...request,pending:true})
          try{
            const result=await rpc('view',{session_id:sessionId,verify_service:true})
            if(inFlight.current!==request)return
            if(result?.task?.id!==t.id||result.task.state?.session_id!==sessionId||result.service_candidate!==view.service_candidate)
              throw new Error('现场回包与本次任务或候选不符，请刷新。')
            const accepted=result.current_acceptance
            if(accepted?.current!==true)throw new Error('当前实例身份未核验通过，请核对服务与原回执。')
            if(acceptanceBinding(result,sessionId)!==binding||accepted.verification!=='verified'||!acceptanceTime(accepted.verified_at))
              throw new Error('现场回包与本次验收回执不符，请刷新。')
            setCheck({...request,receipt:accepted})
          }catch(e){if(inFlight.current===request)setCheck({...request,error:e.message})}
          finally{if(inFlight.current===request)inFlight.current=null}
        }
        const servingImage=(assets.images??[]).find(i=>i.id===p.image_asset)
        const containerLoad=view.events.filter(e=>e.kind==='job_settled'&&e.data.status==='completed'&&['launch','rollback'].includes(e.data.action)).at(-1)?.data.result?.identity
        const settled=view.events.filter(e=>e.kind==='job_settled')
        const canTest=actions.includes('test-current-service')&&view.service_candidate&&view.service_launch_job_id
        const deploymentJob=deploymentJobs(t).at(-1)
        const hasExecution=Boolean(candidates.length||settled.length||s.active_job||s.deadline_epoch||last)
        const stage=!hasExecution?0:s.status==='completed'?3:current||s.phase==='test'?2:1
        const line=(label,value)=>h('div',null,h('dt',null,label),h('dd',null,String(value??'—')))
        const assetLabel=(group,id)=>(assets[group]??[]).find(value=>value.id===id)?.label??id
        return h('div',{className:'infra-stack'},
          comparisonDetails(s.outcome?.comparison),
          h('section',{className:'infra-card'},h('div',{className:'infra-heading'},h('span',{className:'infra-tag'},kinds[p.kind]),h('span',{role:'status'},statuses[s.status])),
            h('h2',null,planTitle(p)),h('p',null,planGoal(p)),
            h('ol',{className:'infra-journey','aria-label':T('任务交付流程')},...[T('确认方案'),T('执行与诊断'),T('独立验收'),T('交付报告')].map((label,i)=>h('li',{key:label,'aria-current':i===stage?'step':undefined,className:i===stage?'infra-current':''},label))),
            h('p',{className:'infra-meta'},s.status==='draft'?T('下一步：核对下面的方案；需要变更可编辑或回到对话。点击开始后才执行。'):s.status==='cancelled'&&!hasExecution?T('草稿已撤销，保留方案记录。新需求请在新会话或手动表单中创建。'):s.status==='completed'?T('当前任务已交付，可下载报告；用完停止自有服务。'):canTest?T('可按已批准方案验收当前服务，对话保持暂停。'):s.active_job&&s.status==='paused'?T('对话已暂停，可在本任务中查看当前作业的进度和结果。'):s.active_job?T('程序正在执行有界作业，结果结算后会回到任务对话。'):T('查看当前阶段和证据；暂停或失败时核对原因后继续。')),
            h('div',{className:'infra-actions'},...actions.filter(a=>labels[a]).map(a=>btn(a==='cancel'&&s.status==='draft'?T('撤销草稿'):labels[a],()=>run(a,{request_id:crypto.randomUUID(),expected_revision:t.revision}),busy,a==='start'||a==='resume')),
              actions.includes('launch-reviewed-baseline')&&btn(T('启动已审批基线'),()=>run('launch-reviewed-baseline',{request_id:'baseline-'+t.id+'-'+t.revision,expected_revision:t.revision}),busy),
              canTest&&btn(T('验收当前服务'),()=>run('test-current-service',{candidate_id:view.service_candidate,launch_job_id:view.service_launch_job_id}),busy),
              actions.includes('edit')&&btn(T('编辑方案'),edit,busy),btn(T('回到任务对话'),openChat,busy),actions.includes('report')&&btn(T('下载验收报告'),()=>run('report',{}),busy))),
          view.request_routing?.origin==='human'&&view.request_routing?.source!=='pending'&&h('details',{className:'infra-card'},
            h('summary',null,T('当前需求判定 · ')+(view.request_routing.label??T('需要澄清'))),
            h('p',null,view.request_routing.reason),
            view.request_routing.missing_fields?.length>0&&h('p',null,T('待补充：')+view.request_routing.missing_fields.join('、')),
            h('p',{className:'infra-meta'},view.request_routing.requires_owner_control?T('任务控制请使用上方Owner操作；聊天判断不会自动开始或恢复任务。'):T('识别结果只限定本次请求的处理范围；执行仍须通过任务状态和权限检查。'))),
          view.authority?.valid===false&&h('p',{className:'infra-error',role:'alert'},T('执行权限不可用：')+view.authority.reason),
          view.session_permission==='observe'&&h('p',{className:'infra-meta'},T('当前会话仅观察。需要执行时在服务器与权限中切换到审阅执行。')),
          s.error&&h('p',{className:'infra-error',role:'alert'},s.error),
          h('section',{className:'infra-card'},h('h3',null,T('方案与执行范围')),h('dl',{className:'infra-plan'},
            line(T('服务器'),assetLabel('machines',p.machine_id)),line(T('执行配额'),p.gpu_ids.map(g=>'GPU '+g).join('、')),line(T('模型'),assetLabel('models',p.model_asset)),line(T('Docker引擎镜像'),assetLabel('images',p.image_asset)),line(T('部署方式'),T('Docker 容器')),
            line(T('引擎源码'),p.engine_source_profile||T('使用登记引擎')),line(T('上下文长度'),p.serving.context_length),line(T('输入长度'),p.workload.input_lengths.join('、')),line(T('并发'),p.workload.concurrency.join('、')),
            p.serving.weight_load_mode==='sequential'&&line(T('权重加载方式'),T('逐个加载权重分片')),
            line(T('每组请求数'),p.workload.requests_per_case),line(T('输出上限'),p.workload.max_new_tokens+' token'),line(T('独立验收'),p.performance_required?T('身份、质量探针与性能矩阵'):T('身份与质量探针')),
            line(T('质量验收样本'),p.workload.quality_cases?.length??T('默认四题')),
            line(T('性能输入'),p.workload.cache_mode==='cold'?T('固定种子的独立输入'):p.workload.cache_mode==='warm_prefix'?T('重复前缀预热'):T('历史重复输入协议')),line(T('输入集种子'),p.workload.seed??T('历史未登记')),
            line(T('TTFT目标'),p.ttft_slo_ms?p.ttft_slo_ms+' ms':T('仅测量，不设达标目标')),p.target_task_id&&line(T('已有部署任务'),p.target_task_id)),
            h('details',null,h('summary',null,T('完整方案参数与授权')),h('pre',null,JSON.stringify(p,null,2)),view.authority?.grant&&h('p',null,T('授权期限：')+new Date(view.authority.grant.expires_at*1000).toLocaleString()))),
          hasExecution&&h('section',{className:'infra-card'},h('h3',null,T('执行进度与协作')),h('p',null,T('当前阶段：')+(phases[s.phase]??s.phase)+(s.active_job?T(' · 作业 ')+s.active_job.slice(0,8):'')),
            h('p',null,(s.strategy.mode==='multi'?T('专家协作'):T('Pilot主控执行'))+' · '+s.strategy.reason),
            (s.strategy.experts??[]).length>0&&h('p',null,T('准入专家：')+s.strategy.experts.map(role=>role==='infra-expert'?T('Infra专家'):T('Repo专家')).join('、')),
            h('details',null,h('summary',null,T('协作决策记录')),h('p',{className:'infra-meta'},T('准入是许可；实际专家参与以会话轨迹为准。')),h('pre',null,JSON.stringify(s.strategy_history,null,2)))),
          view.engine_source&&h('details',{className:'infra-card'},h('summary',null,T('引擎源码与手动操作')),h(EnginePanel,{view:verified?{...view,current_acceptance:verified}:view,busy,run,canDeploy:assets.ready!==false})),
          last&&h('section',{className:'infra-card'},h('h3',null,recorded?T('已记录的独立验收'):current?T('当前独立验收'):T('历史验收记录')),
            recorded&&h('p',null,T('验收作业')+' · ',h('code',null,receipt.job_id),observedAt&&' · ',observedAt),
            recorded&&h('p',{className:'infra-meta'},verified?T('现场核验时实例与回执相符')+' · ':T('此处显示作业回执。可单独核验运行中的实例。'),verified&&acceptanceTime(verified.verified_at)),
            binding&&recorded&&btn(T('核验当前实例'),verifyService,busy||Boolean(latest?.pending)),
            latest?.pending&&h('p',{role:'status'},T('正在核验实例身份与模型文件。')),
            latest?.error&&h('p',{role:'alert'},domainDiagnostic(latest.error)),
            !current&&!recorded&&h('p',{className:'infra-meta'},T('此结果不代表当前候选或服务通过，需重新验收。')),
            h('div',{className:'infra-gates'},...Object.entries(last.gates??{}).map(([k,v])=>{
              if(k==='operator_profile'&&view.recorded_profile_coverage&&view.recorded_profile_coverage.status!=='compute_kernels_observed')
                return h('span',{key:k,className:'infra-fail'},T('服务算子采样')+' · '+(v?T('原作业通过'):T('原作业未通过'))+' · '+(view.recorded_profile_coverage.status==='compute_kernels_missing'?T('缺少计算内核计时'):T('rank 覆盖待核对')))
              const unconfigured=k==='performance'&&(last.performance_target?.configured===false||(last.performance_target==null&&p.ttft_slo_ms==null))
              return h('span',{key:k,className:!current||unconfigured?'infra-meta':v?'infra-pass':'infra-fail'},(({identity:T('服务身份'),quality:T('质量探针'),test_complete:T('测试完整性'),performance:T('性能目标'),operator_profile:T('服务算子采样'),parallel_layout:T('并行布局核验')})[k]??k)+(!current&&!recorded?T(' · 历史'):unconfigured?T(' · 未设置（仅报告测量）'):v?T(' · 通过'):T(' · 未通过')))
            })),
            h('p',{className:'infra-meta'},T('候选 ')+last.candidate_id+' · '+(p.workload.quality_cases?.length?T('质量验收样本')+' '+p.workload.quality_cases.length:T('默认四题'))),
            h('div',{className:'infra-table'},h('table',null,h('thead',null,h('tr',null,...[T('输入/并发'),T('成功/总请求'),T('失败率'),'TTFT P95(ms)','E2E P95(ms)',T('TPOT估算 P95(ms)'),T('请求/s'),T('输出 token/s')].map(label=>h('th',{key:label},label)))),h('tbody',null,...(last.cases??[]).map((c,i)=>h('tr',{key:i},h('td',null,c.input_length+' / '+c.concurrency),h('td',null,c.successful+' / '+c.attempted),h('td',null,c.failure_rate==null?'—':(c.failure_rate*100).toFixed(1)+'%'),...['ttft_p95_ms','latency_p95_ms','tpot_estimate_p95_ms','requests_per_second','output_tokens_per_second'].map(key=>h('td',{key},key==='output_tokens_per_second'&&c.successful===0?T('缺测'):Number.isFinite(c[key])?c[key].toFixed(1):'—'))))))),
            tokenCountMismatches(last.cases),
            profileFailure(last.operator_profile),
            last.parallel_measurement&&h('details',null,h('summary',null,T('并行布局核验')),
              last.parallel_measurement.request_id&&h('p',null,T('请求编号')+' · '+last.parallel_measurement.request_id),
              last.parallel_measurement.reason&&h('p',null,domainDiagnostic(last.parallel_measurement.reason)),
              last.parallel_measurement.pipeline_recommendation?.pipeline_layers&&h('p',null,T('建议各段层数')+' · '+last.parallel_measurement.pipeline_recommendation.pipeline_layers.join(' / ')),
              h(RankActivity,{ranks:last.parallel_measurement.ranks}),
              h(ExpertRouting,{rows:last.parallel_measurement.expert_routing}),
              h(PrefillMeasurement,{value:last.parallel_measurement.prefill_measurement}),
              h(PcpMeasurement,{value:last.parallel_measurement.pcp_measurement,budgets:last.parallel_measurement.rank_budgets}),
              last.parallel_measurement.ranks?.length>0&&h('details',null,h('summary',null,T('各 rank 的测量明细')),h('pre',null,JSON.stringify(last.parallel_measurement.ranks,null,2))),
              /^[a-f0-9]{32}$/.test(last.job_id)&&btn(T('查看原始结果'),()=>evidence('jobs/'+last.job_id+'/result.json'),busy)),
            h(WorkloadEfficiency,{cases:last.cases??[]}),
            h('p',{className:'infra-meta'},T('延迟为客户端流式观测；TPOT按内容块时间估算，无法替代逐token ITL。缺失指标显示—；P95/P99需结合实际样本数，短样本不证明稳定性。未设性能目标时不宣称达标。'))),
          deploymentJob&&h(DeploymentComparison,{key:t.id+'/'+deploymentJob.job_id,task:t,candidate:deploymentJob,tasks}),
          p.kind==='deploy_verify'&&hasExecution&&h(DeploymentOperations,{key:t.id+'/'+sessionId,view,sessionId,tasks,run,machine:assets.machines?.find(m=>m.id===p.machine_id),
            baseline:last?.passed&&last.candidate_id===view.service_candidate&&/^[a-f0-9]{32}$/.test(last.job_id)?last:null,
            disabled:busy||view.session_permission==='observe'||view.authority?.valid===false||!!s.active_job}),
          p.kind==='compare'&&s.experiments.length>0&&h('section',{className:'infra-card'},h('h3',null,T('候选顺序比较')),...p.candidate_ids.map(id=>{const result=s.experiments.filter(r=>r.candidate_id===id).at(-1);return h('div',{key:id},h('strong',null,id),result?h('pre',null,JSON.stringify({gates:result.gates,cases:result.cases},null,2)):h('p',null,T('此候选尚未测试。')))})),
          hasExecution&&h('section',{className:'infra-card'},h('h3',null,T('模型容器')),h('p',null,T('新部署统一Docker；模型只读、任务私有网络与授权GPU。')),h('dl',{className:'infra-plan-grid'},line(T('镜像SHA'),servingImage?.digest),line(T('引擎'),servingImage?.engine??'sglang'),line(T('最近容器ID'),containerLoad?.container_id),line(T('验收状态'),recorded?T(verified?'现场核验时实例与回执相符':'已记录验收，实例待核验'):current&&last?.passed?T('当前容器验收通过'):current?T('当前测试未通过'):T('当前无有效验收')))),
          candidates.length>0&&h('details',{className:'infra-card'},h('summary',null,T('部署候选（')+candidates.length+'）'),...candidates.map(c=>h('details',{key:c.id},h('summary',null,c.id+(view.service_candidate===c.id?T(' · 当前服务'):'')),h('pre',null,JSON.stringify(c,null,2))))),
          (settled.length>0||s.hypotheses.length>0)&&h('section',{className:'infra-card'},h('h3',null,T('故障分析与原始证据')),...s.hypotheses.map((v,i)=>h('p',{key:i},T('待证据复核的假设：')+v.cause)),...settled.map(e=>h('div',{className:'infra-evidence',key:e.seq},h('span',null,'#'+e.seq+' · '+e.data.action+' · '+e.data.status),btn(T('查看原始结果'),()=>evidence(e.data.evidence),busy),btn(T('查看引擎日志'),()=>evidence(e.data.evidence.replace('result.json','engine.log')),busy),e.data.result.error&&h('p',{className:'infra-error'},e.data.result.error.slice(0,600)),interruptedProfile(e.data)))),
          s.session_id===sessionId&&view.service_exits?.map(row=>serviceExitView(row,evidence,busy)),
          h('details',{className:'infra-card'},h('summary',null,T('用量与预算')),h('p',null,T('累计预算占用 ')+budget.used_tokens.toLocaleString()+' token · '+budget.requests+T(' 次模型请求 · API费用未计价')),budget.estimated&&h('p',{className:'infra-meta'},T('包含未返回usage请求的保守预留；此部分是预算占用估算，不是已确认的API用量。')),
            budget.last_stop&&h('p',{className:'infra-meta'},T('上次预算停止：')+budget.last_stop.reason),h('label',null,T('累计预算（空值表示无累计上限）'),h('input',{type:'number',min:1000,value:quota,onChange:e=>setQuota(e.target.value)})),btn(T('保存预算'),()=>run('budget',{request_id:crypto.randomUUID(),expected_revision:budget.revision,max_tokens:quota===''?null:Number(quota)}),busy)))
      }
      function CalibrationTask({view,sessionId,busy,run,evidence,openChat,assets}){
        useLocale()
        const {task,authority}=view,{plan,state}=task
        const outcome=state.outcome,job=outcome?.job_id??state.active_job
        const event=view.events.findLast(e=>e.kind==='job_settled'&&e.data.action==='calibrate'&&e.data.id===job)?.data
        const receipt=event?.result,path=/^[a-f0-9]{32}$/.test(job)?'jobs/'+job+'/result.json':null
        const sameSession=sessionId===state.session_id
        const bound=sameSession&&path&&outcome?.kind==='capacity_calibration'&&outcome.task_id===task.id
        const dispatchFailed=bound&&state.status==='failed'&&!state.active_job&&outcome.passed===false&&outcome.dispatch_state==='not_started'
        const recorded=bound&&!dispatchFailed&&outcome.evidence===path&&outcome.capacity_verified===false&&outcome.cleanup_confirmed===true
        const candidate=view.candidates.find(c=>c.kind==='capacity_calibration'&&c.id===event?.candidate_id)
        const failure=bound&&!dispatchFailed&&outcome.passed===false&&outcome.evidence===path&&event?.evidence===path&&
          ['failed','cancelled'].includes(state.status)&&event.status===state.status&&outcome.failure_log
        const failureLabels=localizedMap({weight_loader_thread_creation:'权重加载器创建线程失败',container_oom:'容器内存耗尽',
          dependency_import:'依赖导入失败',capacity:'内存或显存不足',communication_timeout:'设备通信超时',compilation:'引擎编译失败',
          musa_linker_resource_unavailable:'MUSA 设备链接器报告资源暂不可用',musa_tp_stream_resource_unavailable:'TP 通信器创建 MUSA 设备流时资源暂不可用',unclassified:'原因尚未确定'})
        const checkedFailure=failure?.status==='captured'&&evidenceSha(failure.sha256)&&typeof failure.oom_killed==='boolean'&&
          ['status','sha256','failure_layer','exit_code','oom_killed','container_state'].every(k=>failure[k]===receipt?.failure_log?.[k])
        const streamCheck=checkedFailure&&failure.failure_layer==='musa_tp_stream_resource_unavailable'&&
          failure.next_check==='inspect_device_stream_and_pid_events'&&receipt.failure_log.next_check===failure.next_check
        const comparison=streamCheck&&failure.stream_comparison
        const paired=comparison&&Number.isSafeInteger(comparison.tp_ranks)&&comparison.tp_ranks>1&&comparison.tp_ranks===plan.gpu_ids.length&&
          typeof comparison.procedure==='string'&&typeof comparison.interpretation==='string'&&
          sameFields(comparison,receipt.failure_log.stream_comparison)
        const events=checkedFailure&&failure.cgroup_events
        const eventWindow=events&&Number.isSafeInteger(events.sample_count)&&events.sample_count>=2&&sameFields(events,receipt.failure_log.cgroup_events)
        const pidWindow=checkedFailure&&failure.pid_limit_window
        const pidMeasured=pidWindow?.counter==='pids.events.max'&&sameFields(pidWindow,receipt.failure_log.pid_limit_window)&&
          sameFields(receipt.failure_log.pid_limit_window,pidWindow)&&
          [pidWindow.first,pidWindow.last,pidWindow.sample_count].every(Number.isSafeInteger)&&pidWindow.first>=0&&
          pidWindow.last>=pidWindow.first&&pidWindow.sample_count>=2&&Number.isFinite(pidWindow.first_at)&&
          Number.isFinite(pidWindow.last_at)&&pidWindow.first_at>0&&pidWindow.last_at>pidWindow.first_at
        const measured=recorded&&outcome.passed===true&&event?.status==='completed'&&event.evidence===path&&receipt?.passed===true&&receipt.cleanup_confirmed===true&&
          receipt.capacity_verified===false&&receipt.task_id===task.id&&candidate&&candidate.digest===receipt.candidate_digest&&
          receipt.model_manifest_sha256===candidate.model_manifest_digest&&receipt.image_digest===candidate.image_digest&&
          JSON.stringify(receipt.gpu_ids)===JSON.stringify(plan.gpu_ids)&&receipt.workload?.input_tokens===plan.workload.input_lengths[0]&&
          receipt.workload.concurrency===plan.workload.concurrency[0]&&receipt.workload.output_tokens===plan.workload.max_new_tokens
        const buttons=localizedMap({start:'开始单次校准',cancel:'取消任务',recover:'核对并回收本次校准容器'})
        const dispatchStages=localizedMap({log:'准备作业日志',environment:'准备运行环境',spawn:'启动执行器进程'})
        const check=state.phase==='recover'&&job&&state.recovery_check?.job_id===job&&state.recovery_check
        const checkStage=check&&({probe:T('核对原执行器身份'),recover_calibration:T('读取原作业并核对回收')})[check.action]
        const checkReason=check&&({timeout:T('连接检查超时'),connection_lost:T('连接中断')})[check.reason]
        return h('section',{className:'infra-card'},h('div',{className:'infra-heading'},h('strong',null,T('容量校准')),h('span',{role:'status'},statuses[state.status])),
          h('h2',null,planTitle(plan)),h('p',null,plan.machine_id+' · GPU '+plan.gpu_ids.join(', ')+' · '+T('模型资产')+' '+plan.model_asset+' · '+T('镜像资产')+' '+plan.image_asset+' · '+plan.serving.context_length+' tokens'),
          proposalScope(plan,authority?.grant?.limits,!dispatchFailed),
          state.phase==='recover'&&h('p',{role:'alert'},T('容器回收尚待核对。请从原任务恢复。')),
          checkStage&&checkReason&&h('p',null,acceptanceTime(check.checked_at),' · ',checkStage,' · ',checkReason,' · ',T('恢复原连接后，可再次核对同一作业。')),
          state.status==='draft'&&authority?.valid===false&&h('p',{role:'alert'},domainDiagnostic(authority.reason)),
          state.status==='draft'&&view.session_permission==='observe'&&h('p',null,T('当前会话仅观察。需要执行时在服务器与权限中切换到审阅执行。')),
          state.error&&!dispatchFailed&&h('p',{role:'alert'},domainDiagnostic(state.error)),
          sameSession&&job&&h('p',null,T('校准作业')+' · ',h('code',null,job)),
          dispatchFailed&&h('div',{role:'alert'},h('strong',null,T('校准未派发，尚未创建容器。')),
            outcome.dispatch_stage&&h('p',null,T('失败阶段')+' · '+(dispatchStages[outcome.dispatch_stage]??outcome.dispatch_stage)),
            outcome.error&&h('p',null,outcome.error==='Worker failed to start'?T('执行器进程未能启动。'):domainDiagnostic(outcome.error))),
          recorded&&h('p',null,T('已核实本次容器回收。')),
          checkedFailure&&h('p',null,T('校准失败原因')+' · '+(failureLabels[failure.failure_layer]??failureLabels.unclassified)+
            (Number.isInteger(failure.exit_code)?' · '+T('容器退出码')+' '+failure.exit_code:'')+' · OOM '+(failure.oom_killed?T('是'):T('否'))),
          checkedFailure&&failure.failure_layer==='musa_linker_resource_unavailable'&&failure.next_check==='inspect_linker_threads_and_cgroup_events'&&
            receipt.failure_log.next_check===failure.next_check&&h('p',null,T('核对该版本工具链的链接线程设置，以及同次容器的 PID 和内存事件。')),
          streamCheck&&(paired?h('div',null,h('p',null,T('建议的空载对照 · {ranks} 个 rank').replace('{ranks}',comparison.tp_ranks),' · ',T(comparison.procedure)),
            h('p',null,T(comparison.interpretation))):h('p',null,T('核对通信器初始化时的设备流和线程资源，并查看同一容器的 PID 与内存事件。'))),
          eventWindow&&h('p',null,T('同一容器采样期间的新增事件')+' · '+T('采样次数')+' '+events.sample_count,
            ...['pids.events.local.max','memory.events.local.oom_kill'].filter(k=>Number.isSafeInteger(events[k])&&events[k]>=0)
              .map(k=>' · '+k+' '+events[k])),
          pidMeasured&&h('p',null,T('PID 限额计数')+' · pids.events.max '+pidWindow.first+' → '+pidWindow.last+
            ' · '+T('采样次数')+' '+pidWindow.sample_count+' · '+T('覆盖时长')+' '+measurementNumber(pidWindow.last_at-pidWindow.first_at)+' s',
            h('small',null,' · '+T('此计数来自容器的 cgroup，无法定位触发限额的线程。'))),
          failure&&!checkedFailure&&h('p',null,T('本次失败的诊断原件未能核实。')),
          measured&&h('div',null,h('p',null,T('固定负载测量已完成，部署容量仍待核验。')),
            calibrationMeasurementsView(receipt.observations,outcome.missing_measurements,plan.gpu_ids,receipt.rank_diagnostic)),
          sameSession&&path&&!dispatchFailed&&event?.evidence===path&&btn(T('查看原始结果'),()=>evidence(path),busy),
          h('div',{className:'infra-actions'},...view.actions.filter(a=>Object.hasOwn(buttons,a)).map(a=>btn(buttons[a],()=>run(a,{request_id:crypto.randomUUID(),expected_revision:task.revision}),busy||!sameSession||(a==='start'&&(assets.ready===false||view.session_permission==='observe')),a==='start',{key:a})),
            btn(T('回到任务对话'),openChat,busy),(recorded||dispatchFailed)&&view.actions.includes('report')&&btn(T('下载校准报告'),()=>run('report',{}),busy)))
      }
      function ResourceCredential({busy,act}){useLocale();
        const input=(label,value,change,props={})=>h('label',null,label,h('input',{value,disabled:busy,onChange:e=>change(e.target.value),...props}))
          const [kind,setKind]=useState('password'),[label,setLabel]=useState(''),[value,setValue]=useState('')
          return h('details',{className:'infra-card'},h('summary',null,T('添加连接凭据')),h('form',{onSubmit:async e=>{e.preventDefault();const v=await act('secret',{label,kind,value});if(v){setValue('');setLabel('')}}},
            input(T('凭据名称'),label,setLabel,{required:true}),h('label',null,T('类型'),h('select',{value:kind,disabled:busy,onChange:e=>setKind(e.target.value)},h('option',{value:'password'},T('密码')),h('option',{value:'private_key'},T('私钥')))),
            kind==='password'?input(T('密码'),value,setValue,{type:'password',required:true,autoComplete:'new-password'}):h('label',null,T('私钥内容'),h('textarea',{value,disabled:busy,required:true,rows:5,onChange:e=>setValue(e.target.value)})),
            h('p',{className:'infra-meta'},T('凭据由 Pilot Host 加密保存，登记与观测结果不返回明文。加密私钥可使用 Host 的 SSH Agent。')),h('button',{disabled:busy,type:'submit'},T('加密保存凭据'))))
        }
      function reviewCpuSet(raw,cores,cpu) {
        const ids=cpu?.affinity_ids
        const available=Array.isArray(ids)&&ids.length>0&&ids.length===cpu.affinity_cores&&new Set(ids).size===ids.length&&ids.every(id=>Number.isSafeInteger(id)&&id>=0)?ids:null
        if(!raw.trim())return {available}
        if(!available)return {error:T('当前整机观测缺少完整的 CPU 亲和集，请重新观测')}
        const selected=new Set()
        for(const part of raw.split(/[,，]/)){
          const range=/^(\d{1,4})(?:-(\d{1,4}))?$/.exec(part.trim())
          if(!range)return {available,error:T('请输入 CPU 编号或连续范围，以逗号分隔。')}
          const start=Number(range[1]),end=Number(range[2]??range[1])
          if(end<start||end>8191)return {available,error:T('CPU 编号需在 0–8191 之间，范围按升序填写。')}
          if(end-start+1+selected.size>Math.min(cores,256))return {available,error:T('CPU 编号必须唯一，且数量不能超过申请的 CPU 核数')}
          for(let id=start;id<=end;id++){
            if(selected.has(id))return {available,error:T('CPU 编号必须唯一，且数量不能超过申请的 CPU 核数')}
            if(!available.includes(id))return {available,error:T('申请的 CPU 编号超出当前观测允许的亲和集')}
            selected.add(id)
          }
        }
        return {available,ids:[...selected].sort((a,b)=>a-b)}
      }
      function reviewPidLimit(raw,maximum=1024) {
        const text=String(raw??'').trim()
        const value=text===''?undefined:Number(text)
        if(text!==''&&(!/^\d+$/.test(text)||!Number.isSafeInteger(value)||value<64||value>1024))return {error:T('PID 配额须为 64–1024 的整数。')}
        if((value??512)>maximum)return {error:T('申请的 PID 配额超过已登记的节点上限。')}
        return {value}
      }
      function Resources({sessionId,proposalId,onTask,onInvalidSession}) {useLocale();
        const [data,setData]=useState(null),[chosen,setChosen]=useState(''),[editing,setEditing]=useState(null),[analysis,setAnalysis]=useState(null),[model,setModel]=useState(''),[context,setContext]=useState(4096),[concurrency,setConcurrency]=useState(2),[busy,setBusy]=useState(false),[error,setError]=useState(''),[pollError,setPollError]=useState(''),[policy,setPolicy]=useState(null),[gpuText,setGpuText]=useState(''),[portText,setPortText]=useState(''),[networkText,setNetworkText]=useState(''),[planning,setPlanning]=useState(false),[limits,setLimits]=useState({cpu_cores:4,memory_gib:16,disk_gib:5,duration_seconds:2400}),[reason,setReason]=useState(T('根据整机观测与容量分析开展隔离推理验证'))
        const [cpuText,setCpuText]=useState(''),[pidText,setPidText]=useState('')
        const generation=useRef(0),reading=useRef(0)
        const focusRef=useRef(null),selectedProposal=proposalId&&data?.proposals.find(p=>p.id===proposalId&&p.root_session===sessionId)
        useEffect(()=>{if(selectedProposal)focusRef.current?.focus()},[selectedProposal?.id])
        async function refresh(background=false){
          if(background===true&&reading.current)return
          const ticket=++generation.current
          reading.current=ticket
          try{
            const v=await rpc('resource-catalog',{session_id:sessionId??''})
            if(ticket!==generation.current)return
            setData(v);setPollError('')
            setChosen(old=>v.servers.some(s=>s.id===old)?old:v.servers[0]?.id??'')
            setModel(old=>old||v.assets.models[0]?.id||'')
            if(v.session_selection?.status==='missing')onInvalidSession?.(v.session_selection.session_id)
          }catch(e){if(ticket===generation.current)setPollError(e.message)}
          finally{if(reading.current===ticket)reading.current=0}
        }
        useEffect(()=>{refresh();const timer=setInterval(()=>refresh(true),8000);return()=>{clearInterval(timer);generation.current++}},[sessionId])
        const server=data?.servers.find(s=>s.id===chosen)
        useEffect(()=>{if(!data)return;const available=data.assets.models.filter(m=>onMachine(m,server));if(!available.some(m=>m.id===model)){setModel(available[0]?.id??'');setAnalysis(null);setPlanning(false)}},[chosen,data?.assets?.models])
        useEffect(()=>{setPolicy(server?.policy??null);setPortText((server?.policy.network_ports??[]).join(','));setNetworkText((server?.policy.distributed_networks??[]).join(','));setGpuText(server?.policy.approvable_gpu_ids.join(',')??'');setCpuText('');setPidText('');setPlanning(false);setAnalysis(null)},[chosen,server?.revision])
        async function act(method,args={}){setBusy(true);setError('');try{const v=await rpc('resource-'+method,args);if(method==='assess'){setAnalysis(v);if(v.suggested_limits)setLimits(v.suggested_limits)}if(method==='observe')setAnalysis(null);if(method==='propose'){setPlanning(false);onTask(v.root_session,false)}if(method==='execute')onTask(v.sessionId,true);await refresh();return v}catch(e){setError(e.message);return null}finally{setBusy(false)}}
        const input=(label,value,change,props={})=>h('label',null,label,h('input',{value,disabled:busy,onChange:e=>change(e.target.value),...props}))
        const endpoint=()=>({host:'',port:22,username:'',auth:'password',credential_ref:null,fingerprint:null})
        const form=editing
        const localServer=form&&data?.servers.find(s=>s.connection.transport==='local')
        const editingRegisteredLocal=!!localServer&&form.expected_revision>0&&form.server_id===localServer.id
        const updateConnection=value=>setEditing(s=>({...s,connection:{...s.connection,...value}}))
        function renderEndpoint(value,index){
          const update=patch=>{if(index==='target')updateConnection({target:{...value,...patch}});else updateConnection({jumps:form.connection.jumps.map((v,i)=>i===index?{...v,...patch}:v)})}
          return h('fieldset',{key:index},h('legend',null,index==='target'?T('目标服务器'):T('跳板 ')+(index+1)),
            h('div',{className:'infra-form-grid'},input(T('主机 / IP'),value.host,v=>update({host:v}),{required:true}),input(T('SSH端口'),value.port,v=>update({port:Number(v)}),{type:'number',min:1,max:65535,required:true}),input(T('登录用户'),value.username,v=>update({username:v}),{required:true}),
              h('label',null,T('认证方式'),h('select',{value:value.auth,disabled:busy,onChange:e=>update({auth:e.target.value,credential_ref:null})},h('option',{value:'password'},T('密码')),h('option',{value:'private_key'},T('私钥')),h('option',{value:'agent'},T('Pilot Host 的 SSH Agent'))))),
            value.auth!=='agent'&&h('label',null,T('已保存凭据'),h('select',{value:value.credential_ref??'',disabled:busy,onChange:e=>update({credential_ref:e.target.value||null})},h('option',{value:''},T('请选择凭据')),...(data.credentials??[]).filter(c=>c.kind===value.auth).map(c=>h('option',{key:c.credential_ref,value:c.credential_ref},c.label)))),
            h('p',{className:'infra-meta'},T('指纹：')+(value.fingerprint??T('未核对；首次连接不会提交此跳凭据。'))),
            index!=='target'&&btn(T('移除此跳板'),()=>updateConnection({jumps:form.connection.jumps.filter((_,i)=>i!==index)}),busy))
        }
        if(!data)return pollError||error?h('section',{className:'infra-card'},h('p',{className:'infra-error',role:'alert'},T('资源读取失败：')+(error||pollError)),btn(T('重试读取资源'),refresh,busy)):h('p',null,T('正在读取服务器与权限…'))
        const reviewAssets=planning&&server&&analysis?.server_id===chosen?{
          ...data.assets,machines:data.assets.machines.filter(m=>m.id===chosen).map(m=>({...m,allowed_gpu_ids:server.policy.approvable_gpu_ids,
            max_deployment_memory_fraction:m.max_deployment_memory_fraction??deploymentMemoryLimit(server)})),
          images:data.assets.images.filter(image=>analysis.engines.some(e=>e.compatible&&e.id===image.id)),
        }:null
        const reviewPlan=reviewAssets&&fresh(reviewAssets,analysis.suggested_image_asset??analysis.engines.find(e=>e.compatible)?.id,true)
        const cpuSelection=reviewCpuSet(cpuText,limits.cpu_cores,server?.observation?.cpu)
        const savedPidCeiling=server?.policy.max_pid_limit??512
        const policyPid=reviewPidLimit(policy?.max_pid_limit)
        const taskPid=reviewPidLimit(pidText,savedPidCeiling)
        const fractionText=String(policy?.max_deployment_memory_fraction??'').trim()
        const policyFraction=fractionText===''?undefined:Number(fractionText)
        const fractionError=policyFraction!==undefined&&(!/^(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/.test(fractionText)||!validMemoryFraction(policyFraction))
        function savePolicy(){
          if(busy||policyPid.error||fractionError)return
          const next={...policy,approvable_gpu_ids:numberList(gpuText),network_ports:numberList(portText),distributed_networks:networkText.split(/[,，]/).map(s=>s.trim()).filter(Boolean)}
          if(!next.deployment_pid_parent?.trim())delete next.deployment_pid_parent
          else next.deployment_pid_parent=next.deployment_pid_parent.trim()
          if(policyPid.value===undefined)delete next.max_pid_limit
          else next.max_pid_limit=policyPid.value
          if(policyFraction===undefined)delete next.max_deployment_memory_fraction
          else next.max_deployment_memory_fraction=policyFraction
          return act('policy',{server_id:chosen,expected_revision:server.revision,policy:next})
        }
        function submitPlan(plan){
          if(busy||cpuSelection.error||taskPid.error)return
          const selected=reviewAssets?.machines.find(m=>m.id===plan.machine_id)
          if(!selected||memoryFractionIssue(plan.serving?.mem_fraction_static??.18,selected,true))return
          const reviewed={...limits}
          if(cpuSelection.ids)reviewed.cpu_ids=cpuSelection.ids
          if(taskPid.value===undefined)delete reviewed.pid_limit
          else reviewed.pid_limit=taskPid.value
          return act('propose',{request_id:crypto.randomUUID(),plan,limits:reviewed,reason})
        }
        return h('div',{className:'infra-stack'},pollError&&h('p',{className:'infra-meta',role:'status'},T('资源刷新暂时中断：')+pollError),error&&h('p',{className:'infra-error',role:'alert'},domainDiagnostic(error)),
          proposalId&&!selectedProposal&&h('p',{role:'status'},T('当前审批列表未找到这份申请。')+' '+proposalId),
          h('section',{className:'infra-card'},h('h2',null,T('服务器资源与权限')),h('p',null,T('整机观测 → 容量与栈分析 → 有界资源方案 → 一次性审批 → 启动与独立验收')),
            h('p',{className:'infra-meta'},T('观测所有设备与进程，任务按单独授权执行。连接、观测和推理执行是分别核验的能力。')),
            h('div',{className:'infra-actions'},...data.servers.map(s=>btn(s.label+(chosen===s.id?T(' · 当前'):''),()=>{setChosen(s.id);setEditing(null);setPlanning(false)},busy)),btn(T('添加服务器'),()=>setEditing({request_id:crypto.randomUUID(),server_id:'',expected_revision:0,label:'',enabled:false,connection:{transport:'ssh',origin:'pilot_host',target:endpoint(),jumps:[],prerequisite:''}}),busy)),
            data.session_permission&&h('label',null,T('当前会话权限'),h('select',{value:data.session_permission.mode,disabled:busy,onChange:e=>act('session-permission',{session_id:sessionId,mode:e.target.value})},h('option',{value:'observe'},T('仅观察与分析')),h('option',{value:'review'},T('审阅后执行'))))),
          editing&&h('section',{className:'infra-card'},h('h3',null,form.expected_revision?T('编辑服务器连接'):T('添加服务器')),h('form',{onSubmit:async e=>{e.preventDefault();const v=await act('save',form);if(v){setChosen(v.id);setEditing(null)}}},
            h('div',{className:'infra-form-grid'},input(T('资源ID'),form.server_id,v=>setEditing(s=>({...s,server_id:v})),{required:true,pattern:'[A-Za-z0-9_-]+',readOnly:form.expected_revision>0}),input(T('显示名称'),form.label,v=>setEditing(s=>({...s,label:v})),{required:true,minLength:2})),
            h('label',null,T('访问方式'),h('select',{value:form.connection.transport,disabled:busy||editingRegisteredLocal,onChange:e=>updateConnection({transport:e.target.value,target:['manual','local'].includes(e.target.value)?null:form.connection.target??endpoint(),jumps:[]})},h('option',{value:'local',disabled:!!localServer&&!editingRegisteredLocal},T('Pilot Host 本机')),h('option',{value:'ssh'},T('直接 SSH')),h('option',{value:'ssh_chain'},T('多跳 SSH / 堡垒跳板')),h('option',{value:'existing_tunnel'},T('现有转发隧道')),h('option',{value:'manual'},T('VPN / 网页堡垒等人工前置接入')))),
            form.connection.transport==='ssh_chain'&&h('div',null,...form.connection.jumps.map(renderEndpoint),btn(T('添加跳板'),()=>updateConnection({jumps:[...form.connection.jumps,endpoint()]}),busy||form.connection.jumps.length>=4)),
            form.connection.target&&renderEndpoint(form.connection.target,'target'),
            h('label',null,T('Docker 访问方式'),h('select',{value:form.docker?.mode??'direct',disabled:busy,onChange:e=>setEditing(v=>({...v,docker:{mode:e.target.value,credential_ref:null}}))},h('option',{value:'direct'},T('当前 SSH 用户直接访问')),h('option',{value:'sudo_nopasswd'},T('sudo 免密访问')),h('option',{value:'sudo_password'},T('sudo 密码访问')))),
            form.docker?.mode==='sudo_password'&&h('label',null,T('Docker sudo 密码凭据'),h('select',{required:true,value:form.docker.credential_ref??'',disabled:busy,onChange:e=>setEditing(v=>({...v,docker:{...v.docker,credential_ref:e.target.value||null}}))},h('option',{value:''},T('选择已加密保存的密码')),...(data.credentials??[]).filter(c=>c.kind==='password').map(c=>h('option',{key:c.credential_ref,value:c.credential_ref},c.label)))),
            h('label',null,T('接入前置条件'),h('textarea',{rows:2,value:form.connection.prerequisite,disabled:busy,onChange:e=>updateConnection({prerequisite:e.target.value})})),
            h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:form.enabled,disabled:busy,onChange:e=>setEditing(s=>({...s,enabled:e.target.checked}))}),T('启用资源')),
            h('div',{className:'infra-actions'},h('button',{type:'submit',disabled:busy,className:'infra-primary'},T('保存服务器')),btn(T('取消编辑'),()=>setEditing(null),busy))),h(ResourceCredential,{busy,act})),
          server&&h('section',{className:'infra-card'},h('div',{className:'infra-heading'},h('h2',null,server.label),btn(T('编辑连接'),()=>setEditing({request_id:crypto.randomUUID(),server_id:server.id,expected_revision:server.revision,label:server.label,enabled:server.enabled,connection:structuredClone(server.connection),docker:structuredClone(server.docker??{mode:'direct',credential_ref:null})}),busy)),
            h('p',null,T('接入：')+server.connection.transport+' · '+(server.enabled?T('已启用'):T('已停用'))+T(' · 节点执行器：')+(server.executor_available?T('已登记；任务仍须核验与审批'):T('未准备，可先连接与检测环境'))),
            server.node_readiness&&h('section',{role:'status'},h('p',null,T('节点已核验资产 ')+server.node_readiness.ready_assets+T(' 项')),...server.node_readiness.reasons.map(reason=>h('p',{className:'infra-meta',key:reason},reason))),
            h('div',{className:'infra-actions'},btn(T('测试连接'),()=>act('test',{server_id:chosen}),busy),btn(T('刷新整机观测'),()=>act('observe',{server_id:chosen}),busy||!server.enabled),
              btn(T('刷新宿主机与 Docker 父级的 PID 余量'),()=>act('observe',{server_id:chosen,deployment_pid_headroom:true}),busy||!server.enabled)),
            server.last_connection_test&&h('section',null,h('p',null,T('连接结果：')+(server.last_connection_test.ready?T('通过'):server.last_connection_test.message??server.last_connection_test.stage)),
              server.last_connection_test.stage==='host_identity'&&h('div',null,h('p',null,T('第 ')+(server.last_connection_test.hop+1)+T(' 跳指纹：')+server.last_connection_test.fingerprint),h('p',{className:'infra-meta'},T('先向资源管理员核对指纹；确认后再测试，才会提交凭据。')),btn(T('确认已核对的主机指纹'),()=>act('trust',{server_id:chosen,expected_revision:server.revision,hop:server.last_connection_test.hop,fingerprint:server.last_connection_test.fingerprint}),busy))),
            server.observation&&h('section',null,h('h3',null,T('整机当前状态 · ')+new Date(server.observation.received_at*1000).toLocaleString()),h('p',null,(server.observation.identity.hostname??T('未知主机'))+' · '+server.observation.accelerator_platform+' · '+server.observation.cpu.logical_cores+T(' 个逻辑CPU · 可用内存 ')+(server.observation.memory.available_bytes==null?T('未知'):(server.observation.memory.available_bytes/1024**3).toFixed(1))+' GiB'),
              server.observation.gpus?.length>0&&h('p',{className:'infra-meta',role:'status'},server.observation.gpu_processes_known===true?T('GPU进程占用查询完整'):T('GPU进程占用未知，请刷新整机观测并检查设备查询；未知设备不推荐或执行。')),
              h('div',{className:'infra-table'},h('table',null,h('thead',null,h('tr',null,...['GPU',T('型号'),T('空闲 / 总显存 MiB'),T('占用进程'),T('可审批')].map(x=>h('th',{key:x},x)))),h('tbody',null,...server.observation.gpus.map(g=>h('tr',{key:g.index},h('td',null,g.index),h('td',null,g.name),h('td',null,(g.free_mib??T('未知'))+' / '+(g.total_mib??T('未知'))),h('td',null,server.observation.gpu_processes.filter(p=>p.gpu_uuid===g.uuid).map(p=>p.owner+' / PID '+p.pid).join('；')||(server.observation.gpu_processes_known===true?T('无'):T('未知'))),h('td',null,server.policy.approvable_gpu_ids.includes(g.index)?T('可提交审批'):T('仅观察'))))))),
              h('details',null,h('summary',null,T('CPU、全部磁盘与进程摘要')),h('pre',null,JSON.stringify({cpu:server.observation.cpu,memory:server.observation.memory,disks:server.observation.disks,processes:server.observation.processes,process_count:server.observation.process_count,limitations:server.observation.limitations},null,2))))),
          server&&server.connection.transport!=='local'&&h(PDSiteCheck,{key:'site-'+server.id+'-'+server.revision,serverId:server.id,registrationRevision:server.revision}),
          server&&h(ExecutorControl,{key:server.id,server}),
          server&&h(DockerControl,{key:'docker-'+server.id,server,onOpenTask:async c=>{if(c.kind==='software'){openBuild({taskId:c.task_id});return}try{const v=await rpc('open',{task_id:c.task_id});onTask(String(v.sessionId),true)}catch(e){setError(e.message)}}}),
          server&&policy&&h('details',{className:'infra-card'},h('summary',null,T('所有者权限上限 · 当前 ')+(policy.mode==='observe'?T('仅观察'):T('审阅执行'))),h('p',{className:'infra-meta'},T('上限允许 Agent 提交申请，不直接授权任务。每次变更会使旧方案和授权失效。')),
            h('label',null,T('服务器权限'),h('select',{value:policy.mode,disabled:busy,onChange:e=>setPolicy(s=>({...s,mode:e.target.value}))},h('option',{value:'observe'},T('仅观察')),h('option',{value:'review'},T('审阅执行')))),
            input(T('可审批 GPU 编号，以逗号分隔'),gpuText,setGpuText),
            h('fieldset',null,h('legend',null,T('允许业务操作')),...Object.entries({assets:T('模型/镜像导入'),downloads:T('资源下载'),containers:T('本任务容器'),software:T('软件与算子工作区'),network:T('多节点网络检查'),inference:T('推理部署和测试'),profiling:T('性能剖析')}).map(([key,label])=>{const allowed=policy.operations??['assets','downloads','containers','inference',...(policy.allow_source_edit?['software']:[])];return h('label',{key,className:'infra-check'},h('input',{type:'checkbox',disabled:busy,checked:allowed.includes(key),onChange:e=>setPolicy(v=>({...v,operations:e.target.checked?[...allowed,key]:allowed.filter(x=>x!==key)}))}),label)})),
            input(T('允许网络检查端口（逗号分隔）'),portText,setPortText),
            input(T('额外允许的跨机 IPv4 网段（CIDR，逗号分隔）'),networkText,setNetworkText),
            h('p',{className:'infra-meta'},T('RFC 1918 地址兼容既有策略；其他网段由所有者明确登记，地址仍须在节点核验接口中。网段登记不证明网络隔离。')),
            h('label',null,T('GPU 占用策略'),h('select',{value:policy.gpu_sharing??'exclusive',disabled:busy,onChange:e=>setPolicy(v=>({...v,gpu_sharing:e.target.value}))},h('option',{value:'exclusive'},T('仅使用无业务占用设备')),h('option',{value:'shared'},T('允许共享已有占用设备')))),
            h('div',{className:'infra-form-grid'},...Object.entries({max_cpu_cores:T('CPU核心上限'),max_memory_gib:T('内存上限 GiB'),max_disk_gib:T('工作区磁盘上限 GiB'),max_duration_seconds:T('授权时限上限 秒')}).map(([k,label])=>input(label,policy[k],v=>setPolicy(s=>({...s,[k]:Number(v)})),{type:'number',min:1}))),
            input(T('Docker 父级（可选，默认沿用已核验容器）'),policy.deployment_pid_parent??'',v=>setPolicy(s=>({...s,deployment_pid_parent:v})),{maxLength:1024}),
            input(T('普通部署 PID 配额上限（可留空）'),policy.max_pid_limit??'',v=>setPolicy(s=>({...s,max_pid_limit:v})),{inputMode:'numeric',placeholder:'512','aria-invalid':!!policyPid.error}),
            h('p',{className:'infra-meta'},T('已登记的节点 PID 上限')+' · '+savedPidCeiling+' · '+T('留空使用默认值 512。PID 配额计入容器内的进程和线程。')),
            policyPid.error&&h('p',{className:'infra-error',role:'alert'},policyPid.error),
            input(T('单机部署显存比例上限（可留空）'),policy.max_deployment_memory_fraction??'',v=>setPolicy(s=>({...s,max_deployment_memory_fraction:v})),
              {inputMode:'decimal',placeholder:'0.6','aria-invalid':fractionError}),
            h('p',{className:'infra-meta'},T('留空使用 0.6。超过 0.6 的部署须单独申请资源审批。')),
            fractionError&&h('p',{className:'infra-error',role:'alert'},T('单机部署显存比例须大于等于 0.05 且小于 1。')),
            h('label',{className:'infra-check'},h('input',{type:'checkbox',checked:policy.allow_source_edit,disabled:busy,onChange:e=>setPolicy(s=>({...s,allow_source_edit:e.target.checked}))}),T('允许任务内请求适配及登记引擎源码修改')),btn(T('保存权限上限'),savePolicy,busy||!!policyPid.error||fractionError)),
          server&&h('section',{className:'infra-card'},h('h3',null,T('模型容量与引擎选择')),h('div',{className:'infra-form-grid'},h('label',null,T('模型'),h('select',{value:model,disabled:busy,onChange:e=>{setModel(e.target.value);setAnalysis(null);setPlanning(false)}},...data.assets.models.filter(m=>onMachine(m,server)).map(m=>h('option',{key:m.id,value:m.id},m.label??m.id)))),input(T('上下文长度'),context,v=>{setContext(Number(v));setAnalysis(null);setPlanning(false)},{type:'number',min:512,max:32768}),input(T('并发'),concurrency,v=>{setConcurrency(Number(v));setAnalysis(null);setPlanning(false)},{type:'number',min:1,max:32})),
            btn(T('分析整机与适配方案'),()=>act('assess',{server_id:chosen,model_asset:model,context_length:context,concurrency}),busy||!server.observation||!model),
            analysis&&h('section',null,h('p',null,domainDiagnostic(analysis.requirements.reason)),h('p',null,T('规划最小显存：')+(analysis.requirements.minimum_gpu_gib?.toFixed(2)??T('未知'))+T(' GiB · 建议可审批设备：')+(analysis.suggested_gpu_ids.join(',')||T('尚无满足条件的设备'))),
              Number.isSafeInteger(analysis.requirements.text_kv_bytes_at_load_fp16)&&h('p',null,T('按文本配置估算的 KV')+' · '+(analysis.requirements.text_kv_bytes_at_load_fp16/1024**2).toFixed(2)+' MiB'),
              analysis.requirements.attention_geometry&&h('p',{className:'infra-meta'},
                T('完整注意力层')+' '+analysis.requirements.attention_geometry.full_attention_layers+' · '+
                T('线性注意力层')+' '+analysis.requirements.attention_geometry.linear_attention_layers+' · '+
                T('完整注意力 KV（FP16/BF16，分片前）')+' '+analysis.requirements.attention_geometry.full_attention_kv_bytes_per_token_fp16+' B/token'),
              h('p',null,T('建议任务配额：')+(analysis.suggested_limits?analysis.suggested_limits.cpu_cores+' CPU · '+analysis.suggested_limits.memory_gib.toFixed(1)+T(' GiB内存 · ')+analysis.suggested_limits.disk_gib.toFixed(1)+T(' GiB磁盘 · ')+analysis.suggested_limits.duration_seconds+T('秒'):T('资源未知或不足；暂不生成建议'))),
              ...(analysis.health_findings??[]).map((f,i)=>h('p',{key:i,className:'infra-meta'},f.scope+'：'+f.reason)),
              ...analysis.engines.map(e=>h('p',{key:e.id},e.label+' · '+e.reason)),h('p',{className:'infra-meta'},analysis.limitations.join('；'))),
            btn(T('制定资源审批方案'),()=>setPlanning(true),busy||!analysis?.recommendation_ready||!server.executor_available||server.policy.mode!=='review',true)),
          reviewPlan&&h('section',{className:'infra-card'},h('h3',null,T('申请任务配额')),h('div',{className:'infra-form-grid'},...Object.entries({cpu_cores:T('CPU核心'),memory_gib:T('内存 GiB'),disk_gib:T('工作区磁盘 GiB'),duration_seconds:T('授权时限 秒')}).map(([k,label])=>input(label,limits[k],v=>setLimits(s=>({...s,[k]:Number(v)})),{type:'number',min:1}))),
            input(T('固定容器 CPU 编号（可留空）'),cpuText,setCpuText,{maxLength:1536,placeholder:'0-1,32-33','aria-invalid':!!cpuSelection.error}),
            cpuSelection.available?h('p',{className:'infra-meta'},T('当前允许的 CPU 编号')+' · '+cpuSelection.available.join(', ')):!cpuSelection.error&&h('p',{className:'infra-meta'},T('本次观测未提供可固定的 CPU 编号。')),
            cpuSelection.error&&h('p',{className:'infra-error',role:'alert'},cpuSelection.error),
            input(T('本次部署 PID 配额（可留空）'),pidText,setPidText,{inputMode:'numeric',placeholder:'512','aria-invalid':!!taskPid.error}),
            h('p',{className:'infra-meta'},T('已登记的节点 PID 上限')+' · '+savedPidCeiling+' · '+T('留空使用默认值 512。PID 配额计入容器内的进程和线程。')),
            taskPid.error&&h('p',{className:'infra-error',role:'alert'},taskPid.error),
            input(T('申请理由'),reason,setReason,{minLength:5,required:true}),
            h(Editor,{resourceReview:true,assets:reviewAssets,tasks:[],initial:{...reviewPlan,gpu_ids:analysis.suggested_gpu_ids.length?analysis.suggested_gpu_ids:server.policy.approvable_gpu_ids.slice(0,1),model_asset:model,serving:{...reviewPlan.serving,...analysis.suggested_serving,context_length:context},workload:{...reviewPlan.workload,concurrency:[Math.min(concurrency,16)]},deadline_seconds:limits.duration_seconds},onSave:submitPlan,onCancel:()=>setPlanning(false),busy,saveBlocked:!!cpuSelection.error||!!taskPid.error})),
          h('section',{className:'infra-card'},h('h3',null,T('资源方案与审批')),data.proposals.length?data.proposals.map(p=>h('section',{key:p.id,className:'infra-card',...(p===selectedProposal?{tabIndex:-1,ref:focusRef,'aria-label':T(p.plan.kind==='capacity_calibration'?'当前校准申请':'当前部署试跑申请')+' '+p.id}:{})},h('strong',null,planTitle(p.plan)),h('p',null,proposalReason(p)),h('p',null,p.server_id+' · GPU '+p.plan.gpu_ids.join(',')+' · '+({pending:T('待审阅'),approved:T('已一次性批准'),denied:T('已拒绝'),activated:T('已生成任务')}[p.status]??p.status)),h('p',{className:'infra-meta'},T('摘要 ')+p.digest+T(' · 审阅有效至 ')+new Date(p.review_expires_at*1000).toLocaleString()),
            (p.plan.kind==='capacity_calibration'||p.plan.kind==='deploy_verify'&&p.recommendation_evidence)&&h('div',null,
              h('p',null,T('模型资产')+' '+p.plan.model_asset+' · '+T('镜像资产')+' '+p.plan.image_asset,
                p.plan.serving?.context_length&&' · '+p.plan.serving.context_length+' tokens'),
              Number.isFinite(p.plan.serving?.mem_fraction_static)&&['sglang','vllm'].includes(p.assets?.image?.engine)&&
                h('p',null,T(p.assets.image.engine==='vllm'?'设备总显存使用比例':'静态显存比例')+' '+p.plan.serving.mem_fraction_static),
              p.recommendation_evidence?.calibration&&h('p',null,T('校准作业')+' · ',h('code',null,p.recommendation_evidence.calibration.job_id)),
              proposalScope(p.plan,p.limits,true,p.recommendation_evidence)),
            !replayScopeMatches(p)&&h('p',{role:'alert'},T('采集器复测来源或配额不符，请重新比较。')),
            pipelineMemoryDetails(p.plan,p.assets?.parallel_layout,p.pipeline_memory),
            mlaPcpBudgetDetails(p.plan,p.mla_pcp_capacity,p.mla_pcp_placement,frozenMlaPcpMatches(p)),
            p.limits?.cpu_ids&&h('p',null,T('固定容器 CPU 编号')+' · '+p.limits.cpu_ids.join(', ')),
            p.plan.kind!=='capacity_calibration'&&h('p',null,T('容器 PID 配额')+' · '+(p.limits?.pid_limit??T('512（默认）'))),
            p.plan.serving?.page_size===1&&h('p',null,T('SGLang KV 缓存页大小')+' · 1 token'),
            p.plan.serving?.prefill_token_budget&&h('p',null,T('vLLM 分块预填充每步 token 预算')+' · '+p.plan.serving.prefill_token_budget),
            h('details',null,h('summary',null,T('冻结方案、资产与配额')),h('pre',null,JSON.stringify({plan:p.plan,limits:p.limits,assets:p.assets,observation_id:p.observation_id,policy_revision:p.policy_revision},null,2))),
            ['pending','registering'].includes(p.status)&&h('div',{className:'infra-actions'},btn(T('批准此方案一次'),()=>act('decision',{proposal_id:p.id,expected_digest:p.digest,decision:'allowed-once'}),busy||Date.now()/1000>p.review_expires_at||
              !replayScopeMatches(p)||!frozenMlaPcpMatches(p)||p.pipeline_memory!=null&&!pipelineMemoryMatches(p.plan,p.assets?.parallel_layout,p.pipeline_memory),true),btn(T('拒绝'),()=>act('decision',{proposal_id:p.id,expected_digest:p.digest,decision:'rejected'}),busy)),
            p.status==='approved'&&btn(T('生成待启动任务'),()=>act('execute',{proposal_id:p.id,expected_digest:p.digest}),busy||!replayScopeMatches(p)||!frozenMlaPcpMatches(p),true),
            p.task_id&&btn(T('查看任务'),async()=>{const v=await rpc('open',{task_id:p.task_id});onTask(v.sessionId,true)},busy),p.grant_id&&btn(T('撤销执行授权'),()=>act('revoke',{grant_id:p.grant_id}),busy))):h('p',null,T('尚无资源审批方案。'))),
          h('details',{className:'infra-card'},h('summary',null,T('资源与权限审计')),...data.audit.map(a=>h('p',{key:a.seq},'#'+a.seq+' · '+a.created+' · '+a.kind+' · '+JSON.stringify(a.data)))))
      }
      function Body({ sessionId, compact=false }) {useLocale();
        const destination=useSyncExternalStore(subscribeNavigation,readNavigation,readNavigation)
        const newSessionError = useSyncExternalStore(subscribeCreation, readCreationError, readCreationError)
        const [catalog,setCatalog]=useState(null),[view,setView]=useState(null),[selected,setSelected]=useState(sessionId??(!compact?localStorage.getItem('pilot-infra-selected'):null)),[editing,setEditing]=useState(false),[page,setPage]=useState('tasks'),[busy,setBusy]=useState(false),[error,setError]=useState(''),[loadError,setLoadError]=useState(''),[raw,setRaw]=useState(null)
        const epoch=useRef(0),reading=useRef(0),navigation=useRef(0),opening=useRef(null),pendingSave=useRef(null)
        const [detailPending,setDetailPending]=useState(false)
        const [proposalId,setProposalId]=useState(null)
        useEffect(()=>()=>{navigation.current++},[page,selected])
        function finishRead(ticket){if(reading.current===ticket){reading.current=0;setDetailPending(false)}}
        function openProposal(receipt){setProposalId(receipt.id);setSelected(receipt.root_session);setPage('assets')}
        async function openTask(id){
          if(opening.current?.id===id&&opening.current.intent===navigation.current&&opening.current.ticket===epoch.current)return
          const intent=++navigation.current,ticket=++epoch.current
          const current=()=>intent===navigation.current&&ticket===epoch.current
          opening.current={id,intent,ticket}
          reading.current=ticket;setDetailPending(true);setError('')
          try{
            const {sessionId}=await rpc('open',{task_id:id})
            if(!current())return
            const origin=await rpc('view',{session_id:sessionId,verify_service:false})
            if(!current())return
            if(origin?.task?.id!==id||origin.task.state.session_id!==sessionId)throw new Error(T('返回的任务与当前选择不一致。'))
            setView(origin);setProposalId(null);setEditing(false);setSelected(sessionId);setPage('tasks')
          }catch(e){if(current())setError(e.message)}finally{if(opening.current?.ticket===ticket)opening.current=null;finishRead(ticket)}
        }
        const scroll=useRef(null)
        useEffect(()=>{scroll.current?.scrollTo({top:0})},[editing,selected,page])
        useEffect(()=>{if(!compact&&destination)setPage(destination.page)},[destination,compact])
        useEffect(()=>{if(compact)setSelected(sessionId??null)},[sessionId,compact])
        useEffect(()=>{if(!compact){if(selected)localStorage.setItem('pilot-infra-selected',selected);else localStorage.removeItem('pilot-infra-selected')}setRaw(null)},[selected,compact])
        async function reload(selection=selected,background=false) {
          if(background&&reading.current)return
          const ticket=++epoch.current
          reading.current=ticket
          if(!background&&(!view||view.task?.state?.session_id!==selection))setDetailPending(true)
          try { const c=await rpc('catalog',{verify_service:false}); if(ticket!==epoch.current)return; setCatalog(c);setLoadError('')
            const id=selection??(!compact?(c.tasks??[]).find(v=>v.task.state.session_id)?.task.state.session_id:null)
            if(id){const v=await rpc('view',{session_id:id,verify_service:false});if(ticket!==epoch.current)return;setView(v.task?v:null);if(!v.task&&!compact&&page==='tasks'){const next=(c.tasks??[]).find(row=>row.task.state.session_id);if(next&&next.task.state.session_id!==id)setSelected(next.task.state.session_id)}else if(id!==selection)setSelected(id)}
            else setView(null)
          } catch(e){if(ticket===epoch.current)setLoadError(e.message)}
          finally{finishRead(ticket)}
        }
        useEffect(()=>{
          if(!selected||view?.task?.state?.session_id!==selected){setView(null);reload()}
          return()=>{epoch.current++}
        },[selected])
        useEffect(()=>{
          if(page!=='tasks')return
          const timer=setInterval(()=>reload(selected,true),5000)
          return()=>clearInterval(timer)
        },[selected,page])
        useEffect(()=>{if(catalog&&!catalog.assets.ready)setEditing(false)},[catalog?.assets.ready])
        async function run(method,args={}) {
          setBusy(true);setError('')
          try { const result=await rpc(method,{...args,session_id:selected})
            if(method==='report'){const blob=new Blob([JSON.stringify(result,null,2)],{type:'application/json'}),url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download='pilot-infra-'+view.task.id+'.json';a.click();URL.revokeObjectURL(url)}
            else if(method==='evidence-download'){const bytes=Uint8Array.from(atob(result.data),c=>c.charCodeAt(0)),url=URL.createObjectURL(new Blob([bytes],{type:'application/gzip'})),a=document.createElement('a');a.href=url;a.download=result.name;a.click();URL.revokeObjectURL(url)}
            else if(result.sessionId)setSelected(String(result.sessionId))
            await reload()
            return result
          } catch(e){setError(e.message)} finally{setBusy(false)}
        }
        async function save(plan) {
          setBusy(true);setError('')
          try {
            const creating=editing==='new', scope=creating?{}:{session_id:selected,expected_revision:view.task.revision}
            const key=JSON.stringify([editing,scope,plan])
            if(pendingSave.current?.key!==key)pendingSave.current={key,id:crypto.randomUUID()}
            const saved=await rpc(creating?'create':'revise',{...scope,request_id:pendingSave.current.id,plan})
            const selection=creating?saved.sessionId:selected
            if(!selection||!saved.task?.id||saved.task.state?.session_id!==selection||(!creating&&saved.task.id!==view.task.id))
              throw new Error(T('返回的任务与当前选择不一致。'))
            epoch.current++;finishRead(reading.current)
            setView(saved);setSelected(selection);setEditing(false);setLoadError('')
            setCatalog(c=>c&&({...c,tasks:[saved,...(c.tasks??[]).filter(row=>row.task.id!==saved.task.id)]}))
            pendingSave.current=null
          } catch(e){setError(e.message)} finally{setBusy(false)}
        }
        async function evidence(path){setBusy(true);try{setRaw(await rpc('evidence',{session_id:selected,path}));setError('')}catch(e){setError(e.message)}finally{setBusy(false)}}
        return h('div',{className:'infra-pane'}, !compact&&h('header',null,h('div',null,h('h1',null,T('任务与验收')),h('p',null,T('审阅方案、控制执行、核对独立验收。需求与诊断在任务对话中进行。'))),
          h('nav',{'aria-label':T('推理工作台')},...[['tasks','任务'],['assets','服务器与权限'],['models','模型与镜像'],['build','软件与算子'],['network','多节点链路']]
            .map(([id,label])=>btn(T(label),()=>{setPage(id);setProposalId(null)},busy,false,{key:id,'aria-pressed':page===id})),btn(T('对话描述需求'),createFreshSession,busy,true),
            catalog?.assets.ready&&btn(T('手动填写方案'),()=>{setEditing('new');setPage('tasks')},busy))),
          h('div',{className:'infra-scroll',ref:scroll},loadError&&h('p',{className:'infra-meta',role:'status'},T('任务刷新暂时中断：')+loadError),error&&h('p',{className:'infra-error',role:'alert'},domainDiagnostic(error)),
            newSessionError&&h('p',{className:'infra-error',role:'alert'},T('新会话创建失败：')+T(newSessionError)),
            !compact&&page==='tasks'&&h('p',{className:'infra-meta'},T('对话负责理解需求与诊断；这里负责审阅和执行控制。保存方案后，须点击开始才会执行。')),
            page==='tasks'&&catalog&&!catalog.assets.ready&&h('section',{className:'infra-card'},h('h2',null,T('推理执行资源尚未登记')),h('p',null,T('请在资源与权限页面登记服务器并核验连接与执行资源。当前没有可启动的推理任务。'))),
            page==='build'?h(BuildWorkbench,{taskId:destination?.taskId}):page==='network'?h(NetworkWorkbench,{taskId:destination?.page==='network'?destination.taskId:null,openProposal,openTask,
              conversation:selected&&view?.task?.state.session_id===selected?{id:selected,title:planTitle(view.task.plan)}:null}):page==='models'?h(AssetWorkbench):page==='assets'?h(Resources,{sessionId:selected,proposalId,onInvalidSession:id=>setSelected(current=>current===id?null:current),onTask:(id,show)=>{setProposalId(null);setSelected(String(id));if(show)setPage('tasks')}}):!catalog?h('p',null,T('正在读取任务与资产…')):!catalog.assets.ready&&!catalog.tasks?.length&&!view?null:
            editing&&catalog.assets.ready&&(editing==='new'||view?.task)?h(Editor,{assets:catalog.assets,tasks:catalog.tasks,initial:editing==='new'?null:view.task.plan,onSave:save,onCancel:()=>{pendingSave.current=null;setEditing(false)},busy}):
            h('div',{className:compact?'':'infra-workspace'},!compact&&h('aside',null,h('h3',null,T('任务记录')),catalog.tasks.length?catalog.tasks.map(v=>btn(planTitle(v.task.plan)+' · '+statuses[v.task.state.status],()=>openTask(v.task.id),busy,false,{className:'infra-task-record','aria-pressed':v.task.state.session_id===selected})):h('p',null,T('还没有推理任务。'))),
              h('main',null,detailPending?h('p',{role:'status'},T('正在读取任务与资产…')):view?h(view.task.plan?.kind==='capacity_calibration'?CalibrationTask:Task,{view,sessionId:selected,busy,run,assets:catalog.assets,tasks:catalog.tasks,edit:()=>setEditing('edit'),evidence,openChat:()=>ctx.uiWorkspace.openSession(selected)}):h('section',{className:'infra-card'},h('h2',null,T('还没有任务方案')),h('p',null,T('先在对话中说明部署或修复目标；也可手动填写方案。查看服务器状态不需要创建任务。')),btn(T('在对话中描述需求'),createFreshSession,busy,true)))),
            raw&&h('section',{className:'infra-card'},h('div',{className:'infra-heading'},h('h3',null,raw.path),btn(T('下载完整原始文件'),()=>run('evidence-download',{path:raw.path}),busy),btn(T('关闭证据'),()=>setRaw(null))),h('p',{className:'infra-meta'},'SHA256 '+raw.sha256+' · '+raw.bytes+T(' 字节 · 页面展示末 ')+raw.display_limit_chars+T(' 字符，下载包含完整文件。')),h('pre',null,raw.text))))
      }
      ctx.effect(()=>{const style=document.createElement('style');style.textContent=`
        .infra-pane{height:100%;display:flex;flex-direction:column;font:14px/1.6 var(--dsw-font-family,'Segoe UI',sans-serif);color:var(--dsw-alias-label-primary,#222);background:var(--dsw-alias-bg-base,#fff)}
        .infra-pane *{box-sizing:border-box;min-width:0}.infra-pane header{padding:26px 30px 18px;border-bottom:1px solid var(--dsw-alias-border-l2,#ddd)}
        .infra-pane h1{font-size:26px;margin:4px 0}.infra-pane h2{font-size:20px;margin:0 0 12px}.infra-pane h3{font-size:15px;margin:0 0 10px}.infra-pane p{margin:7px 0}
        .infra-pane.infra-receipt{height:auto;margin:12px 0;padding:18px;border:1px solid var(--dsw-alias-border-l2,#ddd);border-radius:12px;display:block}
        .infra-pane button{font:inherit;padding:7px 13px;border-radius:8px;border:1px solid var(--dsw-alias-border-l2,#ddd);background:transparent;color:inherit;cursor:pointer}.infra-pane button:disabled{opacity:.45;cursor:wait}
        .infra-pane .infra-primary{background:#176b59;color:white;border-color:#176b59}.infra-pane nav,.infra-actions,.infra-heading{display:flex;gap:8px;flex-wrap:wrap;align-items:center}.infra-pane nav{margin-top:16px}.infra-heading{justify-content:space-between}
        .infra-journey{display:flex;gap:8px;list-style:none;padding:0;margin:16px 0;flex-wrap:wrap}.infra-journey li{padding:6px 10px;border-bottom:2px solid transparent;color:var(--dsw-alias-label-secondary,#777)}.infra-journey .infra-current{color:#176b59;border-color:#176b59}.infra-plan{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin:0}.infra-plan dt{font-size:12px;color:var(--dsw-alias-label-secondary,#777)}.infra-plan dd{margin:2px 0;overflow-wrap:anywhere}.infra-task-record[aria-pressed=true]{border-color:#176b59;background:#17865b10}.infra-eyebrow{font-size:11px;letter-spacing:2px;color:#176b59}.infra-scroll{padding:24px;overflow:auto;flex:1}.infra-workspace{display:grid;grid-template-columns:220px minmax(0,1fr);gap:24px}.infra-workspace aside{display:flex;flex-direction:column;gap:8px}.infra-workspace aside button{text-align:left}
        .infra-stack{display:flex;flex-direction:column;gap:14px}.infra-card{border:1px solid var(--dsw-alias-border-l2,#ddd);border-radius:12px;padding:20px}.infra-meta,.infra-pane header p{color:var(--dsw-alias-label-secondary,#777);font-size:12px}.infra-tag{color:#176b59}.infra-gates{display:flex;gap:8px;flex-wrap:wrap}.infra-gates span{padding:6px 10px;border-radius:6px}.infra-pass{color:#176b59;background:#17865b15}.infra-fail,.infra-error{color:#bc4545;background:#c43b3812;padding:10px;border-radius:8px}
        .infra-pane label{display:flex;flex-direction:column;gap:5px;margin:8px 0}.infra-pane input,.infra-pane select,.infra-pane textarea{font:inherit;color:inherit;background:transparent;border:1px solid var(--dsw-alias-border-l2,#ddd);border-radius:7px;padding:8px;width:100%}.infra-pane .infra-check{display:inline-flex;flex-direction:row;align-items:center;margin-right:14px}.infra-check input{width:auto}.infra-pane fieldset{border:1px solid var(--dsw-alias-border-l2,#ddd);border-radius:8px;margin:12px 0}.infra-form-grid{display:grid;grid-template-columns:1fr 1fr;gap:0 14px}.infra-pane details{margin:8px 0}.infra-pane summary{cursor:pointer}.infra-pane pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px;max-height:480px;overflow:auto}.infra-table{overflow:auto}.infra-pane table{width:100%;border-collapse:collapse}.infra-pane td,.infra-pane th{text-align:left;padding:8px;border-bottom:1px solid var(--dsw-alias-border-l2,#ddd);white-space:nowrap}.infra-evidence{display:flex;gap:8px;flex-wrap:wrap;margin:10px 0}.infra-pane button:focus-visible,.infra-pane input:focus-visible{outline:2px solid #176b59;outline-offset:2px}
        .infra-readiness{margin:6px 0 14px}.infra-readiness>div{display:grid;grid-template-columns:minmax(6em,26%) 1fr;gap:8px;padding:5px 0;border-bottom:1px solid var(--dsw-alias-border-l2,#ddd)}.infra-readiness dd{margin:0;overflow-wrap:anywhere}.infra-readiness code{display:block}.infra-preparation{margin:15px 0}.infra-table caption{text-align:left;font-weight:600}.infra-table th[scope=row]{white-space:normal;overflow-wrap:anywhere}
        .infra-advice{margin-top:16px;padding-top:12px;border-top:1px solid var(--dsw-alias-border-l2,#ddd);overflow-wrap:anywhere}.infra-advice h4,.infra-advice h5{font-size:1em;margin:4px 0}.infra-pane summary:focus-visible{outline:2px solid #176b59;outline-offset:2px}
        @media(max-width:800px){.infra-workspace{grid-template-columns:1fr}.infra-workspace aside{max-height:180px;overflow:auto;padding-right:4px}.infra-pane header{padding:18px}.infra-scroll{padding:14px}.infra-form-grid,.infra-plan{grid-template-columns:1fr}}
        @media(max-width:600px){.infra-pane:has(>header){display:block;overflow-y:auto}.infra-pane:has(>header)>.infra-scroll{overflow:visible}.infra-pane>header nav{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));margin-top:10px}.infra-pane>header nav button{white-space:normal;line-height:1.3}}`;document.head.append(style);return()=>style.remove()})
      ctx.effect(()=>ctx.slots.inject('main',()=>ctx.slots.register({name:'main',key:'pilot-infra-workbench'},()=>h(Body,{}))))
      ctx.effect(()=>ctx.slots.inject('sidebar.panellist',()=>ctx.slots.register({name:'sidebar.panellist',id:'pilot-infra-workbench',label:()=> T('推理任务'),order:-10},()=>h('span',null,'◎'))))
      ctx.effect(()=>ctx.slots.inject('main',()=>ctx.slots.register({name:'main',key:'pilot-workspaces'},()=>{useEffect(()=>ctx.layout.selectPanel(null),[]);return null})))
      ctx.effect(()=>ctx.slots.inject('main',()=>ctx.slots.register({name:'main',key:'pilot-history',children:{'pilot.history.page':{kind:'keyed',scope:'root'}}},History)))
      ctx.effect(()=>ctx.slots.inject('pilot.history.page',()=>ctx.slots.register({name:'pilot.history.page',key:'evaluations'},()=>h('div',{className:'infra-scroll',style:{height:'100%'}},h(Evaluations)))))
      ctx.effect(()=>ctx.slots.inject('main',()=>ctx.slots.register({name:'main',key:'pilot-evaluation-history'},PreviousHistoryEntry)))
      ctx.effect(()=>ctx.slots.inject('sidebar.panellist',()=>ctx.slots.register({name:'sidebar.panellist',id:'pilot-history',label:()=> T('历史记录'),order:-9},()=>h('span',null,'◷'))))
      ctx.effect(()=>ctx.sidebarRightTabs.register({id:ID,kind:'pilot-infra',priority:'extension',title:()=> T('当前任务'),guide:[{id:'infra',order:0,title:()=> T('当前任务'),description:()=> T('推理目标、候选、验收和证据')}]}))
      ctx.effect(()=>ctx.slots.inject('sidebar.right.pane.tab',()=>ctx.slots.register({name:'sidebar.right.pane.tab',key:ID,inject:sessionId=>({sessionId})},props=>h(Body,{...props,compact:true}))))
      ctx.effect(()=>ctx.slots.inject('sidebar.right.pane.tab.title',()=>ctx.slots.register({name:'sidebar.right.pane.tab.title',key:ID},()=>h('span',null,T('当前任务')))))
      ctx.effect(()=>ctx.slots.inject('conversation.chat.turnTail',()=>ctx.slots.register({name:'conversation.chat.turnTail',id:ID},ReceiptTail)))
    }
    return { inject, apply }
  },
})
