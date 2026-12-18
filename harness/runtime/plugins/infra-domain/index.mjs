/** Machine-domain RPC and Job settlement through official Session APIs. */
import { SessionId } from '@deepseek-ai/dsh-session'
export const name = 'pilot-infra-domain'
export const inject = ['connection', 'pilotWorkspace', 'pilotHostSettings', 'sessionController', 'workspaceRegistry', 'agents', 'subagents', 'agentPresets', 'permissionPresets', 'sandboxPolicy']
export function apply(ctx) {
  const distributedTask = task => ['distributed_pd','distributed_ray'].includes(task?.kind)
  const pending = new Map(), cleaning = new Set(), checking = new Map(), abort = new AbortController()
  ctx.effect(() => () => abort.abort())
  const bridge = (operation, id, args = {}, signal) => ctx.pilotWorkspace.request('infra-' + operation, id, 'owner', args, signal)
  function agentControls(task) {
    const state=task?.state
    return state?.status==='running' && (state.execution_mode??'agent')==='agent'
      && !state.owner_optimization_id && !state.authority_stop_reason && task.plan?.kind!=='capacity_calibration'
  }
  function unnotifiedJobs(view) {
    const notified=view.task.state.notified_jobs??[]
    return view.events.filter(event=>event.kind==='job_settled'&&!notified.includes(event.data.id))
  }
  async function resolveAgent(id) {
    const found = await ctx.sessionController.resolveAgent(SessionId(id))
    if ('error' in found) throw found.error
    return found.agent
  }
  async function idleTree(agent, signal) {
    if (agent.status !== 'idle') return false
    const children = await ctx.subagents.listChildren(agent.id, signal)
    return agent.status === 'idle' && children.every(child => { const live = ctx.agents.get(child.id); return !live || live.status === 'idle' })
  }
  async function requireIdleTree(agent, signal) {
    if (!await idleTree(agent, signal))
      throw new Error('Manual changes require an idle root and idle experts; pause and wait for settlement first')
  }
  async function canTestCurrentService(agent, signal) {
    return agent && !agent.session.header?.parentSession && ctx.agentPresets.composedPreset(agent.ctx) === 'infra-lead' && await idleTree(agent,signal)
      && ctx.permissionPresets.current(agent.session) === 'review' && ctx.sandboxPolicy.resolve({session:agent.session}).mode !== 'read-only'
  }
  async function open(taskId, signal) {
    const entry = await bridge('operation-session', '', {task_id:taskId, open_workspace:true}, signal)
    if (entry?.task_id !== taskId) throw new Error('Unknown Infra task')
    if (entry.session_id) {
      await resolveAgent(entry.session_id)
      return {sessionId:entry.session_id}
    }
    const workspace = await ctx.workspaceRegistry.create(entry.cwd, entry.title)
    const created = await ctx.sessionController.create({ workspaceId: workspace.id, agentPreset: 'infra-lead' })
    const id = String(created.sessionId)
    const view = await bridge('bind', id, {task_id:taskId}, signal)
    await ctx.sessionController.rename({sessionId:created.sessionId, title:entry.title})
    return {sessionId:id,view}
  }
  async function ownerView(id,view,signal) {
    const agent=ctx.agents.get(SessionId(id))
    if(agent){const routing=ctx.pilotWorkspace.routing?.(agent);if(routing)view.request_routing=routing}
    const state=view.task?.state
    const optimization=state?.phase==='optimization'||Boolean(state?.owner_optimization_id)
    const reviewedActions=['test-current-service','launch-reviewed-baseline']
    if (optimization||view.actions?.some(action=>reviewedActions.includes(action))) {
      const root=agent??(await ctx.sessionController.resolveAgent(SessionId(id))).agent
      const allowed=await canTestCurrentService(root,signal)
      if (optimization) view.owner_optimization_ready=Boolean(allowed)
      if (!allowed&&view.actions) view.actions=view.actions.filter(action=>!reviewedActions.includes(action))
    }
    if (view.task && agent && ctx.sandboxPolicy.resolve({session:agent.session}).mode === 'read-only') {
      view.actions = view.actions.filter(a => !['start','resume'].includes(a))
      view.session_permission = 'observe'
    }
    if (view.engine_source) view.engine_source.manual_mutation=Boolean(agent && agent.status==='idle' && ctx.sandboxPolicy.resolve({session:agent.session}).mode!=='read-only')
    return view
  }
  async function work(endpoint, payload, signal) {
    let { session_id: id = '', ...args } = payload
    if (endpoint==='workspace-catalog') return ctx.pilotWorkspace.workspaceCatalog()
    if (endpoint==='runtime-diagnostics') return ctx.pilotWorkspace.runtimeDiagnostics()
    if (endpoint==='workspace-create') return ctx.pilotWorkspace.createWorkspace(args)
    if (endpoint==='workspace-session') return ctx.pilotWorkspace.newWorkspaceSession(args)
    if(endpoint==='serving-candidates'||endpoint==='serving-target'){
      if(id)throw new Error('Use the global Owner service workbench')
      if(endpoint==='serving-target'){
        const [candidate,members]=await Promise.all([bridge('serving-scope','',{action:'view',input:{task_id:args.task_id}},signal),
          bridge('serving-scope','',{action:'view',input:{service_id:args.service_id}},signal)])
        if(candidate?.length!==1||candidate[0]?.task_id!==args.task_id||!candidate[0].session_id||distributedTask(candidate[0])||
          !Array.isArray(members)||!members.length||members.some(m=>!m?.task_id||!m.session_id&&!distributedTask(m)))
          throw new Error('Select the owning Pilot task Session')
        for(const session of new Set([...candidate,...members].map(t=>t.session_id).filter(Boolean)))
          if(!await canTestCurrentService(await resolveAgent(session),signal))throw new Error('Service changes require an idle reviewed Pilot root Session')
      }
      return bridge(endpoint,'',args,signal)
    }
    if (endpoint.startsWith('optimization-') || endpoint.startsWith('serving-')) {
      const serving=endpoint.startsWith('serving-'), action=endpoint.slice(endpoint.indexOf('-')+1)
      const comparison=serving&&['compare','compare-step','compare-get','compare-list'].includes(action)
      if(comparison&&id)throw new Error('Use the global Owner service workbench')
      const allowed=serving?['list','view','create','scale','release','rollback','retire','reconcile','generate','cancel']:['inspect','prepare','advance']
      if(!comparison&&!allowed.includes(action))throw new Error('Unsupported Infra operation')
      const read=['inspect','list','view','compare-get','compare-list'].includes(action)
      if(read&&!id)return bridge(endpoint,'',args,signal)
      if(serving&&read&&!args.task_id&&!args.service_id)return bridge(endpoint,id,args,signal)
      const scope=serving
        ? await bridge('serving-scope','',{action,input:args},signal)
        : [await bridge('operation-session','',{task_id:args.task_id},signal)]
      if(!Array.isArray(scope)||!scope.length||scope.some(row=>!row?.task_id||!row.session_id&&(!serving||!distributedTask(row))))
        throw new Error('Select the owning Pilot task Session')
      const sessions=new Set(scope.map(row=>row.session_id))
      if(id&&(!sessions.has(id)||sessions.size>1&&scope.some(distributedTask)))
        throw new Error('Select the owning Pilot task Session')
      if(!read&&action!=='cancel'){
        for(const session of sessions){
          if(session&&!await canTestCurrentService(await resolveAgent(session),signal))
            throw new Error('Service changes require an idle reviewed Pilot root Session')
        }
      }
      if(serving&&!read){
        const run=()=>bridge('serving-authorized',id,{action,input:args,allowed_tasks:scope.map(row=>row.task_id)},signal)
        return action==='reconcile'&&scope.some(row=>row.pd_standby||row.ray_standby)?ctx.pilotHostSettings.withResourceOperation(run):run()
      }
      return bridge(endpoint,id,args,signal)
    }
    if (endpoint==='asset-propose-registration'){
      if(typeof id!=='string'||!id||!await canTestCurrentService(await resolveAgent(id),signal))
        throw new Error('请从已启用审阅执行的原根会话提交登记草案。')
      return bridge(endpoint,id,args,signal)
    }
    if (endpoint.startsWith('asset-') || endpoint==='resource-executor') {
      const run=()=>bridge(endpoint,'',args,signal)
      return ['resource-executor','asset-executor-cleanup','asset-prepare'].includes(endpoint)?ctx.pilotHostSettings.withResourceOperation(run):run()
    }
    if (['workbench-save-profile','workbench-retire-profile'].includes(endpoint)) return bridge(endpoint,'',args,signal)
    if (endpoint==='distributed-start'||endpoint==='distributed-probe-site-lane'){
      return ctx.pilotHostSettings.withResourceOperation(async()=>{
        const task=await bridge('distributed-view','',{task_id:args.task_id},signal)
        if(task?.id!==args.task_id)throw new Error('返回的准备状态与当前方案不一致。请重新读取。')
        if(task.session_id){
          const agent=await resolveAgent(task.session_id)
          if(ctx.agentPresets.composedPreset(agent.ctx)!=='infra-lead'||agent.session.header?.parentSession)throw new Error('Pilot root Session required')
          await requireIdleTree(agent,signal)
          if(ctx.sandboxPolicy.resolve({session:agent.session}).mode==='read-only')throw new Error('此方案所属会话仅允许观察，请先切换到审阅执行')
        }
        return bridge(endpoint,'',args,signal)
      })
    }
    if(endpoint==='distributed-standby-target'){
      const [candidate,members]=await Promise.all([
        bridge('serving-scope','',{action:'view',input:{task_id:args.task_id}},signal),
        bridge('serving-scope','',{action:'view',input:{service_id:args.service_id}},signal)])
      if(candidate?.length!==1||!distributedTask(candidate[0])||candidate[0].task_id!==args.task_id||!members?.length)
        throw new Error('Select the owning Pilot task Session')
      const sessions=new Set([...candidate,...members].map(row=>row.session_id))
      if(id&&(sessions.size!==1||!sessions.has(id)))throw new Error('Select the owning Pilot task Session')
      for(const session of sessions){
        if(session&&!await canTestCurrentService(await resolveAgent(session),signal))
          throw new Error('Service changes require an idle reviewed Pilot root Session')
      }
      return bridge(endpoint,id,args,signal)
    }
    if (endpoint==='distributed-online-target'){
      const scope=await bridge('serving-scope','',{action:'view',input:{task_id:args.task_id}},signal)
      const task=scope?.[0]
      if(scope?.length!==1||!distributedTask(task)||task.task_id!==args.task_id||id&&id!==task.session_id)
        throw new Error('Select the owning Pilot task Session')
      if(task.session_id&&!await canTestCurrentService(await resolveAgent(task.session_id),signal))
        throw new Error('Service changes require an idle reviewed Pilot root Session')
      return bridge(endpoint,task.session_id||'',args,signal)
    }
    if (endpoint.startsWith('distributed-')) return bridge(endpoint,'',args,signal)
    if (endpoint.startsWith('network-')) {
      if(endpoint!=='network-run')return bridge(endpoint,'',args,signal)
      const task=await bridge('network-view','',{task_id:args.task_id},signal)
      if (task.session_id) {
        const agent=await resolveAgent(task.session_id)
        if (ctx.agentPresets.composedPreset(agent.ctx)!=='infra-lead') throw new Error('Pilot root Session required')
        if (ctx.sandboxPolicy.resolve({session:agent.session}).mode==='read-only') throw new Error('This network Session is observation-only; switch to reviewed execution first')
        await requireIdleTree(agent,signal)
      }
      const value=await ctx.pilotHostSettings.withResourceOperation(()=>bridge(endpoint,'',args,signal))
      if (task.session_id) {
        try {
          await ctx.sessionController.prompt({sessionId:SessionId(task.session_id),requestId:'network-owner-settled-'+task.id,mode:'queue',content:[{type:'text',text:'Owner executed the existing bounded network task '+task.id+'. Read network_status for actual results and restoration. A TCP test is not RDMA or PD validation. Preserve failure and unknown cleanup states; do not rerun the task or create another plan.'}]},signal)
        } catch(error) { return {...value,notification_error:String(error.message).slice(0,500)} }
      }
      return value
    }
    if (endpoint === 'launch-reviewed-baseline') {
      if (!id || typeof id!=='string' || typeof args.request_id!=='string' || !/^[a-zA-Z0-9_-]{8,100}$/.test(args.request_id)
          || !Number.isSafeInteger(args.expected_revision) || args.expected_revision<1 || Object.keys(args).length!==2)
        throw new Error('启动基线只接受当前会话、请求编号和任务版本。')
      return ctx.pilotHostSettings.withResourceOperation(async()=>{
        if (!await canTestCurrentService(await resolveAgent(id),signal))
          throw new Error('启动已审批基线需要空闲的根会话与专家，并启用审阅执行。')
        return bridge(endpoint,id,args,signal)
      })
    }
    if (endpoint === 'test-current-service') {
      if (typeof id !== 'string' || !id || typeof args.candidate_id !== 'string' || !args.candidate_id || typeof args.launch_job_id !== 'string' || !args.launch_job_id || Object.keys(args).length !== 2)
        throw new Error('验收请求仅接受当前会话、候选和启动作业。')
      if (!await canTestCurrentService(await resolveAgent(id), signal))
        throw new Error('验收当前服务需要空闲的主会话和专家，并启用审阅执行。')
      return bridge(endpoint,id,args,signal)
    }
    if (endpoint.startsWith('engine-') || ['candidate','launch','test','adapter_check'].includes(endpoint)) {
      if (endpoint === 'engine-native-decision') throw new Error('Native approval decisions cannot be submitted by a Web client')
      const agent=await resolveAgent(id)
      if (['engine-agent','engine-finish'].includes(endpoint)&&Object.hasOwn(args,'experiment_id')&&!await canTestCurrentService(agent,signal))
        throw new Error('Optimization changes require an idle reviewed Pilot root Session')
      const readonly=['engine-source-status','engine-source-read','engine-source-search'].includes(endpoint)
      if (!readonly && (ctx.sandboxPolicy.resolve({session:agent.session}).mode==='read-only' || agent.status!=='idle'))
        throw new Error('Manual engine operations require an idle root Session with reviewed execution permission')
      if (!readonly) await requireIdleTree(agent, signal)
      if (ctx.agentPresets.composedPreset(agent.ctx)!=='infra-lead') throw new Error('Pilot root Session required')
      const value=await bridge(endpoint,id,args,signal)
      if(endpoint==='engine-agent') {
        const experiment=args.experiment_id
        const text=experiment?`Owner handed back optimization experiment ${experiment}. Inspect that experiment and its Jobs, then continue from its frozen candidate, approvals and measurements.`:
          'Owner returned the current task from manual execution. Continue from the existing engine candidates, approvals and Job evidence. Do not replay unknown operations.'
        await ctx.sessionController.prompt({sessionId:SessionId(id),requestId:'infra-manual-agent-'+(experiment??crypto.randomUUID()),mode:'queue',content:[{type:'text',text}]},signal)
      }
      return value
    }
    if (endpoint.startsWith('resource-')) {
      if (endpoint === 'resource-native-decision') throw new Error('Native approval decisions cannot be submitted by a Web client')
      if (endpoint === 'resource-session-permission') {
        if (!id || !['observe', 'review'].includes(args.mode)) throw new Error('Select an Infra Session and a supported permission mode')
        const agent = await resolveAgent(id)
        if (ctx.agentPresets.composedPreset(agent.ctx) !== 'infra-lead' || agent.status !== 'idle') throw new Error('Change permissions only for an idle Pilot root Session')
        await requireIdleTree(agent, signal)
        ctx.permissionPresets.set(agent.session, args.mode)
        return { sessionId: id, mode: args.mode }
      }
      if (endpoint === 'resource-propose' && !id) {
        const workspace = await ctx.pilotWorkspace.newInbox(args.plan.title)
        const created = await ctx.sessionController.create({ workspaceId: workspace.id, agentPreset: 'infra-lead' })
        id = String(created.sessionId)
      }
      const value = await bridge(endpoint, id, args, signal)
      if (endpoint === 'resource-catalog' && id) {
        const found = await ctx.sessionController.resolveAgent(SessionId(id))
        if ('error' in found) {
          // An old browser selection may outlive a deleted Session. Only that
          // explicit failure can omit optional metadata from the Owner catalog.
          if (found.error.code !== 'session/not-found') throw found.error
          value.session_permission = null
          value.session_selection = { session_id: id, status: 'missing' }
        } else {
          value.session_permission = { session_id: id, mode: ctx.permissionPresets.current(found.agent.session) }
        }
      }
      if (endpoint === 'resource-execute') {
        await ctx.sessionController.rename({ sessionId: SessionId(value.sessionId), title: value.task.plan.title })
      }
      return value
    }
    if (endpoint.startsWith('workbench-')) {
      if (['workbench-agent','workbench-prepare','workbench-write','workbench-patch','workbench-freeze','workbench-run'].includes(endpoint)) {
        const catalog = await bridge('workbench-catalog', '', {}, signal)
        const task = catalog.tasks.find(t => t.id === args.task_id)
        if (task?.session_id) {
          const agent = await resolveAgent(task.session_id)
          if (ctx.agentPresets.composedPreset(agent.ctx) !== 'infra-lead') throw new Error('Pilot root Session required')
          if (ctx.sandboxPolicy.resolve({session:agent.session}).mode === 'read-only') throw new Error('This workbench Session is observation-only; switch to reviewed execution first')
          await requireIdleTree(agent, signal)
        }
        if(endpoint==='workbench-prepare'||endpoint==='workbench-run')
          return ctx.pilotHostSettings.withResourceOperation(()=>bridge(endpoint,'',args,signal))
        if (endpoint === 'workbench-agent') {
          if (!task?.session_id || task.status !== 'prepared' || task.active_operation) throw new Error('Prepare and settle the existing workbench before starting its agent')
          await ctx.sessionController.prompt({sessionId:SessionId(task.session_id),requestId:'workbench-owner-'+crypto.randomUUID(),mode:'queue',content:[{type:'text',text:'Owner started the existing prepared software task. Read workbench_status for task '+task.id+'. Use its frozen node, image, device scope and trusted checks to pursue the saved goal. Preserve the baseline and failures, use the software subagent only as admitted, freeze complete source before running, report separate numerical/performance/quality evidence and restore task-owned objects. Do not create another plan or replay unknown operations.'}]},signal)
          return {...task, sessionId:task.session_id}
        }
      }
      if (endpoint === 'workbench-create') {
        const task = await bridge(endpoint, '', args, signal)
        if (task.session_id) return {...task, sessionId:task.session_id}
        const workspace = await ctx.pilotWorkspace.newInbox(task.plan.title)
        const created = await ctx.sessionController.create({ workspaceId: workspace.id, agentPreset: 'infra-lead' })
        await bridge('workbench-bind', '', { task_id: task.id, session_id: String(created.sessionId) }, signal)
        return { ...task, sessionId: String(created.sessionId) }
      }
      return bridge(endpoint, '', args, signal)
    }
    if (endpoint === 'layout-decision-share' || endpoint === 'layout-decision-unshare' || (endpoint === 'layout-decision-get' && id)) {
      if (!id) throw new Error('Select a Pilot root Session')
      const agent = await resolveAgent(id)
      if (agent.session.header?.parentSession || ctx.agentPresets.composedPreset(agent.ctx) !== 'infra-lead') throw new Error('Pilot root Session required')
      return bridge(endpoint, id, args, signal)
    }
    if (['catalog', 'probe', 'guide', 'architecture', 'evaluation-catalog', 'compare-deployments',
      'layout-decision-save', 'layout-decision-list', 'layout-decision-get'].includes(endpoint)) return bridge(endpoint, '', args, signal)
    if (endpoint === 'new-session') {
      // A domain-bound Session can still be blank to the official chat UI.
      // A new Pilot request must never reuse that existing business identity.
      let workspace = args.workspace_id ? ctx.workspaceRegistry.get(args.workspace_id) : undefined
      if(args.workspace_id&&!workspace)throw new Error('所选工作区已不可用，请重新选择')
      if(!workspace&&id){const current=await resolveAgent(id),rootId=ctx.pilotWorkspace.rootId(current);workspace=ctx.workspaceRegistry.list().find(w=>w.sessionIds.includes(rootId))}
      workspace ??= ctx.workspaceRegistry.list()[0]
      if(!workspace)workspace=await ctx.workspaceRegistry.create(ctx.pilotWorkspace.inboxPath(),'Pilot 工作区')
      const created = await ctx.sessionController.create({ workspaceId: workspace.id, agentPreset: 'infra-lead' })
      return { sessionId: String(created.sessionId) }
    }
    if (endpoint === 'create') {
      const view = await bridge(endpoint, '', args, signal)
      const bound=await open(view.task.id, signal)
      const current=bound.view??await bridge('view',bound.sessionId,{verify_service:false},signal)
      if(current?.task?.id!==view.task.id||current.task.state?.session_id!==bound.sessionId)throw new Error('Task binding changed')
      return {...await ownerView(bound.sessionId,current,signal),sessionId:bound.sessionId,requires_start:current.task.state.status==='draft'}
    }
    if (endpoint === 'open') return { sessionId: (await open(args.task_id, signal)).sessionId }
    if (endpoint === 'view') {
      const agent = ctx.agents.get(SessionId(id))
      // Settling a native child can take longer than a read request. Keep the
      // tree check in the background; it still waits before marking idle.
      if (agent && agent.status === 'idle' && !pending.has(id)) check(agent, true).catch(error => {
        if (!abort.signal.aborted) ctx.logger.warn('Infra settlement check: ' + String(error.message).slice(0,200))
      })
      const view = await bridge(endpoint, id, args, signal)
      return ownerView(id,view,signal)
    }
    if (endpoint === 'revise') {
      const view = await bridge(endpoint, id, args, signal)
      await ctx.sessionController.rename({ sessionId: SessionId(id), title: view.task.plan.title })
      return ownerView(id,view,signal)
    }
    if (['budget', 'evidence', 'evidence-download', 'report'].includes(endpoint)) return bridge(endpoint, id, args, signal)
    if (['start', 'resume', 'pause', 'cancel', 'stop_service', 'recover'].includes(endpoint)) {
      if (['start', 'resume'].includes(endpoint)) {
        const agent = await resolveAgent(id)
        if (ctx.sandboxPolicy.resolve({ session: agent.session }).mode === 'read-only') throw new Error('This Session is observation-only; switch to reviewed execution before Start')
        const current = await bridge('view', id, {verify_service:false}, signal)
        if (!current.task) throw new Error('No reviewed Infra plan')
        await bridge('bind', id, { task_id: current.task.id }, signal)
      }
      const view = await bridge(endpoint, id, args, signal)
      if (view.task?.plan?.kind === 'capacity_calibration') return { ...view, sessionId: id }
      if (['start', 'resume'].includes(endpoint)&&agentControls(view.task)&&view.task.revision===args.expected_revision+1) {
        const current=await bridge('view',id,{verify_service:false},signal)
        if(!agentControls(current.task)||current.task.id!==view.task.id||current.task.revision!==view.task.revision)
          return {...current,sessionId:id}
        const workflow = view.task?.plan?.kind === 'deploy_verify' && !view.task.plan.engine_source_profile
          ? 'When current facts supply baseline_candidate, its model and image match the grant. Pass it unchanged to pilot_infra_candidate. For a saved candidate, inspect its last Job and evidence. Use pilot_infra_launch for an untried candidate, then pilot_infra_test for the running service when independent testing is due. Diagnose a failed Job from its evidence and reconcile an unknown result before retrying.'
          : 'Continue from the registered candidates and evidence for the current task kind.'
        await ctx.sessionController.prompt({ sessionId: SessionId(id), requestId: 'infra-control-' + args.request_id, mode: 'queue',
          content: [{ type: 'text', text: 'Owner started/resumed the reviewed machine InfraTask. Use the current task facts and strategy. Consult pilot_infra_status or pilot_infra_strategy for missing details. ' + workflow + ' Use only admitted GPUs and experts. Wait for the active Job to settle. Finish only after independent acceptance of the current service.' }] }, signal)
      } else if (['pause', 'cancel', 'recover'].includes(endpoint)) {
        const agent = ctx.agents.get(SessionId(id))
        if (agent) for (const child of await ctx.subagents.listChildren(agent.id, signal))
          ctx.subagents.interrupt(child.id, { kind: 'ancestor', agent })
        await ctx.sessionController.cancel({ sessionId: SessionId(id) })
      }
      return { ...view, sessionId: id }
    }
    throw new Error('Unsupported Infra operation')
  }
  ctx.effect(() => ctx.connection.rpc.handle('/pilot-infra-api', async (endpoint, payload, signal, peer) => {
    if (peer.principal.kind !== 'owner') return { ok: false, error: { code: 'pilot/forbidden', message: 'Owner required', details: {} } }
    const key = endpoint.startsWith('workspace-') ? 'workspace-'+payload?.request_id :
      endpoint==='serving-compare'||endpoint==='serving-compare-step' ? 'comparison-'+payload?.comparison_id :
      endpoint.startsWith('serving-') && payload?.service_id ? 'serving-'+payload.service_id :
      endpoint.startsWith('distributed-') && payload?.task_id ? 'distributed-'+payload.task_id : payload?.session_id ?? payload?.task_id ?? 'new-task'
    const mutation = !['optimization-inspect','distributed-view','distributed-online-target','distributed-standby-target','serving-list','serving-view','serving-compare-list','serving-compare-get','serving-candidates','serving-target','serving-generate','serving-cancel','workspace-catalog','runtime-diagnostics','catalog', 'view', 'evidence', 'evidence-download', 'report', 'probe', 'guide', 'architecture', 'evaluation-catalog', 'compare-deployments', 'layout-decision-list', 'layout-decision-get', 'resource-catalog', 'resource-review', 'resource-assess','asset-catalog','asset-match','asset-review-retirement','asset-refresh','network-catalog','network-view','distributed-catalog','distributed-readiness','distributed-preflight','distributed-inspect','distributed-probe','distributed-site-check','distributed-site-registration','distributed-workload-result','distributed-paired-settings'].includes(endpoint)
    const cleanup = endpoint==='distributed-stop'||endpoint==='distributed-recover'||endpoint==='serving-retire'
    let claimed = false
    try {
      if (mutation) {
        const active=pending.get(key)
        // Recovery fences the original run. It must reach the domain while a launch is waiting on a node.
        const mayInterrupt=cleanup&&active===(endpoint==='serving-retire'?'serving-reconcile':'distributed-start')
        if (cleaning.has(key)||(active&&!mayInterrupt)) throw new Error('A task operation is still being settled')
        if (cleanup) cleaning.add(key)
        else pending.set(key,endpoint)
        if (checking.has(key)) checking.set(key,false)
        claimed=true
      }
      return { ok: true, value: await work(endpoint, payload ?? {}, signal) }
    } catch (error) { return { ok: false, error: { code: 'pilot/rejected', message: String(error.message).slice(0,1500), details: {} } } }
    finally { if (claimed) (cleanup?cleaning:pending).delete(key) }
  }))
  const roots = new Map()
  ctx.on('agent/created', ({ agent }) => { if (!agent.session.header.parentSession) roots.set(agent.id, agent) })
  ctx.on('agent/disposed', ({ agent }) => roots.delete(agent.id))
  async function check(agent, idle = false) {
    if (ctx.agentPresets.composedPreset(agent.ctx) !== 'infra-lead') return
    const id=String(agent.id)
    if (checking.has(id)||pending.has(id)||cleaning.has(id)) return
    checking.set(id,true)
    const read=()=>bridge('view',id,{verify_service:false},abort.signal)
    try {
      let assets
      try { assets=await bridge('asset-monitor',id,{},abort.signal) }
      catch(error) { if(abort.signal.aborted)throw error }
      const view=await read()
      if(!checking.get(id)||!(view?.task===null||agentControls(view?.task)))return
      try {
        if (Array.isArray(assets)&&assets.length) {
          const operation=assets.at(-1)
          await ctx.sessionController.prompt({sessionId:agent.id,requestId:'infra-settled-asset-'+operation.id,mode:'queue',content:[{type:'text',text:'The approved node asset operation settled. Read pilot_infra_asset_status for operation '+operation.id+'. This is asset preparation, not model deployment or task completion. Do not replay an unknown operation or create a default task.'}]},abort.signal)
          await bridge('asset-notified',String(agent.id),{operation_id:operation.id},abort.signal)
        }
      } catch(error) { if(abort.signal.aborted)throw error }
      if (!checking.get(id)||!view.task) return
      if (unnotifiedJobs(view).length) {
        const current=await read()
        if(!checking.get(id)||!agentControls(current.task)||current.task.id!==view.task.id||current.task.revision!==view.task.revision)return
        const settled=unnotifiedJobs(current)
        if(!settled.length)return
        const event = settled[settled.length - 1]
        await ctx.sessionController.prompt({ sessionId: agent.id, requestId: 'infra-settled-' + event.data.id, mode: 'queue',
          content: [{ type: 'text', text: 'The bounded Infra Job settled. This is progress, not completion. Current domain facts contain its summary. Read only the needed registered evidence, then choose the next operation. Job reference: ' + JSON.stringify({event_id:event.seq,job_id:event.data.id,action:event.data.action,candidate_id:event.data.candidate_id,status:event.data.status,evidence:event.data.evidence}) }] }, abort.signal)
        await bridge('notified', String(agent.id), { job_ids: settled.map(e => e.data.id) }, abort.signal)
      } else if ((idle || agent.status === 'idle') && !view.task.state.active_job) {
        // A timer may have overlapped the idle edge. Settle the official tree
        // again so that an active child cannot be mistaken for abandonment.
        await ctx.pilotWorkspace.waitTree(agent, abort.signal)
        const current = await read()
        const state = current.task?.state
        if (!checking.get(id)||!agentControls(current.task)||current.task.id !== view.task.id||state.active_job||agent.status !== 'idle') return
        // A Job can finish while waitTree is waiting for the expert. Let the
        // next settlement pass notify the root before declaring it idle.
        if (unnotifiedJobs(current).length) return
        await bridge('idle', String(agent.id), {expected_revision: current.task.revision}, abort.signal)
      }
    } finally { checking.delete(id) }
  }
  ctx.on('agent/status', ({ agent, status }) => {
    if (status !== 'idle' || !roots.has(agent.id)) return
    // A local notice cannot settle a job. Running jobs and expired grants
    // still have their independent periodic reconciliation below.
    if (ctx.pilotWorkspace.router?.localBoundary?.(agent)) return
    ctx.pilotWorkspace.waitTree(agent, abort.signal).then(() => check(agent, true)).catch(() => {})
  })
  ctx.effect(() => {
    let sweeping = false, nextMaintenance = 0
    const maintaining = new Set()
    // Reconcile persisted grants even when their native Session is unloaded
    // or the accepted task has finished. The domain only stops owned services.
    const sweep = async () => {
      if (sweeping || abort.signal.aborted) return
      sweeping = true
      try {
        const include=Date.now()>=nextMaintenance
        if(include)nextMaintenance=Date.now()+15000
        const result=await bridge('authority-reconcile','',include?{include_services:true}:{},abort.signal)
        for(const id of result?.maintenance??[]){
          if(maintaining.has(id)||pending.has('serving-'+id))continue
          maintaining.add(id)
          work('serving-reconcile',{service_id:id},abort.signal).catch(error=>{
            if(!abort.signal.aborted&&error.message!=='Service changes require an idle reviewed Pilot root Session')
              ctx.logger.warn('Serving lifecycle: '+String(error.message).slice(0,200))
          }).finally(()=>maintaining.delete(id))
        }
      }
      catch (error) { if (!abort.signal.aborted) ctx.logger.warn('Resource lifecycle: ' + String(error.message).slice(0,200)) }
      finally { sweeping = false }
    }
    const timer = setInterval(() => { for (const agent of roots.values()) check(agent).catch(error => {
      if (!abort.signal.aborted) ctx.logger.warn('Infra settlement check: ' + String(error.message).slice(0,200))
    }); sweep() }, 5000)
    timer.unref()
    return () => clearInterval(timer)
  })
}
