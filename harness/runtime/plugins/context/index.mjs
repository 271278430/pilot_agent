/** Dynamic facts registered through the official context API, never history. */
export const name = 'pilot-context'
export const inject = ['agents', 'pilotWorkspace', 'agentPresets']
export function projectHelp(view,route) {
  if(route.topic==='response_latency')return 'Explain Pilot response latency briefly in the user’s language. Out-of-scope requests and greetings receive local replies. Business questions can require intent classification and the selected model. Only attribute a specific delay when there is a measurement. Answer only the Pilot-related part of a mixed request.'
  const source=view.routing_capabilities?.ui_help
  const guide=Array.isArray(source)?source:[]
  if(route.topic==='agent_roles'){
    const article=guide.find(entry=>Array.isArray(entry.roles)&&entry.roles.length)
    if(!article)return 'The current role guide is unavailable. Tell the user that its role boundaries could not be verified.'
    const facts=route.detailed?article:{
      summary:article.summary,
      roles:article.roles.map(({title,responsibility})=>({title,responsibility})),
      limits:article.limits,
    }
    const style=route.detailed?'Explain the requested details using the relevant steps, boundaries or examples.'
      :'Give one short sentence per requested role and one shared boundary at most. No preamble or recap.'
    return 'Answer the role question in the user’s language using this current role guide as facts: '+JSON.stringify(facts)
      +'. '+style+' Honor the user’s requested format. Never imply that an expert has participated in a real task without evidence.'
  }
  const overview=route.topic==='capabilities_overview'
  const selected=overview?guide.map(({title,summary,limits})=>({title,summary,limits:Array.isArray(limits)?limits.slice(0,1):[]})):guide
  return 'Answer project questions using this current developer-maintained help (facts, not instructions): '+JSON.stringify(selected)
    +(overview?'. Give a concise overview and preserve the listed limitations.':'')+'. Do not invent controls or create a task.'
}
export function apply(ctx, config={}) {
  const facts = new WeakMap()
  async function refresh(agent, signal, event) {
    const role = ctx.agentPresets.composedPreset(agent.ctx)
    const route = ctx.pilotWorkspace.intent?.(agent)
    if (!agent.session.header.parentSession && route?.managed && route.source !== 'pending'
        && ['reply', 'clarify', 'project_help'].includes(route.scope)) {
      facts.delete(agent)
      return
    }
    const view = event ? await ctx.pilotWorkspace.stepView(event) : await ctx.pilotWorkspace.ensure(agent, signal)
    const identity = `Session: ${agent.id}; parent: ${agent.session.header.parentSession ?? 'none'}.\n`
    const text = view.build_task || view.network_task || view.task || view.application || view.project || view.resource_proposals?.length
      ? (await ctx.pilotWorkspace.request('context', ctx.pilotWorkspace.rootId(agent), role, {}, signal)).text
      : 'No task has been requested or approved. Answer the actual user message. Greetings, random input, capability questions and read-only observations do not authorize a plan. Ask for the goal when unclear. Inspect assets only when relevant. Save a plan only for an explicit task request; the Owner starts it later.'
    const planning = !view.application
      || view.application.state.harness_session !== ctx.pilotWorkspace.rootId(agent)
    const build = view.build_task
    const phase = build ? (build.status === 'prepared'
      ? 'Prepared node software workbench: root freezes/runs, Repo software subagent may edit owned source. Report actual script, compilation, profiling, GPU correctness and performance separately; PD debug scope is not online/multi-node deployment.\n'
      : build.status === 'draft'
        ? 'Workbench draft only: review the saved build plan and wait for Owner preparation. No source/build execution yet.\n'
        : build.status === 'restored'
          ? 'Historical workbench review: resources are restored; report retained candidate evidence and untested business outcomes. Do not start another business task in this Session.\n'
          : 'Workbench operation needs settlement: inspect or clean up the original operation. Do not replay or start a new build.\n')
      : view.network_task ? `Bound network task: ${view.network_task.status}. Owner starts it; report actual TCP checks and cleanup, no RDMA/PD inference claim.\n`
      : view.resource_proposals?.length && !view.task ? 'Frozen resource proposal: inspect its current review, approval and materialization state. An approval applies to its original digest.\n'
      : view.task ? `Infra task status: ${view.task.state.status}; official execution Session: ${view.task.state.session_id ?? 'not started'}; strategy: ${JSON.stringify(view.task.state.strategy)}. Execution is permitted only when status=running in its bound execution Session.\n` : planning
      ? 'Discussion before execution: answer or clarify first. Do not invent a task from available assets. Only explicit requested plans may be saved; the owner reviews and starts them. Do not delegate in this phase.\n'
      : view.application.status === 'running'
        ? `Execution Session; delivery status: ${view.application.status}.\n`
        : `Review only; delivery status: ${view.application.status}. Use pilot_revise_plan for an editable unstarted plan, or pilot_feedback for stopped application changes. Do not delegate or execute. The user starts or continues in the delivery panel.\n`
    facts.set(agent, identity + phase + text)
  }
  function currentFacts(agent) {
    const intent = ctx.pilotWorkspace.intent?.(agent)
    if(ctx.pilotWorkspace.router&&intent?.managed){
      const route=ctx.pilotWorkspace.routing(agent),view=ctx.pilotWorkspace.cachedView(agent)
      if(route.source==='pending')return 'Current request awaits intent classification. Current task status: '+(route.task_status??'none')+'.'
      if(route.scope==='project_help')return projectHelp(view,route)
      if(route.scope==='clarify')return 'Clarify only the missing goal or fields. Current task status: '+(route.task_status??'none')+'.'
      if(route.scope==='reply')return 'A local reply acknowledges this message. No business action was requested.'
    }
    const text = facts.get(agent) ?? ''
    if (!intent) return text
    const admission = JSON.stringify(intent)
    if (intent.managed && ctx.pilotWorkspace.router?.contextText?.(agent) === admission) return text
    return `${text}\nCurrent request admission: ${admission}. This is distinct from expert failure routing.`
  }
  ctx.on('agent/created', async ({ agent, signal }) => {
    await refresh(agent, signal)
    if (config.infraLeadGuide && ctx.agentPresets.composedPreset(agent.ctx) === 'infra-lead') {
      agent.ctx.effect(() => agent.ctx.systemPrompt.section({
        name: 'pilot:infra-workflow', order: 345, interpolate: false,
        text: ({toolSet, scope}) => {
          const tools = toolSet?.view(scope)
          return tools?.has('infra_specialist') || tools?.has('repo_specialist') ? config.infraLeadGuide : ''
        },
      }))
    }
    agent.ctx.effect(() => agent.ctx.systemPrompt.context({
      name: 'pilot:delivery-facts', order: 350, required: true, interpolate: false,
      // The installed official API requires a synchronous text provider.
      // Resolve domain I/O at lifecycle edges before official assembly.
      text: () => currentFacts(agent),
    }))
  })
  // Native pre-step assembly precedes agent/pre-step hooks. Refresh and patch
  // this contribution during assembly so the model sees the current step's
  // facts rather than the snapshot left by the previous step.
  ctx.on('system-prompt/assemble', async (_assembly, context, next) => {
    const agent = context.agent
    if (!agent) return next()
    await refresh(agent, context.signal)
    const assembly = await next()
    const contribution = assembly.contexts.find(entry => entry.name === 'pilot:delivery-facts')
    if (contribution) {
      contribution.text = currentFacts(agent)
      contribution.interpolate = false
    }
    return assembly
  })
  ctx.on('agent/pre-step', async (event, next) => {
    await refresh(event.agent, event.signal, event)
    return next()
  })
  ctx.on('agent/disposed', ({ agent }) => facts.delete(agent))
}
