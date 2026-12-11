import assert from 'node:assert/strict'
import test from 'node:test'
import vm from 'node:vm'
import {createHash} from 'node:crypto'
import {readFileSync,mkdtempSync,mkdirSync,writeFileSync,existsSync,rmSync} from 'node:fs'
import {resolve,join} from 'node:path'
import {tmpdir} from 'node:os'
import * as Budget from '../harness/plugin/budget.mjs'
import * as Rules from '../harness/plugin/intent.mjs'
import {apply as applyContext} from '../harness/runtime/plugins/context/index.mjs'
import {RuntimeDiagnostics} from '../harness/runtime/plugins/workspace/diagnostics.mjs'

const catalog=JSON.parse(readFileSync(new URL('../src/pilot_infra/intent_catalog.json',import.meta.url)))
const code=readFileSync(new URL('../harness/runtime/plugins/intent-router/index.mjs',import.meta.url),'utf8').replace(/^import .*$/gm,'').replaceAll('export ','')
const api=vm.runInNewContext(code+'\n({sourceInput,quickRoute,normalizeRoute,projection,boundaryNotice,fixedReply,IntentRouter,apply})',{
  Rules,createHash,readFileSync,resolve,AbortController,setTimeout,clearTimeout,Service:class{constructor(ctx){this.ctx=ctx}},isAgentLoopRequest:options=>options.native===true,
  createDeveloperMessage:message=>({...message,role:'developer'}),
})
const user=(text,id='u1')=>({id,source:{kind:'user'},content:[{type:'text',text}]})
const events=messages=>messages.map(data=>({type:'user/message',data}))
const input=text=>api.sourceInput({snapshotEvents:()=>events([user(text)])},undefined,catalog.version)
const decision=(intent,text,extra={})=>api.normalizeRoute({relevance:'related',intent,confidence:.99,reason:'fixture',evidence_quote:text,missing_fields:[],...extra},input(text),catalog)

test('explicit node inventory can run read-only without a classifier call',()=>{
  for (const text of ['只读盘点两台节点已有模型和镜像，不创建任务。','List local images on the registered nodes.',
    '只读盘点两台节点的 PD 部署条件。针对保存的 示例双机 PD 草稿，核对两台机器的模型和镜像。不要改权限、准备资产或启动服务。']) {
    const route=api.quickRoute(input(text),catalog.version)
    assert.equal(route.intent,'observe')
    assert.equal(api.projection(route,{}).can_plan,false)
    assert.equal(api.projection(route,{}).can_execute,false)
  }
  for (const text of ['只读查看节点镜像，然后启动服务','List local images and deploy the model',
    '只读查看节点镜像，查看保存的草稿，然后保存新方案'])
    assert.notEqual(api.quickRoute(input(text),catalog.version)?.topic,'node_asset_inventory')
  assert.equal(Rules.draftRequested('请查看保存的草稿，然后保存新方案'),true)
})

test('images participate in intent data but never create text authorization',()=>{
 const m={...user('只分析图片，不要修改'),content:[{type:'text',text:'只分析图片，不要修改'},{type:'image',attachment:{attachmentId:'fixture-image'}}]}
 const i=api.sourceInput({snapshotEvents:()=>events([m])},undefined,catalog.version)
 assert.equal(i.images.length,1)
 assert.equal(api.normalizeRoute({relevance:'related',intent:'execute',confidence:1,reason:'x',evidence_quote:'请部署Qwen',missing_fields:[]},i,catalog).intent,'clarify')
 const only={...m,content:m.content.slice(1)}
 const j=api.sourceInput({snapshotEvents:()=>events([only])},undefined,catalog.version)
 assert.equal(api.quickRoute(j,catalog.version).intent,'clarify');assert.equal(j.purpose,'');assert.notEqual(i.anchor,j.anchor)
})

test('deployment advice against registered assets admits only read tools',async()=>{
  for(const request of ['请根据已登记节点推荐推理部署方案，目标是吞吐。',
    'Recommend a serving deployment on the registered nodes for lower latency.']){
    const f=fixture(request)
    f.router.config.read_tools.push('pilot_infra_distributed_readiness')
    const route=await f.router.ensure(f.actor)
    assert.equal(route.topic,'deployment_advice')
    assert.equal(f.count(),0)
    assert.equal(await f.router.allowed(f.actor,'pilot_infra_distributed_readiness'),true)
    assert.equal(await f.router.allowed(f.actor,'pilot_infra_distributed_plan'),false)
    assert.equal(await f.router.allowed(f.actor,'pilot_infra_launch'),false)
  }
  for(const request of ['请根据现有节点推荐部署方案，然后启动容器','Suggest a serving deployment on existing machines and save a draft.',
    '请推荐这周看的电影','请看日志：```根据现有节点推荐部署方案```'])
    assert.notEqual(api.quickRoute(input(request),catalog.version)?.topic,'deployment_advice')
})

test('auxiliary image reservation uses native visual pricing when provided',()=>{
 const code=readFileSync(new URL('../harness/runtime/plugins/policy/index.mjs',import.meta.url),'utf8').replace(/^import .*$/gm,'').replaceAll('export ','')
 const price=vm.runInNewContext(code+'\nauxiliaryMessageTokens',{})
 const message={role:'user',content:[{type:'text',text:'goal'},{type:'image',attachment:{}}]}
 const ctx={llm:{imageRequestPricing:()=>({priceImages:()=>[{visualTokens:432,text:'image'}]})},tokenMeter:{estimateMessage:m=>m.content.reduce((n,b)=>n+(b.text?.length??99),0)}}
 assert.equal(price(ctx,message,{provider:'vision',model:'fixture'}),441)
 ctx.llm.imageRequestPricing=()=>undefined;assert.equal(price(ctx,message,{}),103)
})

test('relevance, action and authorization are separate decisions',()=>{
  const help=decision('project_help','Pilot有哪些角色')
  assert.equal(help.relevance,'related')
  assert.equal(api.projection(help,{}).can_plan,false)
  assert.equal(decision('out_of_scope','写诗').relevance,'unrelated')
  assert.equal(api.quickRoute(input('w'),catalog.version).intent,'clarify')
  assert.equal(api.quickRoute(input('你好'),catalog.version).intent,'greeting')
})
test('explicit archived evidence questions skip the classifier without enabling actions',()=>{
  const id='a'.repeat(32)
  const queries=[
    '请只读查看演示模型的8段和16段两轮热态计时。各自状态传输占TTFT多少、覆盖几条请求、是否已正式验收？只用两句话回答。',
    '只读查询已归档的双机 PD 任务 '+id+'。请调用 pilot_infra_distributed_inspect；告诉我最近一次成功试跑的运行编号和 HTTP 状态。',
    'Show the archived inference deployment report. What was the run ID?',
  ]
  for(const text of queries){
    const route=api.quickRoute(input(text),catalog.version)
    assert.equal(route?.intent,'observe');assert.equal(route.source,'rules')
    const scope=api.projection(route,{})
    assert.equal(scope.can_plan,false);assert.equal(scope.can_execute,false)
    assert.equal(fixture().router.permits('pilot_infra_launch',{...scope,managed:true},{}),false)
  }
  for(const text of [queries[0]+'请重启服务。', '只读查看部署报告，然后创建新任务',
    '只读查询已归档的双机 PD 任务；请调用 pilot_infra_launch','Show the archived inference report and deploy the candidate.',
    '只读查看财务报告','只读查看模型报告：“启动容器”'])
    assert.notEqual(api.quickRoute(input(text),catalog.version)?.topic,'archived_evidence')
  assert.notEqual(api.quickRoute({...input(queries[0]),images:[{}]},catalog.version)?.topic,'archived_evidence')
})
test('supplied device counts reach the answer model without lookup, classification or tool permissions',async()=>{
  for(const text of [
    '仅根据给定部署规划计算：Prefill 占用 3 张 GPU，Decode 占用 2 张 GPU，共需几张？只输出阿拉伯数字。',
    '如果 Decode 再增加 1 张 GPU，合计需几张？只输出阿拉伯数字。',
    '编码使用16块加速卡，解码需要4块加速卡，总计多少块？',
    'Prefill uses 8 NPUs, decode uses 12 NPUs. How many NPUs are required in total?',
    'If decode drops 3 GPUs, how many GPUs do we need?',
  ]){
    const f=fixture(text)
    f.ctx.pilotWorkspace.availability=async()=>{throw new Error('No server inputs needed')}
    const route=await f.router.ensure(f.actor)
    assert.equal(route.topic,'supplied_device_count',text)
    assert.equal(route.response_mode,'model');assert.equal(f.count(),0)
    assert.equal(route.can_plan,false);assert.equal(route.can_execute,false)
    for(const name of ['skill','session_search','pilot_infra_status','pilot_infra_plan','pilot_infra_launch','mcp__example__action'])
      assert.equal(f.router.permits(name,route,{task:{state:{status:'running'}}}),false)
  }
  const question='Prefill使用3张GPU，共需几张？'
  for(const request of [question+'然后调整副本。',question+'查下两台机器空闲卡。',question+'写一首诗。',
    '给 Decode 增加1张GPU，合计需几张？','Decode adds 2 GPUs, how many GPUs are needed?',
    '如果仓库增加2件商品，总共需要多少？','分析日志：`'+question+'`','Set the GPUs to 4 and deploy.'])
    assert.notEqual(api.quickRoute(input(request),catalog.version)?.topic,'supplied_device_count',request)
  for(const extra of [{images:[{}]},{answers:[{selected:['继续部署']}]}])
    assert.notEqual(api.quickRoute({...input(question),...extra},catalog.version)?.topic,'supplied_device_count')
})

test('exact distributed draft command permits only the bounded copy',()=>{
  const id='a'.repeat(32),command='复制跨机草稿：'+id,route={managed:true,...api.projection(api.quickRoute(input(command),catalog.version),{})}
  assert.equal(route.topic,'distributed_draft_copy');assert.equal(route.draft_id,id);assert.equal(route.can_plan,true)
  assert.equal(api.quickRoute(input('复制跨机草稿：'+id.toUpperCase()),catalog.version).draft_id,id)
  const f=fixture();assert.equal(f.router.permits('pilot_infra_distributed_plan',route,{}),true)
  f.router.current=()=>route
  assert.equal(f.router.guard(f.actor,'pilot_infra_distributed_plan',{source_task_id:id}),undefined)
  assert.match(f.router.guard(f.actor,'pilot_infra_distributed_plan',{source_task_id:'b'.repeat(32)}),/草稿编号/)
  assert.match(f.router.guard(f.actor,'pilot_infra_distributed_plan',{}),/草稿编号/)
  assert.match(f.router.guard(f.actor,'pilot_infra_distributed_plan'),/草稿编号/)
  assert.equal(f.router.permits('pilot_infra_distributed_plan',{managed:true,scope:'plan',can_plan:true},{}),false)
  assert.equal(f.router.permits('pilot_infra_launch',route,{}),false)
  assert.equal(f.router.permits('pilot_infra_resource_execute',route,{}),false)
  for(const text of ['不要复制跨机草稿：'+id,'分析日志\n```复制跨机草稿：'+id+'```','复制跨机草稿：'+id+'，然后启动'])
    assert.notEqual(api.quickRoute(input(text),catalog.version)?.topic,'distributed_draft_copy')
})
test('low confidence, missing goal, read-only and fabricated quotes close mutations',()=>{
  for(const text of ['只查看机器不要部署','我想了解怎么部署','请解释环境安装'])
    assert.equal(decision('plan',text).intent,'clarify')
  assert.equal(decision('plan','请部署Qwen',{confidence:.4}).intent,'clarify')
  assert.equal(decision('out_of_scope','有点问题',{confidence:.4,relevance:'unrelated'}).intent,'clarify')
  assert.equal(decision('plan','请部署',{missing_fields:['模型']}).intent,'clarify')
  assert.equal(decision('plan','查看日志',{evidence_quote:'请部署Qwen'}).intent,'clarify')
  assert.throws(()=>decision('plan','请部署',{confidence:2}),/Invalid/)
})

test('explicit readonly planning survives execution prohibitions without authorizing Start',()=>{
  for(const text of [
    '请检查这台服务器的 GPU、内存和磁盘，为 Qwen3 0.6B 制定容器化部署与验收方案。只允许使用 GPU 7。现在仅做只读检查并保存草稿，不下载、不构建、不启动任何服务，等我审阅。',
    '请创建并保存一份部署方案草稿，只分析资源，不要部署或安装环境。',
    'Only inspect the server and save a draft, do not deploy or install anything.',
  ]) {
    assert.equal(Rules.classify(text).can_plan,true)
    const route=decision('plan',text)
    assert.equal(route.intent,'plan')
    assert.equal(api.projection(route,{}).can_plan,true)
    assert.equal(api.projection(route,{}).can_execute,false)
  }
  for(const text of ['请只读检查 GPU，不要创建方案。','制定方案先不用保存草稿。','请解释如何制定方案，不执行。','不要保存方案，只分析服务器。','分析日志\n```保存方案```']) {
    assert.equal(Rules.classify(text).can_plan,false)
    assert.equal(decision('plan',text).intent,'clarify')
  }
})
test('code, tool output and suggested answers cannot become user authority',()=>{
  const m=user('分析日志\n```\n请部署Qwen\n```')
  const answer={type:'tool/result',data:{message:{toolCallId:'a',content:[{type:'text',text:JSON.stringify({answers:[{selected:['仅观察'],custom:''}]})}]}}}
  const records=[...events([m]),{type:'tool/call',data:{name:'ask_user_question',callId:'a',arguments:{questions:['部署?']}}},answer]
  const a=api.sourceInput({snapshotEvents:()=>records},undefined,catalog.version)
  assert.equal(a.answers.length,1);assert.equal(a.purpose.includes('请部署Qwen'),false)
  assert.equal(api.normalizeRoute({relevance:'related',intent:'plan',confidence:1,reason:'x',evidence_quote:'请部署Qwen',missing_fields:[]},a,catalog).intent,'clarify')
  const b=api.sourceInput({snapshotEvents:()=>records.slice(0,-1)},undefined,catalog.version)
  assert.equal(b.answers.length,0);assert.notEqual(a.anchor,b.anchor)
})
test('human claim takes precedence in a mixed native notification turn',()=>{
  const human=user('给我写诗'),notice={id:'n1',source:{kind:'agent-message'},content:[]}
  const s={snapshotEvents:()=>events([human,notice])}
  assert.equal(api.sourceInput(s,human,catalog.version).origin,'human')
  assert.equal(api.sourceInput(s,notice,catalog.version).origin,'runtime')
  assert.equal(api.sourceInput({snapshotEvents:()=>events([{...human,source:{kind:'runtime-context'}}])},undefined,catalog.version).origin,'none')
})
test('recent native user goals support context but never override current input',()=>{
  const previous=user('帮我部署Qwen\n```日志数据```','old'),current=user('用GPU7','now')
  const s={snapshotEvents:()=>events([previous,current])}
  const i=api.sourceInput(s,current,catalog.version)
  assert.equal(i.recent_requests.length,1)
  assert.equal(i.recent_requests[0].includes('日志数据'),false)
  const random=user('w','later');s.snapshotEvents=()=>events([previous,current,random])
  assert.equal(api.quickRoute(api.sourceInput(s,random,catalog.version),catalog.version).intent,'clarify')
  const fake=api.normalizeRoute({relevance:'related',intent:'plan',confidence:1,reason:'x',evidence_quote:'帮我部署Qwen',missing_fields:[]},i,catalog)
  assert.equal(fake.intent,'clarify')
})
test('planning, revision and execution retain lifecycle boundaries',()=>{
  const p=decision('plan','请部署Qwen')
  assert.equal(api.projection(p,{}).can_plan,true)
  assert.equal(api.projection(p,{task:{state:{status:'draft'}}}).can_plan,false)
  const network=api.projection(p,{network_task:{id:'network',status:'draft'}})
  assert.equal(network.can_plan,false)
  assert.equal(network.task_status,'draft')
  const r=decision('revise','把上下文改成1024')
  assert.equal(api.projection(r,{task:{state:{status:'draft'}}}).can_revise,true)
  assert.equal(api.projection(r,{task:{state:{status:'running'}}}).can_revise,false)
  assert.equal(api.projection(decision('execute','继续修复'),{task:{state:{status:'paused'}}}).requires_owner_control,true)
})
function fixture(text='你能部署Qwen吗',intent='domain_question'){
  let calls=0,attributions=0
  const records=events([user(text)])
  const actor={id:'root',ctx:{role:'infra-lead'},session:{header:{},snapshotEvents:()=>records},model:{current:()=>({provider:'apps',model:'fixture',reasoningEffort:'low'})}}
  const view={}
  const workspace={rootId:()=>actor.id,latestInput:()=>undefined,attachRouter(){},cachedView:()=>view,availability:async()=>view,routingHints:async()=>({cpu_build_executors:0,ui_help:['实际入口']})}
  const ctx={agents:{get:()=>actor,withInitiator:async(agent,fn)=>{assert.equal(agent,actor);attributions++;return fn()}},agentPresets:{composedPreset:ctx=>ctx.role},pilotWorkspace:workspace,
    llm:{stream:async function*(options){calls++;assert.equal(options.purpose,'pilot-business-intent');assert.equal(options.sessionId,'root');await new Promise(resolve=>setTimeout(resolve,5));yield {type:'text-delta',text:JSON.stringify({relevance:'related',intent,confidence:1,reason:'fixture',evidence_quote:text,missing_fields:[]})}}}}
  const router=new api.IntentRouter(ctx,{catalog:resolve('src/pilot_infra/intent_catalog.json'),read_tools:['pilot_infra_status'],history_tools:['session_search']})
  return {router,ctx,actor,records,view,count:()=>calls,attributions:()=>attributions}
}

for(const intentFirst of [false,true]){
  test(`one live intent projection across permissions, tasks and session restore (intent first: ${intentFirst})`,async()=>{
    const {router,ctx}=fixture(),hooks=new Map(),views=new WeakMap(),intents=new WeakMap()
    const workspace=ctx.pilotWorkspace
    router.current=agent=>intents.get(agent)
    Object.assign(workspace,{router,rootId:agent=>agent.id,intent:agent=>router.current(agent),routing:agent=>router.current(agent),
      cachedView:agent=>views.get(agent),ensure:async agent=>views.get(agent),stepView:async event=>views.get(event.agent),
      request:async()=>({text:'Current task facts'})})
    ctx.on=(name,fn)=>hooks.set(name,fn)
    applyContext(ctx)
    const agent=()=>{
      const sections=new Map()
      return {id:'root',session:{header:{}},sections,ctx:{effect:fn=>fn(),systemPrompt:{context:section=>{
        sections.set(section.name,section)
        return ()=>sections.delete(section.name)
      }}}}
    }
    const activate=(actor,task,status)=>{
      views.set(actor,{task:{id:task,state:{status,session_id:task}}})
      intents.set(actor,{managed:true,source:'semantic',scope:'execute',task_status:status,can_execute:status==='running'})
    }
    const text=(actor,name)=>actor.sections.get(name).text()
    const facts='pilot:delivery-facts',intent='pilot:business-intent'
    const current=agent()
    activate(current,'original','running')
    let remove
    if(intentFirst)remove=router.registerContext(current)
    await hooks.get('agent/created')({agent:current})
    if(!intentFirst){
      assert.match(text(current,facts),/"can_execute":true/)
      remove=router.registerContext(current)
    }
    assert.doesNotMatch(text(current,facts),/Current request admission/)
    assert.equal(JSON.parse(text(current,intent)).can_execute,true)
    activate(current,'replacement','paused')
    await hooks.get('agent/pre-step')({agent:current},async()=>{})
    assert.match(text(current,facts),/replacement/)
    assert.doesNotMatch(text(current,facts),/original|Current request admission/)
    assert.equal(JSON.parse(text(current,intent)).can_execute,false)
    const restored=agent()
    activate(restored,'restored','paused')
    await hooks.get('agent/created')({agent:restored})
    assert.match(text(restored,facts),/"can_execute":false/)
    router.registerContext(restored)
    remove()
    assert.match(text(current,facts),/"can_execute":false/)
    assert.match(text(current,facts),/replacement/)
    hooks.get('agent/disposed')({agent:current})
    assert.doesNotMatch(text(restored,facts),/Current request admission/)
    assert.match(text(restored,facts),/restored/)
    assert.equal(JSON.parse(text(restored,intent)).can_execute,false)
    workspace.intent=actor=>({...router.current(actor),anchor:'new-input'})
    assert.match(text(restored,facts),/"anchor":"new-input"/)
    workspace.intent=actor=>router.current(actor)
    intents.set(restored,{managed:false})
    assert.equal(text(restored,intent),'')
    assert.match(text(restored,facts),/"managed":false/)
    workspace.router=undefined
    activate(restored,'restored','paused')
    assert.match(text(restored,facts),/"can_execute":false/)
  })
}
test('one input shares one attributed auxiliary request across concurrent tools',async()=>{
  const f=fixture()
  const routes=await Promise.all(Array.from({length:15},()=>f.router.ensure(f.actor)))
  assert.equal(f.count(),1);assert.equal(f.attributions(),1)
  assert.ok(routes.every(r=>r.scope==='domain_question'))
  assert.equal(await f.router.allowed(f.actor,'pilot_infra_plan'),false)
  assert.equal(await f.router.allowed(f.actor,'pilot_infra_status'),true)
})
const assetTool='pilot_infra_asset_request_prepare'
const prepareArgs={asset_id:'demo-05-model',expected_revision:1,request_id:'demo-05-prepare',acquisition:'prefer_local'}
const approvalRequest=(args=prepareArgs)=>'为已登记的单机推理实验申请一次模型准备审批，请调用 '+assetTool+'，参数为 '+JSON.stringify(args)+'。由我在审批卡上确认。'

test('explicit asset approval goes directly to the single native approval tool with the user’s exact arguments',async()=>{
  const imageArgs={...prepareArgs,asset_id:'stage-two-image',acquisition:'local_only'}
  for(const [request,args] of [[approvalRequest(),prepareArgs],
    ['针对本次跨机部署任务申请镜像准备审批，请使用 '+assetTool+'，参数为 '+JSON.stringify(imageArgs),imageArgs],
    ['请调用 '+assetTool+'，参数为 '+JSON.stringify(prepareArgs),prepareArgs],[
    'Please call '+assetTool+' with arguments '+JSON.stringify({...prepareArgs,probe_model_asset_id:'fixture-model',probe_gpu_id:0})+'.',
    {...prepareArgs,probe_model_asset_id:'fixture-model',probe_gpu_id:0}]]){
    const f=fixture(request)
    const route=await f.router.ensure(f.actor)
    assert.equal(route.topic,'asset_prepare_approval')
    assert.equal(route.can_plan,true)
    assert.equal(f.count(),0)
    for(const name of [assetTool,'pilot_infra_launch','pilot_infra_resource_execute','pilot_infra_asset_propose','pilot_infra_plan','mcp__other','skill']){
      assert.equal(await f.router.allowed(f.actor,name),name===assetTool)
    }
    assert.equal(f.router.guard(f.actor,assetTool),undefined)
    assert.equal(f.router.guard(f.actor,assetTool,{...args}),undefined)
    for(const drift of [{asset_id:'other'},{expected_revision:2},{request_id:'different-id'},{acquisition:args.acquisition==='local_only'?'prefer_local':'local_only'},
      {probe_gpu_id:7},{probe_model_asset_id:'other-model'},{decision:'allowed-once'}]){
      assert.match(f.router.guard(f.actor,assetTool,{...args,...drift}),/本轮用户申请/)
    }
    assert.match(f.router.guard(f.actor,assetTool,{}),/本轮用户申请/)
    f.view.task={id:'active',state:{status:'running',execution_mode:'manual'}}
    assert.equal(await f.router.allowed(f.actor,assetTool),false)
  }
})

test('quoted instructions, extra clauses, attachments and ambiguous asset arguments cannot use the direct approval route',()=>{
  for(const text of ['示例：'+approvalRequest(),'不要'+approvalRequest(),'如何'+approvalRequest(),approvalRequest()+'吗？',
    '“'+approvalRequest()+'”','```\n'+approvalRequest()+'\n```',approvalRequest()+' 同时启动容器',
    approvalRequest().replace('"expected_revision":1','"expected_revision":1,"expected_revision":2'),
    approvalRequest({...prepareArgs,expected_revision:'1'}),approvalRequest({...prepareArgs,probe_gpu_id:-1}),
    approvalRequest({...prepareArgs,asset_id:'/outside'}),approvalRequest({...prepareArgs,request_id:'short'}),
    approvalRequest({...prepareArgs,acquisition:'download'}),approvalRequest({...prepareArgs,decision:'allowed-once'})]){
    assert.notEqual(api.quickRoute(input(text),catalog.version)?.topic,'asset_prepare_approval')
    assert.equal(decision('plan',text).intent,'clarify')
  }
  for(const extra of [{type:'image',attachment:{attachmentId:'x'}},{type:'document'},{type:'text',text:''}]){
    const message=user(approvalRequest())
    message.content.push(extra)
    const prepared=api.sourceInput({snapshotEvents:()=>events([message])},undefined,catalog.version)
    assert.notEqual(api.quickRoute(prepared,catalog.version)?.topic,'asset_prepare_approval')
    assert.equal(api.normalizeRoute({relevance:'related',intent:'execute',confidence:1,reason:'fixture',
      evidence_quote:assetTool,missing_fields:[]},prepared,catalog).intent,'clarify')
  }
})
test('reopening a timed-out asset approval ignores the former classification without replaying a tool',async()=>{
  const f=fixture(approvalRequest())
  const {message_id:id,origin,text,answers,images,previousReply,previousScope,recent_requests}=f.router.input(f.actor)
  const anchor=createHash('sha256').update(JSON.stringify({id,origin,text,answers,images,previousReply,previousScope,
    recent_requests,version:f.router.fingerprint})).digest('hex')
  f.records.push({type:'user/message',data:{source:{kind:'runtime-context',sections:[{name:'pilot:business-intent',text:JSON.stringify({
    version:catalog.version,anchor,message_id:id,origin,intent:'clarify',source:'semantic-failed',error_code:'INTENT_CLASSIFICATION_TIMEOUT'
  })}]}}})
  assert.equal((await f.router.ensure(f.actor)).topic,'asset_prepare_approval')
  assert.equal(f.count(),0)
})
test('restoration uses anchored native context; a new message is reclassified',async()=>{
  const f=fixture();const route=await f.router.ensure(f.actor)
  f.records.push({type:'user/message',data:{source:{kind:'runtime-context',sections:[{name:'pilot:business-intent',text:JSON.stringify(route)}]}}})
  f.router.decisions.clear();await f.router.ensure(f.actor);assert.equal(f.count(),1)
  f.records.push(...events([user('请部署Qwen','u2')]))
  await f.router.ensure(f.actor);assert.equal(f.count(),2)
})
test('invalid classification allows clarification but no domain mutation',async()=>{
  const f=fixture();f.ctx.llm.stream=async function*(){yield{type:'text-delta',text:'invalid'}}
  const route=await f.router.ensure(f.actor)
  assert.equal(route.source,'semantic-failed');assert.equal(route.scope,'clarify')
  assert.equal(await f.router.allowed(f.actor,'ask_user_question'),true)
  assert.equal(await f.router.allowed(f.actor,'pilot_infra_launch'),false)
})
test('a stalled classifier times out without permitting a mutation',async()=>{
 const f=fixture();let observed
 f.ctx.pilotWorkspace.diagnostics=new RuntimeDiagnostics()
 f.router.config.classification_timeout_ms=100
 f.ctx.llm.stream=async function*({signal}){observed=signal;await new Promise(()=>{})}
 const route=await f.router.ensure(f.actor)
 assert.equal(route.source,'semantic-failed');assert.equal(route.error_code,'INTENT_CLASSIFICATION_TIMEOUT')
 assert.equal(observed.aborted,true)
 assert.equal(f.ctx.pilotWorkspace.diagnostics.snapshot().stages.intent_classification.counts.timeout,1)
 assert.match(api.boundaryNotice(route),/意图识别暂时未完成/)
 assert.equal(await f.router.allowed(f.actor,'pilot_infra_launch'),false)
})
test('caller cancellation interrupts the classifier without producing a fallback reply',async()=>{
 const f=fixture(),controller=new AbortController()
 f.ctx.llm.stream=async function*(){await new Promise(()=>{})}
 const pending=f.router.ensure(f.actor,controller.signal)
 setTimeout(()=>controller.abort(new Error('cancelled by user')),10)
 await assert.rejects(pending,/cancelled by user/)
})
test('runtime continues existing execution but cannot materialize a new draft',async()=>{
  const f=fixture();f.records.splice(0,f.records.length,...events([{id:'n1',source:{kind:'user',rpcId:'infra-control-start'},content:[]}]))
  f.view.task={state:{status:'running'}}
  const route=await f.router.ensure(f.actor)
  assert.equal(route.origin,'runtime');assert.equal(f.count(),0)
  assert.equal(await f.router.allowed(f.actor,'pilot_infra_launch'),true)
  assert.equal(await f.router.allowed(f.actor,'pilot_infra_resource_execute'),false)
})
test('unrelated input cannot delegate; absent CPU executor cannot be substituted',async()=>{
  const f=fixture('写诗','out_of_scope')
  assert.equal(await f.router.allowed(f.actor,'infra_specialist'),false)
  assert.equal(await f.router.allowed(f.actor,'pilot_infra_status'),false)
  const p=fixture('请部署Qwen','plan')
  assert.equal(await p.router.allowed(p.actor,'pilot_infra_workbench_plan'),false)
  assert.equal(await p.router.allowed(p.actor,'pilot_infra_plan'),true)
})
test('only a committed local reply in its still-open step can change the model surface',()=>{
  const f=fixture(),hooks={}
  f.ctx.on=(name,listener)=>{hooks[name]=listener}
  api.apply(f.ctx,{catalog:resolve('src/pilot_infra/intent_catalog.json'),read_tools:[],history_tools:[]})
  const {session}=f.actor,position={turn:1,step:1},subject=user('scope fixture')
  const route={origin:'human',intent:'out_of_scope',message_id:subject.id}
  const context={source:{kind:'runtime-context',sections:[{name:'pilot:business-intent',text:JSON.stringify(route)}]}}
  const records=[{type:'turn/start',data:{turn:1}},{type:'step/start',data:position},
    {type:'user/message',data:subject,surfaceOp:'append'},{type:'user/message',data:context,surfaceOp:'append'},
    {type:'assistant/message',data:{...position,message:{content:[{type:'text',text:'scope reply'}]}},surfaceOp:'append'},
  ].map((event,seq)=>({...event,seq}))
  session.snapshotEvents=()=>records
  session.surface={nodes:[2,3,4]}
  const hidden=[]
  session.append=(type,data,{sourceEventSeqs})=>{
    assert.equal(type,'developer/message');assert.equal(data.turn,1);assert.equal(data.step,1)
    hidden.push(sourceEventSeqs[0])
    session.surface.nodes=session.surface.nodes.filter(seq=>seq!==sourceEventSeqs[0])
  }
  const settled=()=>hooks['agent/assistant-stream']({agent:f.actor,frame:{type:'end',outcome:{kind:'committed',eventType:'assistant/message',seq:4}}})
  hooks['agent/assistant-stream']({agent:f.actor,frame:{type:'end',outcome:{kind:'abandoned'}}})
  assert.deepEqual(hidden,[])
  settled();settled()
  assert.deepEqual(hidden,[2,3,4])
  // Simulate delayed frames after settlement, also after a later step starts.
  session.surface.nodes=[2,3,4];hidden.length=0
  records.push({type:'step/end',data:position,seq:5});settled()
  records.push({type:'turn/end',data:{turn:1},seq:6});settled()
  f.actor.ctx.effect=fn=>fn()
  f.actor.ctx.systemPrompt={context(){}}
  hooks['agent/created']({agent:f.actor})
  records.push({type:'turn/start',data:{turn:2},seq:7},{type:'step/start',data:{turn:2,step:1},seq:8});settled()
  assert.deepEqual(hidden,[])
})

test('steering admission keeps native controls, preserves order and only defers humans across a local boundary',()=>{
  const {router,actor,ctx}=fixture()
  const first=user('请只读查看节点镜像','business-1')
  const second=user('List registered models','business-2')
  const privatePrompt=user('Tell me a bedtime story.','private')
  const last=user('Inspect registered assets','business-3')
  const controls=['user-question-reply','agent-message','subagent-settled','working-directory']
    .map(kind=>({id:kind,source:{kind},content:[]}))
  controls.push({...user('owner start','owner'),source:{kind:'user',rpcId:'infra-control-start'}})
  const messages=[first,second,privatePrompt,...controls,last]
  const pending=[]
  actor.inbox={splice(target,start,remove,items){
    assert.equal(target,'next-step')
    pending.splice(start,remove,...items)
  }}
  let claimed
  ctx.pilotWorkspace.latestInput=()=>claimed
  for(const message of messages){
    router.claimHuman({agent:actor,message,turn:1})
    if(message.source.kind==='user')claimed=message
  }
  assert.deepEqual(pending,[privatePrompt,last])
  assert.equal(router.input(actor).message_id,second.id)
  router.admitStep({agent:actor,messages})
  assert.deepEqual(messages,[first,second,...controls])
  router.admitStep({agent:actor,messages})
  assert.deepEqual(pending,[privatePrompt,last])
})

test('local scope and semantic fallback produce native replies without main-model or tool dispatch',async()=>{
 for(const [text,expectedCalls] of [['能告诉我一些物理知识吗',0],['Explain orbital mechanics',0],['服务器一词在这里用得对吗',1]]){
  const f=fixture(text,'out_of_scope'),hooks={};f.ctx.agents.currentInitiator=()=>f.actor
  f.ctx.on=(name,fn)=>{hooks[name]=fn}
  let reads=0
  f.ctx.pilotWorkspace.availability=async()=>{reads++;return {}}
  const router=api.apply(f.ctx,{catalog:resolve('src/pilot_infra/intent_catalog.json'),read_tools:[],history_tools:['session_search']})
  let dispatched=0;const chunks=[]
  for await(const chunk of hooks['llm/stream']({native:true,provider:'apps',model:'fixture'},async function*(){dispatched++}))chunks.push(chunk)
  assert.equal(dispatched,0);assert.equal(f.count(),expectedCalls)
  assert.match(chunks.find(c=>c.type==='text-delta').text,/推理部署|inference deployment/)
  assert.equal(chunks.some(c=>c.type==='usage'),false)
  for(const tool of ['session_search','ask_user_question','mcp__server__read','pilot_infra_plan'])
   assert.equal(await router.allowed(f.actor,tool),false)
  if(!expectedCalls)assert.equal(reads,0)
 }
})
test('unclear input returns a business clarification and greetings cannot become general conversation',async()=>{
 for(const [text,pattern] of [['w',/你希望我帮你处理什么问题/],['你好',/我是 Pilot/]]){
  const f=fixture(text),hooks={};f.ctx.agents.currentInitiator=()=>f.actor;f.ctx.on=(name,fn)=>{hooks[name]=fn}
  const router=api.apply(f.ctx,{catalog:resolve('src/pilot_infra/intent_catalog.json'),read_tools:[],history_tools:[]})
  let dispatched=0;const chunks=[]
  for await(const chunk of hooks['llm/stream']({native:true,provider:'apps',model:'fixture'},async function*(){dispatched++}))chunks.push(chunk)
  assert.equal(dispatched,0);assert.equal(f.count(),0);assert.match(chunks.find(c=>c.type==='text-delta').text,pattern)
  assert.notEqual(router.current(f.actor).response_mode,'model')
 }
})
test('business questions, expert execution and auxiliary calls keep the native provider path',async()=>{
 for(const [native,expert,role] of [[true,false,'infra-lead'],[true,true,'infra-lead'],[false,false,'infra-lead'],[true,false,'supervisor']]){
  const f=fixture(),hooks={};f.actor.ctx.role=role;if(expert)f.actor.session.header.parentSession='parent'
  f.ctx.agents.currentInitiator=()=>f.actor;f.ctx.on=(name,fn)=>{hooks[name]=fn}
  api.apply(f.ctx,{catalog:resolve('src/pilot_infra/intent_catalog.json'),read_tools:[],history_tools:[]})
  let dispatched=0;const chunks=[]
  for await(const chunk of hooks['llm/stream']({native,provider:'apps',model:'fixture'},async function*(){dispatched++;yield{type:'text-delta',index:0,text:'正常业务响应'}}))chunks.push(chunk)
  assert.equal(dispatched,1);assert.equal(chunks[0].text,'正常业务响应')
 }
})
test('fixed replies honor cancellation and produce no output after an aborted input',async()=>{
 const controller=new AbortController();controller.abort(new Error('cancelled'))
 await assert.rejects(async()=>{for await(const _ of api.fixedReply('范围提示',controller.signal)){}},/cancelled/)
})
test('other application presets retain their existing context and tools',async()=>{
  const f=fixture();f.actor.ctx.role='supervisor'
  assert.equal(f.router.current(f.actor).managed,false)
  assert.equal(await f.router.allowed(f.actor,'pilot_plan'),true)
  assert.equal(f.count(),0)
})
test('classifier system instructions cannot evade shared budget admission',async t=>{
  const root=mkdtempSync(join(tmpdir(),'pilot-aux-budget-'))
  t.after(()=>rmSync(root,{recursive:true,force:true}))
  const actor={id:'root'},hooks={}
  const ctx={on:(name,fn)=>{hooks[name]=fn},effect:fn=>fn(),tools:{guard(){}},
    pilotWorkspace:{rootId:()=> 'root',cachedView:()=>({})},agents:{currentInitiator:()=>actor},
    tokenMeter:{estimateMessage:m=>m.content.reduce((n,b)=>n+b.text.length,0)}}
  const policy=readFileSync(new URL('../harness/runtime/plugins/policy/index.mjs',import.meta.url),'utf8').replace(/^import .*$/gm,'').replaceAll('export ','')
  vm.runInNewContext(policy+'\napply(ctx,config)',{ctx,config:{root,budget:{max_tokens:10,output_tokens:1,max_steps:20,max_cost:5,input_price:0,output_price:0}},
    Budget,Rules,Intent:Rules,resolve,mkdirSync,writeFileSync,existsSync,readFileSync,isAgentLoopRequest:()=>false,
    LlmError:class extends Error{constructor(message,code){super(message);this.code=code}}})
  let dispatched=false
  const stream=hooks['llm/stream']({purpose:'pilot-business-intent',system:'x'.repeat(20),messages:[{role:'user',content:[{type:'text',text:'x'}]}],maxTokens:1},async function*(){dispatched=true;yield {type:'usage',usage:{inputTokens:1,outputTokens:1}}})
  await assert.rejects(async()=>{for await(const _ of stream){}},error=>error.code==='PILOT_BUDGET_LIMIT')
  assert.equal(dispatched,false)
  const meter=JSON.parse(readFileSync(join(root,'runs/harness-policy/root/meter.json')))
  assert.equal(meter.calls,0)
})
