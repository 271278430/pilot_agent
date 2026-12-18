import assert from 'node:assert/strict'
import {createHash,webcrypto} from 'node:crypto'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import vm from 'node:vm'
import * as Intent from '../harness/plugin/intent.mjs'
const english=JSON.parse(readFileSync(new URL('../harness/runtime/plugins/brand/en.json',import.meta.url),'utf8'))

function rpcFixture(handler, additions = {}) {
  let rpc
  const ctx = {
    effect: fn => fn(), on() {}, logger: { warn() {} },
    connection: { rpc: { handle: (_path, callback) => { rpc = callback } } },
    pilotWorkspace: { request: handler },
    ...additions,
  }
  const code = readFileSync(new URL('../harness/runtime/plugins/infra-domain/index.mjs', import.meta.url), 'utf8')
    .replace(/^import .*$/m, 'const SessionId = value => value').replaceAll('export ', '')
  vm.runInNewContext(code + '\napply(ctx)', { ctx, AbortController, setInterval: () => ({ unref() {} }), clearInterval() {} })
  return (endpoint, session = 'root', args = {}, kind = 'owner') => rpc(endpoint, { ...args, session_id: session }, undefined, { principal: { kind } })
}

test('opening a task resolves only its own workspace and root',async()=>{
  let bound=null,created=0,deleted=false
  const calls=[]
  const rpc=rpcFixture(async(op,id,role,args)=>{
    calls.push(op);assert.equal(role,'owner');assert.equal(args.task_id,'target')
    if(op==='infra-operation-session'){
      assert.equal(args.open_workspace,true)
      return {task_id:'target',session_id:bound,title:'Task title',cwd:'task-workspace'}
    }
    assert.equal(op,'infra-bind');bound=id
  },{workspaceRegistry:{create:async(cwd,title)=>{assert.equal(cwd,'task-workspace');assert.equal(title,'Task title');return {id:'w'}}},
    sessionController:{create:async()=>{created++;return {sessionId:'original'}},rename:async()=>{},
      resolveAgent:async id=>deleted?{error:new Error('missing native root')}:{agent:{id}}}})
  assert.equal((await rpc('open','',{task_id:'target'})).value.sessionId,'original')
  assert.equal((await rpc('open','',{task_id:'target'})).value.sessionId,'original')
  deleted=true
  assert.equal((await rpc('open','',{task_id:'target'})).ok,false)
  assert.equal(created,1)
  assert.deepEqual(calls,['infra-operation-session','infra-bind','infra-operation-session','infra-operation-session'])
})

test('creating and retrying a manual plan returns its bound Owner view',async()=>{
  let bound=null,roots=0,reads=0,mismatch=false
  const task={id:'draft',state:{status:'draft',session_id:null}}
  const view=()=>({task:{...task,state:{...task.state,session_id:mismatch?'wrong':bound}},actions:['start','edit']})
  const rpc=rpcFixture(async(op,id)=>{
    if(op==='infra-create')return {task,requires_start:true}
    if(op==='infra-operation-session')return {task_id:task.id,session_id:bound,cwd:'fixture-workspace',title:'Quality draft'}
    if(op==='infra-bind'){bound=id;return view()}
    if(op==='infra-view'){reads++;return view()}
  },{workspaceRegistry:{create:async()=>({id:'w'})},sessionController:{create:async()=>{roots++;return {sessionId:'original'}},
    rename:async()=>{},resolveAgent:async()=>({agent:{id:'original'}})},agents:{get:()=>({id:'original',session:{},status:'idle'})},
    sandboxPolicy:{resolve:()=>({mode:'read-only'})}})
  for(let i=0;i<2;i++){
    const result=await rpc('create','',{request_id:'same-plan',plan:{}})
    assert.equal(result.ok,true)
    assert.equal(result.value.task.state.session_id,result.value.sessionId)
    assert.equal(result.value.requires_start,true)
    assert.deepEqual([...result.value.actions],['edit'])
  }
  assert.equal(roots,1)
  assert.equal(reads,1)
  mismatch=true
  assert.equal((await rpc('create','',{request_id:'same-plan',plan:{}})).ok,false)
  assert.equal(roots,1)
})

test('current service checks admit only an idle reviewed Owner root and the exact launch',async()=>{
  const root={id:'root',ctx:{},status:'idle',session:{header:{}}},child={id:'child',status:'idle'}
  let permission='review',mode='workspace-write',preset='infra-lead',release,submissions=0,prompts=0,optimizationActions=0
  const args={candidate_id:'c1',launch_job_id:'a'.repeat(32)}
  const rpc=rpcFixture(async(op,id,role,payload)=>{
    if(op==='infra-asset-monitor')return []
    if(op==='infra-view')return {task:{state:{status:'paused',phase:'optimization'}},actions:['test-current-service']}
    if(['infra-engine-finish','infra-engine-agent'].includes(op)){optimizationActions++;return {}}
    assert.equal(op,'infra-test-current-service');assert.equal(id,'root');assert.equal(role,'owner')
    assert.deepEqual({...payload},args);submissions++
    await new Promise(done=>{release=done})
    return {job_id:'original-job'}
  },{
    sessionController:{resolveAgent:async()=>({agent:root}),prompt:async payload=>{
      prompts++;assert.match(payload.content[0].text,/Inspect that experiment/);assert.ok(payload.content[0].text.includes('b'.repeat(32)))
      assert.equal(payload.requestId,'infra-manual-agent-'+'b'.repeat(32))
    }},
    agents:{get:id=>id==='child'?child:root},subagents:{listChildren:async()=>[child]},
    agentPresets:{composedPreset:()=>preset},permissionPresets:{current:()=>permission},sandboxPolicy:{resolve:()=>({mode})},
  })
  const endpoint='test-current-service'
  assert.equal((await rpc(endpoint,'root',args,'agent')).ok,false)
  for(const invalid of [{candidate_id:'c1'},{...args,gpu_ids:[7]},{...args,launch_job_id:''}]){
    assert.equal((await rpc(endpoint,'root',invalid)).ok,false)
  }
  for(const [set,reset] of [
    [()=>{permission='observe'},()=>{permission='review'}],[()=>{mode='read-only'},()=>{mode='workspace-write'}],
    [()=>{preset='repo-expert'},()=>{preset='infra-lead'}],[()=>{root.session.header.parentSession='parent'},()=>{delete root.session.header.parentSession}],
    [()=>{root.status='running'},()=>{root.status='idle'}],[()=>{child.status='running'},()=>{child.status='idle'}],
  ]){
    set()
    assert.equal((await rpc(endpoint,'root',args)).ok,false)
    const view=(await rpc('view','root')).value
    assert.equal(view.actions.includes(endpoint),false);assert.equal(view.owner_optimization_ready,false)
    for(const change of ['engine-agent','engine-finish'])assert.equal((await rpc(change,'root',{experiment_id:'frozen'})).ok,false)
    reset()
  }
  assert.equal(submissions,0)
  assert.equal(optimizationActions,0)
  assert.equal((await rpc('view','root')).value.owner_optimization_ready,true)
  assert.equal((await rpc('engine-finish','root',{experiment_id:'frozen'})).ok,true)
  assert.equal(optimizationActions,1)
  assert.ok((await rpc('view','root')).value.actions.includes(endpoint))
  const pending=rpc(endpoint,'root',args)
  await new Promise(setImmediate)
  assert.equal((await rpc(endpoint,'root',args)).ok,false)
  release()
  assert.equal((await pending).value.job_id,'original-job')
  assert.equal(submissions,1);assert.equal(prompts,0)
  assert.equal((await rpc('engine-agent','root',{experiment_id:'b'.repeat(32)})).ok,true)
  assert.equal(prompts,1)
})

test('the original reviewed root launches a fixed baseline without prompting a model',async()=>{
  const root={id:'root',ctx:{},status:'idle',session:{header:{}}},child={id:'child',status:'idle'}
  let permission='review',mode='workspace-write',preset='infra-lead',launches=0
  const endpoint='launch-reviewed-baseline',args={request_id:'baseline-request',expected_revision:2}
  const rpc=rpcFixture(async(op,id,role,payload)=>{
    if(op==='infra-asset-monitor')return []
    if(op==='infra-view')return {task:{state:{status:'draft'}},actions:[endpoint]}
    assert.equal(op,'infra-'+endpoint);assert.equal(id,'root');assert.equal(role,'owner')
    assert.deepEqual({...payload},args);launches++;return {job_id:'original'}
  },{sessionController:{resolveAgent:async()=>({agent:root})},agents:{get:id=>id==='child'?child:root},
    pilotHostSettings:{withResourceOperation:run=>run()},
    subagents:{listChildren:async()=>[child]},agentPresets:{composedPreset:()=>preset},
    permissionPresets:{current:()=>permission},sandboxPolicy:{resolve:()=>({mode})}})
  for(const change of [{gpu_ids:[7]},{candidate_id:'c1'},{expected_revision:'2'},{request_id:'x'}])
    assert.equal((await rpc(endpoint,'root',{...args,...change})).ok,false)
  assert.equal((await rpc(endpoint,'root',args,'agent')).ok,false)
  for(const [set,reset] of [
    [()=>{permission='observe'},()=>{permission='review'}],[()=>{mode='read-only'},()=>{mode='workspace-write'}],
    [()=>{preset='repo-expert'},()=>{preset='infra-lead'}],[()=>{root.session.header.parentSession='other'},()=>{delete root.session.header.parentSession}],
    [()=>{root.status='running'},()=>{root.status='idle'}],[()=>{child.status='running'},()=>{child.status='idle'}],
  ]){
    set()
    assert.equal((await rpc(endpoint,'root',args)).ok,false)
    assert.equal((await rpc('view','root')).value.actions.includes(endpoint),false)
    reset()
  }
  assert.equal(launches,0)
  assert.equal((await rpc('view','root')).value.actions.includes(endpoint),true)
  assert.equal((await rpc(endpoint,'root',args)).value.job_id,'original')
  assert.equal(launches,1)
})

test('Owner registration drafts keep the original reviewed root and never perform registration',async()=>{
  const root={id:'root',ctx:{},status:'idle',session:{header:{}}},child={id:'child',status:'idle'}
  const endpoint='asset-propose-registration',input={kind:'asset',registration:{asset_id:'new'}}
  let permission='review',mode='workspace-write',preset='infra-lead',calls=0
  const rpc=rpcFixture(async(op,id,role,args)=>{
    assert.equal(op,'infra-'+endpoint);assert.equal(id,'root');assert.equal(role,'owner');assert.deepEqual({...args},input)
    calls++;return {status:'pending'}
  },{sessionController:{resolveAgent:async()=>({agent:root})},agents:{get:()=>child},subagents:{listChildren:async()=>[child]},
    agentPresets:{composedPreset:()=>preset},permissionPresets:{current:()=>permission},sandboxPolicy:{resolve:()=>({mode})}})
  assert.equal((await rpc(endpoint,'root',input,'agent')).ok,false)
  assert.equal((await rpc(endpoint,'',input)).ok,false)
  for(const [set,reset] of [
    [()=>{permission='observe'},()=>{permission='review'}],[()=>{mode='read-only'},()=>{mode='workspace-write'}],
    [()=>{preset='repo-expert'},()=>{preset='infra-lead'}],[()=>{root.session.header.parentSession='p'},()=>{delete root.session.header.parentSession}],
    [()=>{root.status='running'},()=>{root.status='idle'}],[()=>{child.status='running'},()=>{child.status='idle'}],
  ]){
    set();assert.equal((await rpc(endpoint,'root',input)).ok,false);reset()
  }
  assert.equal(calls,0);assert.equal((await rpc(endpoint,'root',input)).value.status,'pending');assert.equal(calls,1)
})

test('service and optimization controls enforce the actual task Sessions and preserve request concurrency',async()=>{
  const ids=['one','two'],tasks=['a'.repeat(32),'b'.repeat(32)]
  const agents=Object.fromEntries(ids.map(id=>[id,{id,ctx:{},status:'idle',session:{header:{}}}]))
  let observed=new Set(),release
  const calls=[]
  const rpc=rpcFixture(async(op,id,role,payload)=>{
    calls.push([op,id,payload])
    if(op==='infra-serving-scope')return ids.map((session_id,i)=>({task_id:tasks[i],session_id}))
    if(op==='infra-operation-session')return {task_id:tasks[0],session_id:ids[0]}
    if(op==='infra-serving-authorized'){
      assert.deepEqual(Array.from(payload.allowed_tasks),tasks)
      if(payload.action==='generate')await new Promise(done=>{release=done})
      return {action:payload.action}
    }
    assert.equal(op,'infra-optimization-prepare')
    return {task_id:tasks[0]}
  },{sessionController:{resolveAgent:async id=>({agent:agents[id]})},agents:{get:id=>agents[id]},
    subagents:{listChildren:async()=>[]},agentPresets:{composedPreset:()=>'infra-lead'},
    permissionPresets:{current:()=> 'review'},sandboxPolicy:{resolve:({session})=>({mode:observed.has(session)?'read-only':'workspace-write'})}})
  const target={service_id:'service',request_id:'original'}
  assert.equal((await rpc('serving-scope','one',{},'owner')).ok,false)
  assert.equal((await rpc('serving-authorized','one',{},'owner')).ok,false)
  assert.equal((await rpc('serving-generate','one',target,'agent')).ok,false)
  assert.equal((await rpc('optimization-prepare','two',{task_id:tasks[0]})).ok,false)
  observed.add(agents.two.session)
  assert.equal((await rpc('serving-release','one',target)).ok,false)
  assert.ok(!calls.some(c=>c[0]==='infra-serving-authorized'))
  observed.clear()
  assert.ok((await rpc('optimization-prepare','one',{task_id:tasks[0]})).ok)
  const running=rpc('serving-generate','one',target)
  await new Promise(setImmediate)
  observed.add(agents.two.session)
  assert.equal((await rpc('serving-cancel','one',target)).value.action,'cancel')
  release()
  assert.equal((await running).value.action,'generate')
})

for(const kind of ['distributed_pd','distributed_ray']) test(`global ${kind} management checks each root and preserves the private session boundary`,async()=>{
  const pd='1'.repeat(32),one='2'.repeat(32),two='3'.repeat(32)
  const roots=Object.fromEntries(['left','right'].map(id=>[id,{id,ctx:{},status:'idle',session:{header:{}}}]))
  let scope=[{kind,task_id:pd,session_id:null}],observe=false
  const commands=[],reads=[]
  const rpc=rpcFixture(async(op,id,role,payload)=>{
    if(op==='infra-distributed-online-target'){reads.push(id);return {task_id:payload.task_id}}
    if(op==='infra-serving-list'){assert.equal(id,'left');return {services:[]}}
    if(op==='infra-serving-scope')return scope
    assert.equal(op,'infra-serving-authorized')
    commands.push({id,tasks:Array.from(payload.allowed_tasks)});return {ok:true}
  },{sessionController:{resolveAgent:async id=>({agent:roots[id]})},agents:{get:id=>roots[id]},subagents:{listChildren:async()=>[]},
    agentPresets:{composedPreset:()=>'infra-lead'},permissionPresets:{current:()=>'review'},
    sandboxPolicy:{resolve:({session})=>({mode:observe&&session===roots.right.session?'read-only':'workspace-write'})}})
  const args={service_id:'site',task_id:pd}
  assert.equal((await rpc('distributed-online-target','right',{task_id:pd})).ok,false)
  assert.equal((await rpc('distributed-online-target','',{task_id:pd})).ok,true)
  assert.equal((await rpc('distributed-online-target','',{task_id:pd},'agent')).ok,false)
  assert.deepEqual(reads,[''])
  assert.deepEqual(Array.from((await rpc('serving-list','left')).value.services),[])
  assert.equal((await rpc('serving-create','',args)).ok,true)
  assert.equal((await rpc('serving-create','left',args)).ok,false)
  assert.deepEqual(commands,[{id:'',tasks:[pd]}])
  scope=[{task_id:one,session_id:'left'},{task_id:two,session_id:'right'},...scope]
  assert.equal((await rpc('serving-release','left',args)).ok,false)
  assert.equal((await rpc('serving-release','',args)).ok,true)
  observe=true;assert.equal((await rpc('serving-release','',args)).ok,false);observe=false
  assert.equal((await rpc('serving-release','',args,'agent')).ok,false)
  scope=[{kind,task_id:pd,session_id:'right'}];observe=true
  assert.equal((await rpc('distributed-online-target','',{task_id:pd})).ok,false);assert.deepEqual(reads,[''])
  observe=false;assert.equal((await rpc('distributed-online-target','',{task_id:pd})).ok,true);assert.deepEqual(reads,['','right'])
  scope=[{kind,task_id:pd,session_id:'left'},{task_id:one,session_id:'left'}]
  assert.equal((await rpc('serving-release','left',args)).ok,true)
  for(const invalid of [[],[{task_id:one,session_id:null}],[{kind,session_id:null}]]){
    scope=invalid;assert.equal((await rpc('serving-release','',args)).ok,false)
  }
  assert.deepEqual(commands.map(c=>c.tasks),[[pd],[one,two,pd],[pd,one]])
})

test('online comparison steps check both original sessions and global reads do not send inference',async()=>{
  const tasks=['1'.repeat(32),'2'.repeat(32)], inputs={comparison_id:'a'.repeat(32),step:0}
  const roots=['single','pd'].map(id=>({id,status:'idle',ctx:{},session:{header:{}}}))
  const delivered=[]
  let reviewed=true
  const rpc=rpcFixture(async(op,id,role,payload)=>{
    assert.equal(id,'')
    assert.equal(role,'owner')
    if(op==='infra-serving-scope')return tasks.map((task_id,i)=>({task_id,session_id:roots[i].id,kind:i?'distributed_pd':'deploy_verify'}))
    if(op==='infra-serving-authorized'){
      assert.equal(payload.action,'compare-step')
      assert.deepEqual(Array.from(payload.allowed_tasks),tasks)
      assert.equal(payload.input.comparison_id,inputs.comparison_id)
    }
    delivered.push(op)
    return {}
  },{sessionController:{resolveAgent:async id=>({agent:roots.find(r=>r.id===id)})},subagents:{listChildren:async()=>[]},
    agentPresets:{composedPreset:()=>'infra-lead'},permissionPresets:{current:s=>s===roots[1].session&&!reviewed?'observe':'review'},
    sandboxPolicy:{resolve:()=>({mode:'workspace-write'})}})
  assert.equal((await rpc('serving-compare-step','single',inputs)).ok,false)
  assert.equal((await rpc('serving-compare-step','',inputs,'agent')).ok,false)
  reviewed=false
  assert.equal((await rpc('serving-compare-step','',inputs)).ok,false)
  assert.equal((await rpc('serving-compare-get','single',{comparison_id:inputs.comparison_id})).ok,false)
  assert.equal((await rpc('serving-compare-list','',{})).ok,true)
  assert.equal((await rpc('serving-compare-get','',{comparison_id:inputs.comparison_id})).ok,true)
  reviewed=true
  assert.equal((await rpc('serving-compare-step','',inputs)).ok,true)
  assert.deepEqual(delivered,['infra-serving-compare-list','infra-serving-compare-get','infra-serving-authorized'])
})

test('only the global Owner can list ordinary PD rollout candidates and both native grants precede live verification',async()=>{
 const pd='a'.repeat(32),ordinary='b'.repeat(32),sessions=['pd-session','standard-session']
 const roots=Object.fromEntries(sessions.map(id=>[id,{id,ctx:{},status:'idle',session:{header:{}}}]))
 let blocked='';const remote=[]
 const rpc=rpcFixture(async(op,id,role,args)=>{
  assert.equal(id,'');assert.equal(role,'owner')
  if(op==='infra-serving-scope')return args.input.task_id?[{task_id:ordinary,session_id:sessions[1]}]:
    [{kind:'distributed_pd',task_id:pd,session_id:sessions[0]}]
  remote.push(op);return {}
 },{sessionController:{resolveAgent:async id=>({agent:roots[id]})},agents:{get:id=>roots[id]},subagents:{listChildren:async()=>[]},
   agentPresets:{composedPreset:()=>'infra-lead'},permissionPresets:{current:()=>'review'},
   sandboxPolicy:{resolve:({session})=>({mode:session===roots[blocked]?.session?'read-only':'workspace-write'})}})
 const group={service_id:'chat',expected_revision:2},target={...group,task_id:ordinary}
 for(const [endpoint,args] of [['serving-candidates',group],['serving-target',target]]){
  assert.equal((await rpc(endpoint,sessions[0],args)).ok,false);assert.equal((await rpc(endpoint,'',args,'agent')).ok,false)
 }
 assert.equal((await rpc('serving-candidates','',group)).ok,true)
 for(const session of sessions){blocked=session;assert.equal((await rpc('serving-target','',target)).ok,false)}
 blocked='';assert.equal((await rpc('serving-target','',target)).ok,true)
 assert.deepEqual(remote,['infra-serving-candidates','infra-serving-target'])
})

for(const backend of ['pd','ray'])test(backend+' standby requires both owning sessions and the Host start guard for cold reconcile',async()=>{
 const names=['task-owner','service-owner'],classes=new Map(),calls=[],guard=[]
 const agents=Object.fromEntries(names.map(id=>[id,{id,status:'idle',session:{header:{}}}]))
 const tid='a'.repeat(32),base='b'.repeat(32),group={service_id:'elastic',expected_revision:2,task_id:tid}
 let spareSession=names[0],hasCold=true,allowStart=false
 const rpc=rpcFixture(async(operation,id,role,args)=>{
  if(operation==='infra-serving-scope'){
   const row={kind:'distributed_'+backend,task_id:tid,session_id:spareSession,...(hasCold?{[backend+'_standby']:true}:{})}
   return args.input.task_id?[row]:[{kind:'distributed_pd',task_id:base,session_id:names[1]},...(args.action==='reconcile'?[row]:[])]
  }
  if(operation==='infra-serving-authorized'){
   assert.equal(args.action,'reconcile');assert.equal(role,'owner')
   assert.deepEqual(Array.from(args.allowed_tasks).sort(),[tid,base].sort())
   assert.equal(guard.at(-1)==='start',hasCold)
  }
  calls.push([operation,id,role]);return {}
 },{sessionController:{resolveAgent:async id=>({agent:agents[id]})},agents:{get:id=>agents[id]},subagents:{listChildren:async()=>[]},
    agentPresets:{composedPreset:()=>'infra-lead'},permissionPresets:{current:()=> 'review'},
    sandboxPolicy:{resolve:({session})=>({mode:classes.get(session)??'workspace-write'})},
    pilotHostSettings:{withResourceOperation:async run=>{guard.push('start');try{
     if(!allowStart)throw new Error('Host start unavailable')
     return await run()
    }finally{guard.push('end')}}}})
 assert.equal((await rpc('distributed-standby-target','',group,'agent')).ok,false)
 assert.equal((await rpc('distributed-standby-target',spareSession,group)).ok,false)
 for(const agent of Object.values(agents)){
  classes.set(agent.session,'read-only')
  assert.equal((await rpc('distributed-standby-target','',group)).ok,false)
  assert.equal((await rpc('serving-reconcile','',{service_id:group.service_id})).ok,false)
  classes.clear()
 }
 assert.deepEqual(calls,[]);assert.deepEqual(guard,[])
 assert.equal((await rpc('distributed-standby-target','',group)).ok,true)
 spareSession=names[1]
 assert.equal((await rpc('distributed-standby-target',spareSession,group)).ok,true)
 assert.equal((await rpc('serving-reconcile','',{service_id:group.service_id},'agent')).ok,false)
 assert.deepEqual(guard,[])
 assert.equal((await rpc('serving-reconcile','',{service_id:group.service_id})).ok,false)
 assert.equal(calls.filter(([op])=>op==='infra-serving-authorized').length,0)
 allowStart=true
 assert.equal((await rpc('serving-reconcile','',{service_id:group.service_id})).ok,true)
 hasCold=false
 assert.equal((await rpc('serving-reconcile','',{service_id:group.service_id})).ok,true)
 assert.deepEqual(guard,['start','end','start','end'])
 assert.equal(calls.filter(([op])=>op==='infra-serving-authorized').length,2)
})

test('Owner retirement can withdraw a PD cold start while its reconciliation is still waiting',async()=>{
 let arrived,finish
 const started=new Promise(resolve=>{arrived=resolve}),release=new Promise(resolve=>{finish=resolve})
 const rpc=rpcFixture(async(op,id,role,args)=>{
  if(op==='infra-serving-scope')return [{kind:'distributed_pd',task_id:'a'.repeat(32),pd_standby:true}]
  assert.equal(op,'infra-serving-authorized')
  if(args.action==='reconcile'){arrived();await release}
  return {action:args.action}
 },{pilotHostSettings:{withResourceOperation:run=>run()}})
 const input={service_id:'cold'},running=rpc('serving-reconcile','',input)
 await started
 try{
  assert.equal((await rpc('serving-reconcile','',input)).ok,false)
  assert.equal((await rpc('serving-retire','',{...input,expected_revision:2,request_id:'withdraw'})).ok,true)
 }finally{finish()}
 assert.equal((await running).ok,true)
})

test('idle settlement reads skip live service verification',async()=>{
  const reads=[]
  const agent={id:'root',status:'idle',session:{header:{}}}
  const rpc=rpcFixture(async(op,id,role,args)=>{
    if(op==='infra-asset-monitor')return []
    assert.equal(op,'infra-view')
    reads.push({...args})
    return {task:{id:'task',state:{status:'paused'}},actions:[]}
  },{agents:{get:()=>agent},agentPresets:{composedPreset:()=> 'infra-lead'},sandboxPolicy:{resolve:()=>({mode:'workspace-write'})}})
  assert.ok((await rpc('view','root',{verify_service:true})).ok)
  await new Promise(setImmediate)
  assert.equal(reads.filter(r=>r.verify_service===true).length,1)
  assert.equal(reads.filter(r=>r.verify_service===false).length,1)
})

test('architecture Owner read ignores stale selection and does not compete with task mutations',async()=>{
  let release,started=false
  const gate=new Promise(resolve=>{release=resolve}),calls=[]
  const rpc=rpcFixture(async(op,id,role)=>{
    calls.push({op,id,role})
    if(op==='infra-budget'){started=true;await gate}
    return {version:'pilot-architecture-v1'}
  })
  const pending=rpc('budget','deleted-root')
  assert.equal(started,true)
  assert.equal((await rpc('architecture','deleted-root')).ok,true)
  assert.equal(calls[1].id,'');assert.equal(calls[1].op,'infra-architecture');assert.equal(calls[1].role,'owner')
  assert.equal((await rpc('architecture','',{},'agent')).ok,false)
  assert.equal(calls.length,2)
  release();assert.equal((await pending).ok,true)
})

test('runtime diagnostics are owner-only and do not acquire a mutation claim',async()=>{
  let release,started=false
  const gate=new Promise(resolve=>{release=resolve})
  const rpc=rpcFixture(async()=>{started=true;await gate;return {}},{pilotWorkspace:{
    request:async()=>{started=true;await gate;return {}},runtimeDiagnostics:()=>({pool:{queued:0},stages:{}})}})
  const pending=rpc('budget','root')
  assert.equal(started,true)
  const result=await rpc('runtime-diagnostics','root')
  assert.equal(result.ok,true)
  assert.equal(result.value.pool.queued,0)
  assert.equal((await rpc('runtime-diagnostics','root',{},'agent')).ok,false)
  release();assert.equal((await pending).ok,true)
})

test('deployment comparison is an Owner read independent of the selected session',async()=>{
  const jobs={baseline_job_id:'b'.repeat(32),candidate_job_id:'c'.repeat(32)},calls=[]
  let release
  const rpc=rpcFixture(async(op,id,role,args)=>{
    if(op==='infra-budget'){await new Promise(done=>{release=done});return {}}
    calls.push({op,id,role,args:{...args}});return {status:'not_comparable'}
  },{sessionController:{resolveAgent:()=>{throw new Error('Comparison must not load a Session')}}})
  const active=rpc('budget','old-root')
  assert.equal((await rpc('compare-deployments','old-root',jobs,'agent')).ok,false)
  assert.equal((await rpc('compare-deployments','old-root',jobs)).value.status,'not_comparable')
  assert.deepEqual(calls,[{op:'infra-compare-deployments',id:'',role:'owner',args:jobs}])
  assert.equal((await rpc('budget','old-root')).ok,false)
  release();assert.ok((await active).ok)
})

test('sharing a layout decision requires an Owner and the selected Pilot root',async()=>{
  const calls=[], args={id:'a'.repeat(64)}
  const rpc=rpcFixture(async(op,id,role,payload)=>{
    calls.push({op,id,role,payload:{...payload}})
    return {id:payload.id}
  },{
    sessionController:{resolveAgent:async id=>({agent:{ctx:id,session:{header:id==='child'?{parentSession:'root'}:{}}}})},
    agentPresets:{composedPreset:id=>id==='other'?'repo-expert':'infra-lead'},
  })
  for(const endpoint of ['layout-decision-share','layout-decision-unshare']){
    for(const id of ['','child','other']) assert.equal((await rpc(endpoint,id,args)).ok,false)
    assert.equal((await rpc(endpoint,'root',args,'agent')).ok,false)
    assert.equal((await rpc(endpoint,'root',args)).value.id,args.id)
    assert.deepEqual(calls.pop(),{op:'infra-'+endpoint,id:'root',role:'owner',payload:args})
  }
  for(const id of ['','root']){
    assert.equal((await rpc('layout-decision-get',id,args)).value.id,args.id)
    assert.equal(calls.pop().id,id)
  }
  assert.equal(calls.length,0)
})

test('a two-node settings preview uses the existing Owner read channel during another operation',async()=>{
  let release
  const gate=new Promise(resolve=>{release=resolve}),calls=[]
  const rpc=rpcFixture(async(op,id,role,args)=>{calls.push({op,id,role,args});if(op==='infra-budget')await gate;return {}})
  const mutation=rpc('budget','same-task'),input={task_id:'a'.repeat(32),run_id:'b'.repeat(32),duration_seconds:120}
  assert.equal((await rpc('distributed-paired-settings','same-task',input,'agent')).ok,false)
  assert.equal((await rpc('distributed-paired-settings','same-task',input)).ok,true)
  assert.equal(calls.length,2);assert.equal(calls[1].id,'');assert.equal(calls[1].role,'owner')
  assert.equal(calls[1].op,'infra-distributed-paired-settings');assert.deepEqual({...calls[1].args},input)
  release();assert.equal((await mutation).ok,true)
})

test('network and distributed catalog reads can load concurrently without sharing a mutation claim',async()=>{
  let release
  const gate=new Promise(resolve=>{release=resolve}), calls=[]
  const rpc=rpcFixture(async operation=>{calls.push(operation);if(operation==='infra-network-catalog')await gate;return []})
  const first=rpc('network-catalog','')
  assert.equal((await rpc('distributed-catalog','')).ok,true)
  assert.equal((await rpc('distributed-preflight','')).ok,true)
  assert.equal((await rpc('distributed-catalog','',{},'agent')).ok,false)
  release();assert.equal((await first).ok,true)
  assert.deepEqual(calls,['infra-network-catalog','infra-distributed-catalog','infra-distributed-preflight'])
})

test('pause interrupts the actual native catalog child id before cancelling the root', async () => {
  const stopped=[],root={id:'root'},rpc=rpcFixture(async()=>({task:{id:'t',state:{status:'paused'}}}),{
    agents:{get:()=>root},subagents:{listChildren:async()=>[{id:'native-child'}],interrupt:(id,authority)=>{stopped.push(id);assert.equal(authority.agent,root)}},
    sessionController:{cancel:async()=>{stopped.push('root')}}})
  assert.equal((await rpc('pause','root')).ok,true)
  assert.deepEqual(stopped,['native-child','root'])
})

test('Owner start and resume direct the bound root to its current deployment candidate and evidence', async () => {
  const calls=[], prompts=[]
  const task={id:'task',revision:2,plan:{kind:'deploy_verify'},state:{status:'running'}}
  const rpc=rpcFixture(async operation=>{
    calls.push(operation)
    return {task}
  },{
    sessionController:{resolveAgent:async()=>({agent:{session:{}}}),prompt:async input=>prompts.push(input)},
    sandboxPolicy:{resolve:()=>({mode:'workspace-write'})},
  })
  for (const endpoint of ['start','resume']) {
    const reply=await rpc(endpoint,'root',{request_id:endpoint+'-request',expected_revision:1})
    assert.equal(reply.ok,true)
    assert.deepEqual(calls.splice(0),['infra-view','infra-bind','infra-'+endpoint,'infra-view'])
    const prompt=prompts.pop()
    assert.equal(prompt.sessionId,'root')
    assert.equal(prompt.requestId,'infra-control-'+endpoint+'-request')
    assert.equal(prompt.mode,'queue')
    assert.match(prompt.content[0].text,/baseline_candidate.*pilot_infra_candidate.*pilot_infra_launch.*pilot_infra_test/)
    assert.match(prompt.content[0].text,/reconcile an unknown result/)
  }
  for (const plan of [{kind:'diagnose_repair'},{kind:'deploy_verify',engine_source_profile:'engine'}]) {
    task.plan=plan
    task.revision=3
    assert.equal((await rpc('resume','root',{request_id:'resume-other',expected_revision:2})).ok,true)
    assert.doesNotMatch(prompts.pop().content[0].text,/baseline_candidate/)
  }
  task.state.execution_mode='manual'
  task.revision=4
  assert.equal((await rpc('resume','root',{request_id:'owner-resume',expected_revision:3})).ok,true)
  assert.equal(prompts.length,0)
  task.state.execution_mode='agent'
  for(const status of ['paused','cancelled','running']){
    task.state.status=status
    const revision=status==='running'?1:3
    assert.equal((await rpc('resume','root',{request_id:'resume-request',expected_revision:revision})).ok,true)
    assert.equal(prompts.length,0)
  }
})

test('a successful control response does not wake a root whose live mode changed before admission',async()=>{
  let reads=0
  const prompts=[],task={id:'task',revision:2,plan:{kind:'deploy_verify'},state:{status:'running',execution_mode:'agent'}}
  const rpc=rpcFixture(async op=>{
    if(op==='infra-view'&&++reads===2)return {task:{...task,state:{...task.state,execution_mode:'manual'}}}
    return {task}
  },{
    sessionController:{resolveAgent:async()=>({agent:{session:{}}}),prompt:async payload=>prompts.push(payload)},
    sandboxPolicy:{resolve:()=>({mode:'workspace-write'})},
  })
  const reply=await rpc('resume','root',{request_id:'manual-during-resume',expected_revision:1})
  assert.equal(reply.ok,true)
  assert.equal(reply.value.task.state.execution_mode,'manual')
  assert.deepEqual(prompts,[])
})

function settlementFixture(handler){
  const hooks=new Map(),prompts=[],calls=[]
  const agent={id:'root',status:'idle',session:{header:{}}}
  const request=async (op,id,role,args)=>{calls.push(op);return handler(op,args)}
  const rpc=rpcFixture(request,{
    on:(event,listener)=>hooks.set(event,listener),agentPresets:{composedPreset:()=> 'infra-lead'},
    agents:{get:()=>agent},subagents:{listChildren:async()=>[]},pilotWorkspace:{request,waitTree:async()=>{}},
    sessionController:{prompt:async message=>prompts.push(message.requestId),cancel:async()=>{}},
  })
  hooks.get('agent/created')({agent})
  return {rpc,calls,prompts,check(){hooks.get('agent/status')({agent,status:'idle'});return new Promise(setImmediate)}}
}

test('asset settlement reconciles without waking a paused, manual or managed task',async()=>{
  for(const [status,mode,kind,notify] of [
    [null,null,null,true],['running',undefined,'deploy_verify',true],['running','agent','deploy_verify',true],
    ['running','manual','deploy_verify',false],['paused','agent','deploy_verify',false],['cancelled','agent','deploy_verify',false],
    ['running','managed','capacity_calibration',false],
  ]){
    const task=status&&{id:'task',plan:{kind},state:{status,execution_mode:mode,active_job:'another-job'}}
    const fixture=settlementFixture(op=>op==='infra-asset-monitor'?[{id:'download'}]:{task,events:[]})
    await fixture.check()
    assert.deepEqual(fixture.prompts,notify?['infra-settled-asset-download']:[])
    assert.deepEqual(fixture.calls,['infra-asset-monitor','infra-view',...(notify?['infra-asset-notified']:[])])
  }
})

test('job notification rechecks the task after a stale view and retries only an unacknowledged job',async()=>{
  const event={kind:'job_settled',seq:41,data:{id:'job',action:'test',status:'completed'}}
  for(const change of ['manual','paused','revision','binding','already-notified','overlapping-pause']){
    let reads=0,release,entered
    const reading=new Promise(resolve=>{entered=resolve}),gate=new Promise(resolve=>{release=resolve})
    const task={id:'task',revision:2,state:{status:'running',execution_mode:'agent',notified_jobs:[]}}
    const fixture=settlementFixture(async op=>{
      if(op==='infra-asset-monitor')return []
      if(op==='infra-view'){
        reads++
        if(reads===2){
          entered()
          const old=structuredClone(task)
          await gate
          if(change==='overlapping-pause')return {task:old,events:[event]}
        }
        return {task:structuredClone(task),events:[event]}
      }
      if(op==='infra-notified')task.state.notified_jobs=['job']
      return {task}
    })
    const first=fixture.check()
    await reading
    if(change==='manual')task.state.execution_mode='manual'
    if(change==='paused')task.state.status='paused'
    if(change==='revision')task.revision++
    if(change==='binding')task.id='different'
    if(change==='already-notified')task.state.notified_jobs=['job']
    if(change==='overlapping-pause'){
      task.state.status='paused'
      assert.equal((await fixture.rpc('pause','root',{request_id:'pause-now',expected_revision:2})).ok,true)
    }
    release()
    await first
    assert.deepEqual(fixture.prompts,[],change)
    assert.ok(!fixture.calls.includes('infra-notified'),change)
    task.id='task';task.state.status='running';task.state.execution_mode='agent'
    await fixture.check()
    assert.deepEqual(fixture.prompts,change==='already-notified'?[]:['infra-settled-job'],change)
  }
})

test('native settlement notification contains only a Job reference and preserves raw evidence', async () => {
  const hooks=new Map(),prompts=[],raw={artifact:{runtime_files:{huge:'private-raw-marker'.repeat(5000)}}}
  const event={seq:41,kind:'job_settled',data:{id:'job',action:'engine_build',candidate_id:'c2',status:'completed',evidence:'jobs/job/result.json',result:raw}}
  const agent={id:'root',session:{header:{}},status:'idle'},view={task:{state:{status:'running',notified_jobs:[],active_job:null}},events:[event]}
  const ctx={effect:fn=>fn(),on:(name,fn)=>hooks.set(name,fn),logger:{warn(){}},connection:{rpc:{handle:()=>{}}},
    agentPresets:{composedPreset:()=> 'infra-lead'},pilotWorkspace:{request:async operation=>{
      if(operation==='infra-notified')view.task.state.notified_jobs=['job'];return view},waitTree:async()=>{}},
    sessionController:{prompt:async value=>prompts.push(value)}}
  const code=readFileSync(new URL('../harness/runtime/plugins/infra-domain/index.mjs',import.meta.url),'utf8').replace(/^import .*$/m,'const SessionId=value=>value').replaceAll('export ','')
  vm.runInNewContext(code+'\napply(ctx)',{ctx,AbortController,setInterval:()=>({unref(){}}),clearInterval(){}})
  hooks.get('agent/created')({agent});hooks.get('agent/status')({agent,status:'idle'})
  await new Promise(setImmediate)
  assert.equal(prompts.length,1)
  assert.match(prompts[0].content[0].text,/jobs\/job\/result.json/)
  assert.doesNotMatch(prompts[0].content[0].text,/private-raw-marker|runtime_files/)
  assert.ok(prompts[0].content[0].text.length < 1000)
  assert.equal(event.data.result,raw)
  hooks.get('agent/status')({agent,status:'idle'});await new Promise(setImmediate)
  assert.equal(prompts.length,1)
})

test('Owner calibration start and job settlement leave the native model idle',async()=>{
  const calls=[],hooks=new Map(),prompts=[]
  const agent={id:'calibration-root',status:'idle',ctx:{},session:{header:{}}}
  const view={task:{id:'calibration-task',plan:{kind:'capacity_calibration'},state:{status:'running',active_job:'job'}},events:[]}
  const handler=async op=>{calls.push(op);return op==='infra-asset-monitor'?[]:view}
  const rpc=rpcFixture(handler,{
    on:(name,fn)=>hooks.set(name,fn),sessionController:{resolveAgent:async()=>({agent}),prompt:async value=>prompts.push(value)},
    sandboxPolicy:{resolve:()=>({mode:'workspace-write'})},agentPresets:{composedPreset:()=> 'infra-lead'},
    pilotWorkspace:{request:handler,waitTree:async()=>{}},
  })
  assert.equal((await rpc('start',agent.id,{request_id:'owner-calibration',expected_revision:1})).ok,true)
  assert.deepEqual(calls.splice(0),['infra-view','infra-bind','infra-start'])
  view.task.state.active_job=null
  view.events.push({kind:'job_settled',seq:1,data:{id:'job',action:'calibrate',status:'completed',evidence:'jobs/job/result.json'}})
  hooks.get('agent/created')({agent});hooks.get('agent/status')({agent,status:'idle'})
  await new Promise(setImmediate)
  assert.deepEqual(calls,['infra-asset-monitor','infra-view'])
  assert.deepEqual(prompts,[])
})

test('view remains available while an expert is still settling', async () => {
  let release, entered, timer
  const waiting = new Promise(resolve => { release = resolve })
  const started = new Promise(resolve => { entered = resolve })
  const calls=[], agent={id:'root',status:'idle',session:{header:{}}}
  const view={task:{state:{status:'running',notified_jobs:[],active_job:null}},events:[],actions:['pause']}
  const rpc=rpcFixture(async operation=>{
    calls.push(operation)
    return operation==='infra-asset-monitor' ? [] : view
  },{
    agents:{get:()=>agent}, agentPresets:{composedPreset:()=> 'infra-lead'},
    sandboxPolicy:{resolve:()=>({mode:'workspace-write'})},
    pilotWorkspace:{request:async operation=>{
      calls.push(operation)
      return operation==='infra-asset-monitor' ? [] : view
    },waitTree:async()=>{entered();await waiting}},
  })
  try {
    const result=await Promise.race([rpc('view'),new Promise(resolve=>{timer=setTimeout(()=>resolve(null),1000)})])
    assert.equal(result?.ok,true)
    await started
    assert.equal(calls.includes('infra-idle'),false)
  } finally { clearTimeout(timer);release() }
  await new Promise(setImmediate)
  await new Promise(setImmediate)
  assert.equal(calls.filter(operation=>operation==='infra-idle').length,1)
})

test('a task switched to manual during settlement is not paused', async () => {
  let release, entered
  const waiting=new Promise(resolve=>{release=resolve}), started=new Promise(resolve=>{entered=resolve})
  const calls=[], agent={id:'root',status:'idle',session:{header:{}}}
  const view={task:{id:'task',revision:2,state:{status:'running',notified_jobs:[],active_job:null}},events:[],actions:[]}
  const rpc=rpcFixture(async operation=>{
    calls.push(operation)
    return operation==='infra-asset-monitor' ? [] : view
  },{
    agents:{get:()=>agent}, agentPresets:{composedPreset:()=> 'infra-lead'},
    sandboxPolicy:{resolve:()=>({mode:'workspace-write'})},
    pilotWorkspace:{request:async operation=>{
      calls.push(operation)
      return operation==='infra-asset-monitor' ? [] : view
    },waitTree:async()=>{entered();await waiting}},
  })
  assert.equal((await rpc('view')).ok,true)
  await started
  view.task.state.execution_mode='manual'
  release()
  await new Promise(setImmediate)
  await new Promise(setImmediate)
  assert.equal(calls.includes('infra-idle'),false)
})

test('a Job settled during tree waiting is notified before idle', async () => {
  let release, entered
  const waiting=new Promise(resolve=>{release=resolve}), started=new Promise(resolve=>{entered=resolve})
  const calls=[], prompts=[], agent={id:'root',status:'idle',session:{header:{}}}
  const view={task:{id:'task',revision:2,state:{status:'running',notified_jobs:[],active_job:null}},events:[],actions:[]}
  const request=async operation=>{
    calls.push(operation)
    if(operation==='infra-asset-monitor')return []
    if(operation==='infra-notified')view.task.state.notified_jobs=['job']
    return view
  }
  const rpc=rpcFixture(request,{
    agents:{get:()=>agent}, agentPresets:{composedPreset:()=> 'infra-lead'},
    sandboxPolicy:{resolve:()=>({mode:'workspace-write'})},sessionController:{prompt:async value=>prompts.push(value)},
    pilotWorkspace:{request,waitTree:async()=>{entered();await waiting}},
  })
  assert.equal((await rpc('view')).ok,true)
  await started
  view.events.push({seq:1,kind:'job_settled',data:{id:'job',action:'test',status:'completed'}})
  release()
  await new Promise(setImmediate)
  await new Promise(setImmediate)
  assert.equal(calls.includes('infra-idle'),false)
  assert.equal((await rpc('view')).ok,true)
  await new Promise(setImmediate)
  await new Promise(setImmediate)
  assert.equal(prompts.length,1)
  assert.ok(calls.includes('infra-notified'))
})

test('deleted Session selection cannot block the Owner resource catalog or permit mutations', async () => {
  const calls = []
  const rpc = rpcFixture(async operation => { calls.push(operation); return { servers: [{ id: 'machine' }] } }, {
    sessionController: { resolveAgent: async id => {
      assert.equal(id, 'deleted-root')
      return { error: Object.assign(new Error('Session was deleted'), { code: 'session/not-found' }) }
    } },
  })
  const catalog = await rpc('resource-catalog', 'deleted-root')
  assert.equal(catalog.ok, true)
  assert.equal(catalog.value.servers[0].id, 'machine')
  assert.equal(catalog.value.session_permission, null)
  assert.equal(catalog.value.session_selection.status, 'missing')
  assert.equal(catalog.value.session_selection.session_id, 'deleted-root')
  for (const endpoint of ['resource-session-permission', 'start', 'resume']) {
    const result = await rpc(endpoint, 'deleted-root', { mode: 'review' })
    assert.equal(result.ok, false)
    assert.match(result.error.message, /Session was deleted/)
  }
  assert.deepEqual(calls, ['infra-resource-catalog'])
})

test('resource catalog preserves valid proposal-only Session permissions and rejects other failures', async () => {
  let failure
  const rpc = rpcFixture(async () => ({ servers: [] }), {
    sessionController: { resolveAgent: async () => failure ? { error: failure } : { agent: { session: 'proposal-root' } } },
    permissionPresets: { current: session => { assert.equal(session, 'proposal-root'); return 'observe' } },
  })
  const valid = await rpc('resource-catalog')
  assert.equal(valid.ok, true)
  assert.equal(valid.value.session_permission.mode, 'observe')
  assert.equal(valid.value.session_selection, undefined)
  failure = Object.assign(new Error('Ownership failure'), { code: 'session/subagent-owned' })
  assert.equal((await rpc('resource-catalog')).ok, false)
  failure = undefined
  const broken = rpcFixture(async () => ({}), {
    sessionController: { resolveAgent: async () => { throw new Error('Storage unavailable') } },
  })
  const result = await broken('resource-catalog')
  assert.equal(result.ok, false)
  assert.match(result.error.message, /Storage unavailable/)
})

test('rejected overlapping RPCs cannot release another request claim', async () => {
  let release
  const calls = []
  const rpc = rpcFixture(async (operation, session) => {
    calls.push([operation, session])
    if (calls.length === 1) return new Promise(resolve => { release = resolve })
    return { saved: true }
  })
  const first = rpc('budget')
  assert.equal((await rpc('budget')).ok, false)
  assert.equal((await rpc('budget')).ok, false)
  assert.equal(calls.length, 1)
  assert.equal((await rpc('budget', 'other-root')).ok, true)
  release({ saved: true })
  assert.equal((await first).ok, true)
  assert.equal((await rpc('budget')).ok, true)
  assert.equal(calls.length, 3)
})

test('usage guide never resolves stale Sessions or clears an active mutation claim', async () => {
  let release
  const calls=[]
  const rpc=rpcFixture(async operation=>{
    calls.push(operation)
    if(operation==='infra-budget')return new Promise(resolve=>{release=resolve})
    assert.equal(operation,'infra-guide');return {features:[]}
  },{sessionController:{resolveAgent:()=>{throw new Error('Guide must not resolve Sessions')}}})
  const pending=rpc('budget','deleted-root')
  assert.equal((await rpc('guide','deleted-root')).ok,true)
  assert.equal((await rpc('budget','deleted-root')).ok,false)
  assert.deepEqual(calls,['infra-budget','infra-guide'])
  release({saved:true});await pending
})

test('new chat always creates a fresh native root and never offers a bound blank for reuse', async () => {
  const creates = []
  const rpc = rpcFixture(() => { throw new Error('New chat must not modify a task') }, {
    pilotWorkspace: { rootId:()=> 'bound-blank',inboxPath:()=> '/fixture/runs/harness-inbox' },
    workspaceRegistry: { get:()=>({id:'selected-workspace'}),list:()=>[{id:'selected-workspace',sessionIds:['bound-blank']}] },
    sessionController: { resolveAgent:async()=>({agent:{id:'bound-blank'}}),create: async request => { creates.push(request); return { sessionId: 'fresh-' + creates.length } } },
  })
  assert.equal((await rpc('new-session', 'bound-blank')).value.sessionId, 'fresh-1')
  assert.equal((await rpc('new-session', 'bound-blank')).value.sessionId, 'fresh-2')
  assert.ok(creates.every(request => request.sessionId === undefined && request.agentPreset === 'infra-lead'))
  assert.ok(creates.every(request => request.workspaceId==='selected-workspace'))
})

function receiptFixture({ handler, selected = null, navigation = new AbortController(), locale } = {}) {
  let plugin, definition, active
  const slots = new Map(), opened = [], listeners = new Map(), requests = [], timers=new Set()
  const storage = new Map(selected ? [['pilot-infra-selected', selected]] : [])
  const React = { createElement: (type, props, ...children) => ({ type, props: props ?? {}, children }),
    useSyncExternalStore: (_subscribe, snapshot) => snapshot(),
    useState: initial => {
      const index = active.cursor++, instance = active
      if (!(index in instance.values)) instance.values[index] = initial
      return [instance.values[index], value => { instance.values[index] = typeof value === 'function' ? value(instance.values[index]) : value }]
    },
    useRef: initial => { const index = active.cursor++; return active.values[index] ??= { current: initial } },
    useEffect: (effect, deps) => {
      const index = active.cursor++, previous = active.values[index], instance = active
      if (!previous || deps.some((value, i) => value !== previous.deps[i])) {
        previous?.cleanup?.()
        instance.effects.push(() => { instance.values[index] = { deps, cleanup: effect() } })
      }
    },
  }
  vm.runInNewContext(readFileSync(new URL('../harness/runtime/plugins/infra-domain/client.js', import.meta.url), 'utf8'), {
    crypto:webcrypto,TextEncoder,
    window: { __pilotEnglish:english, __ModuleLoader__: { load: value => { plugin = value } } },
    document: { createElement: () => ({ remove() {} }), head: { append() {} },
      addEventListener: (name, fn) => listeners.set(name, fn), removeEventListener: name => listeners.delete(name) },
    localStorage: { getItem: key => storage.get(key) ?? null, setItem: (key, value) => storage.set(key, value), removeItem: key => storage.delete(key) },
    setInterval: fn=>{timers.add(fn);return fn}, clearInterval:fn=>timers.delete(fn),
  })
  plugin.factory(() => React).apply({
    effect: fn => fn(),
    locale,
    uiConversation: { events: { register: value => { definition = value } } },
    slots: { inject: (_name, fn) => fn(), register: (slot, component) => slots.set(['settings.section','main','sidebar.panellist','pilot.history.page'].includes(slot.name)?slot.name+':'+(slot.id??slot.key):slot.name, component) },
    sidebarRightTabs: { register() {} }, sidebarRight: { openTab: kind => opened.push(kind) },
    connection: { rpc: { call: async (_path, method, payload) => {
      requests.push({ method, payload })
      try { return { ok: true, value: handler ? await handler(method, payload) : { sessionId: 'fresh-root' } } }
      catch (error) { return { ok: false, error: { message: error.message } } }
    } } },
    uiWorkspace: { openSession: id => opened.push(id) },
    sessions: {list:{getSnapshot:()=>({ids:selected?[selected]:[]})},retainInfo:()=>({getSnapshot:()=>({retainedBy:{mainView:1}})})},workspaces:{},
    layout: { selectPanel: id => opened.push(id),beginNavigation:()=>navigation.signal },
  })
  const replay = events => {
    const states = new Map()
    for (const event of events) {
      const match = definition.match(event)
      if (!match) continue
      const state = states.get(match.id)
      states.set(match.id, state ? definition.update({ state }, { event }) : definition.start({}, { event }))
    }
    return new Map([...states].map(([id, state]) => [id, definition.buildLocationData({ id, state }, 'turn')?.value]))
  }
  const render = (receipt, status = 'closed') => slots.get('conversation.chat.turnTail')({ turn: {
    status, data: { source: () => ({ getSnapshot: () => receipt }) },
  } })
  const mount = element => {
    const instance = { cursor: 0, values: [], effects: [] }
    let tree
    const render = () => {
      active = instance; instance.cursor = 0; instance.effects = []
      tree = element.type(element.props)
      for (const effect of instance.effects) effect()
      return tree
    }
    render()
    return { render, tree: () => tree }
  }
  return { replay, render, opened, listeners, requests, mount, storage, slots, timers, main: () => slots.get('main:pilot-infra-workbench')(),settings:()=>slots.get('pilot.history.page:evaluations')() }
}

test('evaluation page shows empty catalog and failed reads without starting tasks', async()=>{
  let attempt=0
  const f=receiptFixture({handler:async method=>{
    if(method==='catalog')return {assets:{ready:false}}
    assert.equal(method,'evaluation-catalog')
    if(++attempt===1)throw new Error('temporary failure')
    return {cases:[{id:'case',family:'runtime',split:'held_out',supported:false}],report:null,error:null}
  }})
  const all=tree=>typeof tree==='object'&&tree?[tree,...tree.children.flat(Infinity).flatMap(all)]:[]
  const words=tree=>typeof tree==='string'?tree:tree?.children?.flat(Infinity).map(words).join(' ')??''
  const page=f.mount(all(f.settings()).find(n=>typeof n.type==='function'&&n.type.name==='Evaluations'))
  assert.ok(f.slots.has('sidebar.panellist:pilot-history'))
  assert.ok(!f.slots.has('sidebar.panellist:pilot-evaluation-history'))
  assert.ok(!f.slots.has('settings.section:pilot-evaluation'))
  await new Promise(setImmediate)
  assert.match(words(page.render()),/评测读取失败/)
  await all(page.render()).find(n=>n.type==='button').props.onClick()
  assert.match(words(page.render()),/尚未发布评测结果/)
  assert.match(words(page.render()),/评分链路待接入/)
  assert.ok(f.requests.every(r=>['catalog','evaluation-catalog'].includes(r.method)))
})
test('history keeps one sidebar destination and selects keyed pages with keyboard navigation',()=>{
  const f=receiptFixture(), rendered=[]
  const component=f.slots.get('main:pilot-history')
  const page=f.mount({type:component,props:{renderSlot:(name,owner,options)=>{rendered.push({name,owner,key:options.entryKey});return null}}})
  assert.equal(rendered.at(-1).key,'evaluations')
  let tree=page.render()
  let tabs=nodes(tree).filter(n=>n.props.role==='tab')
  assert.deepEqual(tabs.map(t=>text(t)),['历史评测','历史应用'])
  tabs[1].props.onClick();tree=page.render()
  assert.equal(rendered.at(-1).key,'applications')
  assert.equal(nodes(tree).find(n=>n.props.role==='tabpanel').props['aria-labelledby'],'pilot-history-tab-applications')
  let focused=false,prevented=false
  tabs=nodes(tree).filter(n=>n.props.role==='tab')
  tabs[1].props.onKeyDown({key:'Home',preventDefault(){prevented=true},currentTarget:{parentElement:{children:[{focus(){focused=true}},{}]}}})
  page.render()
  assert.ok(focused&&prevented);assert.equal(rendered.at(-1).key,'evaluations')
  assert.ok(f.requests.length===0)
  assert.ok(!f.slots.has('settings.section:pilot-history'))
  f.mount({type:f.slots.get('main:pilot-evaluation-history'),props:{}})
  assert.equal(f.opened.at(-1),'pilot-history')
})
const task = { id: 'task-a', revision: 1, plan: { title: '部署 Qwen3', goal: '部署并完成独立测试' }, state: { status: 'draft' } }
const call = (turn, name = 'pilot_infra_plan') => ({ type: 'tool/call', data: { turn, name, callId: 'call-' + turn } })
const result = (turn, value, isError = false) => ({ type: 'tool/result', data: { turn, message: {
  toolCallId: 'call-' + turn, isError, content: [{ type: 'text', text: JSON.stringify(value) }],
} } })
const nodes = tree => Array.isArray(tree) ? tree.flatMap(nodes) : !tree || typeof tree !== 'object' ? [] : [tree, ...tree.children.flatMap(nodes)]
const text = tree => Array.isArray(tree) ? tree.map(text).join(' ') : typeof tree === 'string' ? tree : tree && typeof tree === 'object' ? tree.children.map(text).join(' ') : ''
const settleUi = async () => { for (let i = 0; i < 12; i++) await Promise.resolve() }

test('periodic refresh lets a slow task read finish',async()=>{
  let unblock
  const ui=receiptFixture({selected:'root',handler:async method=>{
    if(method==='catalog')return {assets:{ready:true},tasks:[]}
    assert.equal(method,'view')
    await new Promise(resolve=>{unblock=resolve})
    return {task:{id:'original-task'}}
  }})
  const body=ui.mount(ui.main())
  await settleUi()
  for(let i=0;i<3;i++)for(const poll of ui.timers)poll()
  assert.deepEqual(ui.requests.map(r=>r.method),['catalog','view'])
  assert.ok(ui.requests.every(r=>r.payload.verify_service===false))
  unblock();await settleUi()
  assert.equal(nodes(body.render()).find(n=>n.type?.name==='Task').props.view.task.id,'original-task')
})

test('rapid task selections keep the latest verified detail without a second catalog read',async()=>{
  const views=['a','b','c'].map(id=>({task:{...task,id,state:{status:'draft',session_id:'root-'+id}}}))
  const pending=new Map()
  const ui=receiptFixture({handler:async(method,args)=>{
    if(method==='catalog')return {assets:{ready:true},tasks:views}
    if(method==='open')return {sessionId:'root-'+args.task_id}
    assert.equal(method,'view')
    return new Promise(resolve=>pending.set(args.session_id,resolve))
  }})
  const body=ui.mount(ui.main());await settleUi()
  const records=()=>nodes(body.render()).filter(n=>n.props.className==='infra-task-record')
  const finish=(index)=>pending.get(views[index].task.state.session_id)(views[index])
  assert.match(text(body.render()),/正在读取任务与资产/)
  assert.doesNotMatch(text(body.render()),/还没有任务方案/)
  const first=records()[1].props.onClick();await settleUi()
  await records()[1].props.onClick()
  const last=records()[2].props.onClick();await settleUi()
  for(const poll of ui.timers)poll()
  finish(2);await last;body.render()
  finish(1);finish(0);await first;await settleUi()
  const detail=nodes(body.render()).find(n=>n.type?.name==='Task')
  assert.equal(detail.props.view.task.id,'c')
  assert.equal(detail.props.sessionId,'root-c')
  assert.equal(ui.storage.get('pilot-infra-selected'),'root-c')
  assert.equal(ui.requests.filter(r=>r.method==='catalog').length,1)
  assert.equal(ui.requests.filter(r=>r.method==='open').length,2)
  assert.equal(ui.requests.filter(r=>r.method==='view').length,3)
})

test('an unconfirmed manual save keeps the draft and retries the same request',async()=>{
  const ids=[],saved={sessionId:'bound-root',task:{...task,state:{status:'draft',session_id:'bound-root'}}}
  const ui=receiptFixture({handler:async(method,payload)=>{
    if(method==='catalog')return {assets:{ready:true},tasks:[]}
    assert.equal(method,'create')
    ids.push(payload.request_id)
    return ids.length===1?{...saved,sessionId:'wrong-root'}:saved
  }})
  const body=ui.mount(ui.main())
  await settleUi()
  nodes(body.render()).find(n=>n.type==='button'&&text(n)==='手动填写方案').props.onClick()
  const editor=()=>nodes(body.render()).find(n=>n.type?.name==='Editor')
  await editor().props.onSave(task.plan)
  assert.match(text(body.render()),/返回的任务与当前选择不一致/)
  await editor().props.onSave(task.plan)
  const detail=nodes(body.render()).find(n=>n.type?.name==='Task')
  assert.equal(detail.props.view.task.id,task.id)
  assert.equal(detail.props.sessionId,'bound-root')
  assert.equal(ids.length,2)
  assert.ok(ids[0]&&ids[0]===ids[1])
})
test('deployment operations load on demand, retry the original experiment and use the selected baseline',async()=>{
  for(const language of ['zh','en']){
    const session='ops-root',job='e'.repeat(32),tid='f'.repeat(32)
    const view={task:{...task,id:tid,plan:{...task.plan,kind:'deploy_verify',machine_id:'memory-node',gpu_ids:[1],serving:{context_length:512,mem_fraction_static:.37},
      workload:{input_lengths:[16],concurrency:[1]}},state:{status:'running',session_id:session,experiments:[
        {candidate_id:'c1',job_id:job,passed:true,identity:{runtime:'remote-docker'},runtime_settings:{mem_fraction_static:0.2,speculative_algorithm:'disabled'},cases:[]}],hypotheses:[],strategy:{mode:'single'},strategy_history:[]}},
      service_candidate:'c1',actions:[],candidates:[],events:[],budget:{used_tokens:0,requests:0}}
    const attempts=[]
    const ui=receiptFixture({selected:session,locale:{getSnapshot:()=>({active:language})},handler:async(method,payload)=>{
      if(method==='catalog')return {assets:{ready:true,machines:[{id:'memory-node',max_deployment_memory_fraction:.84}]},tasks:[view]}
      if(method==='view')return view
      assert.equal(payload.session_id,session)
      assert.equal(payload.task_id,tid)
      if(method==='optimization-inspect')return {task_id:tid,experiments:[{experiment_id:'prior',factor:'max_running_requests',value:4,
        status:'restoration_failed',restoration:{configuration_verified:true,objective_recovered:false,maximum_rollback_regression_pct:2}},
        {experiment_id:'cache',factor:'disable_radix_cache',value:false,jobs:{test:'first',confirm:'confirm'},status:'rollback_required',
          reason:'holdout_cache_conditions_changed',initial_assessment:{job_id:'first',cases:[{input_length:32,concurrency:1,
            candidate_cached_input_tokens:{warmup:[0,8],measured:[4,12]}}]},assessment:{job_id:'confirm',cases:[{input_length:32,concurrency:1,
            baseline_cached_input_tokens:{warmup:[0,0],measured:[0,0]},candidate_cached_input_tokens:{warmup:[0,8],measured:[12,4]}}]}}],
        allocation:{status:'settled',gpu_seconds:245,online_requests:{assigned:4,succeeded:2,unresolved:1,quality_checked:2,quality_passed:1,
          gpu_seconds_per_success:null}},diagnostics:[]}
      if(method==='serving-view')return {services:[]}
      assert.equal(method,'optimization-prepare')
      attempts.push({...payload})
      if(attempts.length===1)throw new Error('response lost')
      return {task_id:tid,status:'prepared'}
    }})
    const body=ui.mount(ui.main());await settleUi()
    const taskPanel=ui.mount(nodes(body.render()).find(n=>n.type?.name==='Task'))
    const ops=ui.mount(nodes(taskPanel.render()).find(n=>n.type?.name==='DeploymentOperations'))
    assert.equal(ui.requests.some(r=>r.method==='optimization-inspect'),false)
    ops.tree().props.onToggle({currentTarget:{open:true}});await settleUi()
    const translation=key=>language==='zh'?key:english[key]
    assert.ok(text(ops.render()).includes(translation('任务累计占卡（GPU·秒）')+' · 245'))
    assert.ok(text(ops.render()).includes(translation('两次候选测量的逐请求缓存命中数不同')))
    assert.ok(text(ops.render()).includes(translation('每个请求命中的输入 token 数')))
    assert.ok(text(ops.render()).includes(translation('候选复测')+' · '+translation('预热请求')+' [0, 8] · '+translation('计时请求')+' [12, 4]'))
    assert.ok(text(ops.render()).includes(translation('在线生成成功 / 已分配请求')+' · 2 / 4'))
    assert.ok(text(ops.render()).includes(translation('结果待核对')+' 1'))
    assert.ok(!text(ops.render()).includes(translation('每个成功在线请求分摊的任务 GPU·秒')))
    const input=nodes(ops.render()).find(el=>el.type==='label'&&el.children[0]===translation('候选值')).children[1]
    const freeze=()=>nodes(ops.render()).find(n=>n.type==='button'&&text(n)===translation('冻结实验方案'))
    assert.equal(input.props.max,.6)
    input.props.onChange({target:{value:'0.7'}})
    assert.ok(freeze().props.disabled&&text(ops.render()).includes(translation('提高单机部署显存比例需要独立资源审批')))
    await freeze().props.onClick();assert.equal(attempts.length,0)
    view.task.plan.authorization_id='reviewed'
    assert.ok(freeze().props.disabled&&text(ops.render()).includes(translation('候选显存比例超过获批方案')))
    await freeze().props.onClick();assert.equal(attempts.length,0)
    input.props.onChange({target:{value:'0.33'}})
    assert.equal(freeze().props.disabled,false)
    await freeze().props.onClick()
    assert.match(text(ops.render()),/response lost/)
    await freeze().props.onClick()
    assert.equal(attempts.length,2)
    assert.deepEqual(attempts[0],attempts[1])
    assert.equal(attempts[0].value,0.33)
    assert.equal(attempts[0].baseline_job_id,job)
    assert.equal(attempts[0].maximum_rollback_regression_pct,undefined)
    assert.ok(text(ops.render()).includes(translation('回滚后的目标指标超出容差')))
    const select=label=>nodes(ops.render()).find(el=>el.type==='label'&&el.children[0]===translation(label)).children[1]
    select('回滚允许的指标退化（%，默认 0）').props.onChange({target:{value:'100'}})
    assert.equal(freeze().props.disabled,true)
    select('回滚允许的指标退化（%，默认 0）').props.onChange({target:{value:'2.5'}})
    select('待验证因素').props.onChange({target:{value:'speculative_algorithm'}})
    assert.deepEqual(nodes(select('候选值')).filter(n=>n.type==='option').map(n=>n.props.value),['','NGRAM'])
    select('候选值').props.onChange({target:{value:'NGRAM'}})
    await freeze().props.onClick();assert.equal(attempts.at(-1).value,'NGRAM');assert.equal(attempts.at(-1).factor,'speculative_algorithm')
    assert.equal(attempts.at(-1).maximum_rollback_regression_pct,2.5)
    view.task.state.experiments[0].runtime_settings.speculative_algorithm='NGRAM'
    assert.ok(!nodes(select('待验证因素')).some(n=>n.props.value==='speculative_algorithm'))
  }
})
test('the service panel follows an alert to the original request and clears stale lookup results',async()=>{
  const session='serve-root',tid='a'.repeat(32),job='b'.repeat(32)
  const view={task:{...task,id:tid,plan:{...task.plan,kind:'deploy_verify',gpu_ids:[0],serving:{context_length:512},workload:{input_lengths:[16],concurrency:[1]}},
    state:{status:'running',session_id:session,experiments:[{job_id:job,candidate_id:'c1',passed:true,cases:[]}],hypotheses:[],strategy:{mode:'single'},strategy_history:[]}},
    service_candidate:'c1',actions:[],candidates:[],events:[],budget:{used_tokens:0,requests:0}}
  for(const language of ['zh','en']){
    const service={service_id:'bound',members:[{task_id:tid,phase:'ready',role:'baseline'}],policy:{},
      release:{state:'rolled_back',percent:0,reason:'quality_sample_shortfall,ttft_sample_shortfall'},metrics:{sample_count:1},
      rollback_recovery:{revision:3,status:'observed',route_switch_ms:50,routed_at:1000,recovery_ms:275,
        trigger:'quality_rate',first_baseline_reply:{request_id:'recovered'},candidate_task_id:'c',
        inflight:[{task_id:'c',request_id:'at-cutover',status:'cancelled',quality_passed:null}]},
      alerts:[{kind:'stream_interrupted',request_id:'one',occurrences:1}]}
    let respond
    const ui=receiptFixture({selected:session,locale:{getSnapshot:()=>({active:language})},handler:async(method,payload)=>{
      if(method==='catalog')return {assets:{ready:true},tasks:[view]}
      if(method==='view')return view
      if(method==='optimization-inspect')return {task_id:tid,experiments:[]}
      assert.equal(method,'serving-view');assert.equal(payload.session_id,session)
      if(payload.request_id)return new Promise(resolve=>{respond=receipt=>resolve({service_id:'bound',receipt})})
      return payload.service_id?service:{services:[service]}
    }})
    const body=ui.mount(ui.main());await settleUi()
    const child=(parent,name)=>ui.mount(nodes(parent.render()).find(n=>n.type?.name===name))
    const ops=child(child(body,'Task'),'DeploymentOperations')
    ops.tree().props.onToggle({currentTarget:{open:true}});await settleUi()
    const control=child(ops,'ServiceControlPanel')
    assert.ok(text(control.render()).includes(language==='zh'?'质量对照样本不足 / 首 token 样本不足':'Insufficient referenced quality samples / Insufficient first-token samples'))
    const panel=child(control,'ServingObservation')
    const click=label=>nodes(panel.render()).find(n=>n.type==='button'&&text(n)===label).props.onClick()
    const setQuery=value=>nodes(panel.render()).find(n=>n.type==='input').props.onChange({target:{value}})
    const lookup=language==='zh'?'查询请求回执':'Look up request'
    const tr=key=>language==='zh'?key:english[key]
    assert.ok(text(panel.render()).includes(tr('触发至回复完成（含等待业务请求）')+' 275 ms'))
    assert.ok(text(panel.render()).includes(tr('切回时的在途请求')+' · 1'))
    assert.ok(text(panel.render()).includes(tr('已取消')))
    const recovery=click('recovered');await settleUi()
    assert.equal(ui.requests.at(-1).payload.request_id,'recovered')
    respond({request_id:'recovered',service_id:'bound',status:'succeeded',quality_passed:true})
    await recovery
    assert.ok(text(panel.render()).includes(tr('参考答案核对通过')))
    const old=click('one');await settleUi();setQuery('two')
    const finishOld=respond
    const fresh=click(lookup);await settleUi()
    respond({request_id:'two',service_id:'bound',status:'succeeded',quality_passed:false,
      generation_protocol:{max_tokens:8,requested_max_tokens:96,stop_count:2,enable_thinking:false},
      deployment:{machine_id:'node-two',candidate_id:'c2',allocated_gpu_ids:[3]}})
    await fresh;finishOld({request_id:'one',service_id:'bound',status:'failed'});await old
    assert.match(text(panel.render()),/node-two.*GPU 3/)
    assert.ok(text(panel.render()).includes(tr('输出与参考答案不符')))
    assert.ok(text(panel.render()).includes(tr('生成请求的输出 token 上限')+' 8 · '+tr('原申请上限')+' 96 · '+tr('停止词数量')+' 2 · '+tr('思考已关闭')))
    assert.ok(nodes(panel.render()).some(n=>n.type==='details'&&n.children[0]?.type==='summary'&&text(n.children[0])===tr('查看原始请求回执')&&!n.props.open))
    for(const [id,quality,label] of [['passed',true,'参考答案核对通过'],['unchecked',null,'没有参考答案核对结果'],['legacy',undefined,'没有参考答案核对结果']]){
      setQuery(id);const checking=click(lookup);await settleUi()
      respond({service_id:'bound',request_id:id,status:'succeeded',...(quality===undefined?{}:{quality_passed:quality})});await checking
      assert.ok(text(panel.render()).includes(tr(label)))
      assert.ok(!text(panel.render()).includes(tr('生成请求的输出 token 上限')))
    }
    setQuery('absent');const missing=click(lookup);await settleUi();respond(null);await missing
    assert.ok(!text(panel.render()).includes('node-two'))
    assert.ok(text(panel.render()).includes(language==='zh'?'未找到这条请求的回执。':'No receipt was found for this request.'))
    setQuery('third');const wrong=click(lookup);await settleUi();respond({request_id:'other',service_id:'bound'});await wrong
    assert.ok(nodes(panel.render()).some(n=>n.props.role==='alert'))
  }
})

test('a mixed-session PD service exposes only current-task requests while the deployment keeps its optimization and owned service controls',async()=>{
 const session='own',tid='a'.repeat(32),other='b'.repeat(32)
 const view={task:{...task,id:tid,plan:{...task.plan,kind:'deploy_verify',gpu_ids:[0],serving:{context_length:512},workload:{input_lengths:[16],concurrency:[1]}},
  state:{status:'running',session_id:session,deadline_epoch:Date.now()/1000+300,experiments:[],hypotheses:[],strategy:{mode:'single'},strategy_history:[]}},
  actions:[],candidates:[],events:[],budget:{used_tokens:0,requests:0}}
 for(const language of ['zh','en']){
  const tr=k=>language==='zh'?k:english[k]
  let denied=false,wrong=false
  const scoped=sid=>({service_id:sid,members:[{task_id:tid,role:'baseline',phase:'ready'}],revision:3,metrics:{sample_count:4},alerts:[]})
  const ui=receiptFixture({selected:session,locale:{getSnapshot:()=>({active:language})},handler:async(method,args)=>{
   if(method==='catalog')return {assets:{ready:true},tasks:[view]}
   if(method==='view')return view
   assert.equal(args.session_id,session)
   if(method==='optimization-inspect')return {task_id:tid,experiments:[{experiment_id:'mine',factor:'max_running_requests',value:4,status:'prepared'}]}
   assert.equal(method,'serving-view')
   if(args.request_id){
    assert.equal(args.task_id,tid);assert.equal(args.service_id,'mixed')
    return {services:[{service_id:'mixed',receipt:args.request_id==='unassigned'?null:{service_id:'mixed',request_id:args.request_id,
      task_id:wrong?other:tid,status:'succeeded',deployment:{machine_id:wrong?'private-node':'own-node',candidate_id:'c1'}}}]}
   }
   if(args.task_id){assert.equal(args.task_id,tid);return {services:[scoped('mixed'),scoped('owned')]}}
   if(args.service_id==='mixed'&&denied)throw new Error('Select the owning Pilot task Session')
   return {...scoped(args.service_id),policy:{},release:{},members:[...scoped(args.service_id).members,{task_id:other,role:'canary',phase:'ready'}]}
  }})
  const body=ui.mount(ui.main());await settleUi()
  const child=(parent,name)=>ui.mount(nodes(parent.render()).find(n=>n.type?.name===name))
  const ops=child(child(body,'Task'),'DeploymentOperations')
  ops.tree().props.onToggle({currentTarget:{open:true}});await settleUi()
  const groups=()=>nodes(ops.render()).filter(n=>n.type?.name==='ServiceControlPanel').map(n=>n.props.service.service_id)
  assert.deepEqual(groups(),['mixed','owned'])
  denied=true;await nodes(ops.render()).find(n=>n.type==='button'&&text(n)===tr('刷新状态')).props.onClick()
  assert.deepEqual(groups(),['owned'])
  assert.ok(nodes(ops.render()).some(n=>n.type==='button'&&text(n)===tr('推进原实验')))
  const summary=child(ops,'TaskServiceSummary')
  assert.ok(text(summary.render()).includes(tr('此处显示当前任务的副本和请求。')))
  assert.ok(!text(summary.render()).includes(other));assert.ok(!nodes(summary.render()).some(n=>n.type==='button'||n.type?.name==='OnlineRequest'))
  const observation=child(summary,'ServingObservation')
  async function lookup(id){
   nodes(observation.render()).find(n=>n.type==='input').props.onChange({target:{value:id}})
   await nodes(observation.render()).find(n=>n.type==='button').props.onClick()
  }
  await lookup('assigned');assert.ok(text(observation.render()).includes('own-node'))
  wrong=true;await lookup('other');assert.ok(text(observation.render()).includes(tr('回执与当前操作不符')))
  assert.ok(!text(observation.render()).includes('private-node'))
  await lookup('unassigned');assert.ok(text(observation.render()).includes(tr('未找到这条请求的回执。')))
 }
})

test('source deployment can review its captured service trace and bind the selected operator build',async()=>{
  const session='source-root',tid='a'.repeat(32),job='b'.repeat(32),build='c'.repeat(32)
  const view={task:{...task,id:tid,plan:{...task.plan,kind:'deploy_verify',gpu_ids:[0],serving:{context_length:512},
    engine_source_profile:'source',workload:{input_lengths:[16],concurrency:[1],operator_profile:true}},
    state:{status:'running',session_id:session,experiments:[{candidate_id:'c1',job_id:job,passed:true,cases:[],operator_profile:{status:'captured'}}],
      hypotheses:[],strategy:{mode:'single'},strategy_history:[]}},
    service_candidate:'c1',actions:[],candidates:[],events:[],budget:{used_tokens:0,requests:0}}
  const ui=receiptFixture({selected:session,handler:async(method,payload)=>{
    if(method==='catalog')return {assets:{ready:true},tasks:[view]}
    if(method==='view')return view
    if(method==='serving-view')return {services:[]}
    assert.equal(method,'optimization-inspect')
    if(!payload.profile_job_id)return {task_id:tid,experiments:[]}
    assert.deepEqual([payload.session_id,payload.task_id,payload.profile_job_id,payload.operator_build_task_id],[session,tid,job,build])
    return {task_id:tid,job_id:job,status:'verified_service_profile',operator:{task_id:build},request_id:'profile-sample'}
  }})
  const body=ui.mount(ui.main());await settleUi()
  const taskPanel=ui.mount(nodes(body.render()).find(n=>n.type?.name==='Task'))
  const ops=ui.mount(nodes(taskPanel.render()).find(n=>n.type?.name==='DeploymentOperations'))
  ops.tree().props.onToggle({currentTarget:{open:true}});await settleUi()
  const factors=nodes(ops.render()).find(n=>n.type==='label'&&n.children[0]==='待验证因素').children[1]
  assert.deepEqual(nodes(factors).filter(n=>n.type==='option').map(n=>n.props.value),['operator_build'])
  const sample=ui.mount(nodes(ops.render()).find(n=>n.type?.name==='ServiceProfileEvidence'))
  nodes(sample.render()).find(n=>n.type==='input').props.onChange({target:{value:build}})
  await nodes(sample.render()).find(n=>n.type==='button').props.onClick()
  assert.match(text(sample.render()),/profile-sample/)
})
test('only the original idle-paused experiment can advance and only its matching acceptance can finish',async()=>{
 for(const language of ['zh','en']){
  const session='owner-root',tid='a'.repeat(32),experiment='b'.repeat(32),finalJob='c'.repeat(32)
  const row={experiment_id:experiment,factor:'chunked_prefill_size',value:256,status:'prepared',jobs:{}}
  const last={candidate_id:'c1',job_id:finalJob,passed:true,gates:{identity:true},cases:[]}
  const state={status:'paused',session_id:session,experiments:[last],hypotheses:[],strategy:{mode:'single'},strategy_history:[]}
  const view={task:{...task,id:tid,plan:{...task.plan,kind:'deploy_verify',gpu_ids:[0],serving:{context_length:512},workload:{input_lengths:[16],concurrency:[1]}},state},
   owner_optimization_ready:true,actions:[],service_candidate:'c1',current_acceptance:{passed:true,job_id:finalJob},candidates:[],events:[],budget:{used_tokens:0,requests:0}}
  const ui=receiptFixture({selected:session,locale:{getSnapshot:()=>({active:language})},handler:async(method,args)=>{
   if(method==='catalog')return {assets:{ready:true},tasks:[view]}
   if(method==='view')return view
   if(method==='optimization-inspect')return {task_id:tid,experiments:[row]}
   if(method==='serving-view')return {services:[]}
   assert.equal(args.session_id,session);assert.equal(args.experiment_id,experiment)
   if(method==='optimization-advance')assert.equal(args.task_id,tid)
   return {}
  }})
  const body=ui.mount(ui.main());await settleUi()
  const panel=ui.mount(nodes(body.render()).find(n=>n.type?.name==='Task'))
  const ops=ui.mount(nodes(panel.render()).find(n=>n.type?.name==='DeploymentOperations'))
  ops.tree().props.onToggle({currentTarget:{open:true}});await settleUi()
  const button=k=>nodes(ops.render()).find(n=>n.type==='button'&&text(n)===(language==='en'?english[k]:k))
  assert.ok(button('推进原实验').props.disabled)
  row.owner_idle_recovery=true;view.owner_optimization_ready=false
  assert.ok(button('推进原实验').props.disabled)
  view.owner_optimization_ready=true
  assert.equal(Boolean(button('推进原实验').props.disabled),false)
  await button('推进原实验').props.onClick()
  state.status='running';state.execution_mode='manual';state.owner_optimization_id='other'
  assert.ok(!button('交回智能体执行'))
  state.owner_optimization_id=experiment;row.status='accepted';row.jobs.confirm=finalJob
  assert.ok(button('交回智能体执行')&&button('确认当前验收并交付'))
  view.current_acceptance.job_id='stale'
  assert.ok(!button('确认当前验收并交付'))
  view.current_acceptance.job_id=finalJob
  row.status='restoration_failed';assert.ok(!button('确认当前验收并交付'))
  row.status='restored';row.jobs.rollback_test=finalJob
  state.active_job='pending';assert.ok(!button('交回智能体执行')&&!button('确认当前验收并交付'))
  state.active_job=null
  const finish=button('确认当前验收并交付').props.onClick
  await Promise.all([finish(),finish()])
  await button('交回智能体执行').props.onClick()
  assert.deepEqual(ui.requests.filter(r=>['optimization-advance','engine-agent','engine-finish'].includes(r.method)).map(r=>r.method),['optimization-advance','engine-finish','engine-agent'])
 }
})

test('an explicit service verification follows the selected receipt and discards stale answers',async()=>{
  for(const language of ['zh','en']){
    const session='selected-root',candidate='c1',job='test-job',launch='launch-job'
    const receipt={verification:'recorded',current:false,job_id:job,launch_job_id:launch,observed_at:1800000000,passed:true}
    const last={candidate_id:candidate,job_id:job,passed:true,gates:{identity:true},cases:[]}
    const view={task:{...task,plan:{...task.plan,kind:'deploy_verify',gpu_ids:[0],serving:{context_length:512},workload:{input_lengths:[16],concurrency:[1]}},
      state:{status:'paused',session_id:session,experiments:[last],hypotheses:[],strategy:{mode:'single'},strategy_history:[]}},
      actions:[],service_candidate:candidate,current_acceptance:receipt,candidates:[],events:[],budget:{used_tokens:0,requests:0}}
    let respond
    const ui=receiptFixture({selected:session,locale:{getSnapshot:()=>({active:language})},handler:async(method,payload)=>{
      if(method==='catalog')return {assets:{ready:true},tasks:[view]}
      assert.equal(method,'view')
      if(!payload.verify_service)return view
      assert.equal(payload.session_id,session)
      return new Promise(done=>{respond=done})
    }})
    const body=ui.mount(ui.main());await settleUi()
    const element=nodes(body.render()).find(n=>n.type?.name==='Task')
    const panel=ui.mount(element),button=()=>nodes(panel.render()).find(n=>n.type==='button'&&text(n)===(language==='zh'?'核验当前实例':'Verify running instance'))
    const times=()=>nodes(panel.render()).filter(n=>n.type==='time').map(n=>n.props.dateTime)
    const proof={...receipt,verification:'verified',current:true,verified_at:1800000010}
    const initial=times()
    assert.equal(initial.length,1)
    const first=button().props.onClick()
    await button().props.onClick()
    assert.equal(ui.requests.filter(r=>r.payload.verify_service===true).length,1)
    respond({...view,current_acceptance:proof});await first
    assert.deepEqual(times(),[...initial,new Date(proof.verified_at*1000).toISOString()])
    for(const changed of [{current:false},{current:'false'},{job_id:'another'},{launch_job_id:'another'},{verified_at:null}]){
      const retry=button().props.onClick();assert.deepEqual(times(),initial)
      respond({...view,current_acceptance:{...proof,...changed}});await retry
      assert.ok(nodes(panel.render()).some(n=>n.props.role==='alert'));assert.deepEqual(times(),initial)
    }
    for(const changed of [{service_candidate:'another'}, {task:{...view.task,id:'another'}},
      {task:{...view.task,state:{...view.task.state,session_id:'another'}}}]){
      const retry=button().props.onClick()
      respond({...view,...changed,current_acceptance:proof});await retry
      assert.ok(nodes(panel.render()).some(n=>n.props.role==='alert'));assert.deepEqual(times(),initial)
    }
    const late=button().props.onClick()
    view.current_acceptance={...receipt,launch_job_id:'restarted'}
    panel.render()
    respond({...view,current_acceptance:proof});await late
    assert.deepEqual(times(),initial)
    const stopped=button().props.onClick()
    view.service_candidate=null;view.current_acceptance={current:false}
    panel.render();respond({...view,service_candidate:candidate,current_acceptance:proof});await stopped
    assert.equal(button(),undefined);assert.deepEqual(times(),[])
  }
})

test('cross-task deployment comparisons use selected original jobs and discard stale reports',async()=>{
  const id=letter=>letter.repeat(32)
  for(const language of ['zh','en']){
    const session='selected-root'
    const deployment=(name,job,extra={})=>({task:{id:name,plan:{title:name,kind:'deploy_verify',gpu_ids:[0],serving:{context_length:512},workload:{input_lengths:[16],concurrency:[1]},...extra},
      state:{status:'completed',session_id:session,experiments:[{job_id:id(job),candidate_id:name+'-candidate',passed:true,cases:[]}],hypotheses:[],strategy:{mode:'single'},strategy_history:[]}},
      actions:[],candidates:[],events:[],budget:{used_tokens:0,requests:0}})
    const view=deployment('current','c'),baseline=deployment('baseline','a'),alternative=deployment('alternative','b')
    view.actions=['start','resume','edit','test-current-service','report']
    view.engine_source={manual_mutation:true};view.service_launch_job_id='launch';view.service_candidate='current-candidate'
    const tasks=[view,baseline,alternative, deployment('source','d',{engine_source_profile:'build'}), deployment('child','e',{target_task_id:'parent'}),deployment('repair','f',{kind:'diagnose_repair'})]
    baseline.task.state.experiments.push({job_id:id('0'),candidate_id:'rollback',rollback:{retested:true}},{candidate_id:'legacy'})
    const pending=[]
    const ui=receiptFixture({selected:session,locale:{getSnapshot:()=>({active:language})},handler:async(method,payload)=>{
      if(method==='catalog')return {assets:{ready:false,models:[],images:[]},tasks}
      if(method==='view')return view
      assert.equal(method,'compare-deployments')
      assert.deepEqual(Object.keys(payload).sort(),['baseline_job_id','candidate_job_id'])
      return new Promise(resolve=>pending.push(resolve))
    }})
    const body=ui.mount(ui.main());await settleUi()
    const page=nodes(body.render())
    assert.ok(page.some(n=>n.props.className==='infra-task-record'))
    assert.ok(!page.some(n=>n.type==='button'&&text(n)===(language==='zh'?'手动填写方案':'Manually fill in the plan')))
    const taskUi=ui.mount(page.find(n=>n.type?.name==='Task'))
    const controls=nodes(taskUi.render()).filter(n=>n.type==='button').map(text)
    assert.ok(controls.includes(language==='zh'?'下载验收报告':'Download acceptance report'))
    for(const label of ['开始任务','继续任务','验收当前服务','编辑方案','Start task','continue task','Test current service','Edit plan'])assert.ok(!controls.includes(label))
    assert.equal(nodes(taskUi.tree()).find(n=>n.type?.name==='EnginePanel').props.canDeploy,false)
    const element=nodes(taskUi.render()).find(n=>n.type?.name==='DeploymentComparison'),panel=ui.mount(element)
    const find=type=>nodes(panel.render()).find(n=>n.type===type)
    const choose=name=>{find('select').props.onChange({target:{value:id(name)}});panel.render()}
    const expectNoMetrics=()=>assert.equal(nodes(panel.render()).filter(n=>n.type==='table').length,0)
    const call=()=>find('button').props.onClick()
    assert.equal(find('button').props.disabled,true)
    assert.deepEqual(nodes(panel.render()).filter(n=>n.type==='option').map(n=>n.props.value),['',id('a'),id('b')])
    choose('a');for(const tick of ui.timers)tick();await settleUi()
    assert.equal(pending.length,0)
    const first=call();await call();assert.equal(pending.length,1)
    assert.equal(ui.requests.at(-1).payload.candidate_job_id,id('c'))
    const side=(job,task)=>({job_id:id(job),task_id:task,candidate_id:task+'-candidate',tp_size:1,gpu_count:1})
    const measurements={successful:4,attempted:4,gpu_count:1,ttft_p95_ms:102.21,latency_p95_ms:721.9,output_tokens_per_second:38.57,gpu_seconds_per_success:1.14}
    const report={status:'paired_observation',rank_execution_verified:false,baseline:side('a','baseline'),candidate:{...side('c','current'),tp_size:2,gpu_count:2},
      cases:[{input_length:462,expected_output_tokens:48,concurrency:1,baseline:measurements,candidate:{...measurements,gpu_count:2,gpu_seconds_per_success:2.67}}]}
    choose('b');pending.shift()(report);await first
    expectNoMetrics()
    const wrong=call();pending.shift()(report);await wrong
    assert.ok(nodes(panel.render()).some(n=>n.props.role==='alert'));expectNoMetrics()
    choose('a');const wrongTask=call();pending.shift()({...report,candidate:{...report.candidate,task_id:'different'}});await wrongTask
    assert.ok(nodes(panel.render()).some(n=>n.props.role==='alert'));expectNoMetrics()
    const accepted=call();pending.shift()(report);await accepted
    const table=find('table'), tableText=text(table)
    for(const value of ['4 / 4','102.21','721.9','38.57','1.14','2.67','462 / 48'])assert.ok(tableText.includes(value))
    assert.match(text(panel.render()),language==='zh'?/同负载实测对照/:/Paired workload measurements/)
    assert.match(text(panel.render()),language==='zh'?/正式测量批次的分配卡时/:/during the measured batch/)
    assert.match(text(panel.render()),language==='zh'?/各 TP rank 的独立执行仍待核验/:/each TP rank still needs verification/)
    const incomplete=call();pending.shift()({status:'not_comparable',reason:'workload_mismatch',side:'baseline',baseline:{job_id:id('a')},candidate:{job_id:id('c')},cases:[]});await incomplete
    assert.match(text(panel.render()),language==='zh'?/负载组或逐请求输入与冻结方案不符/:/per-request inputs differ from the frozen plan/);expectNoMetrics()
    const switched=call()
    element.props.task=alternative.task;element.props.candidate=alternative.task.state.experiments[0];panel.render()
    pending.shift()(report);await switched
    assert.ok(!nodes(panel.render()).some(n=>n.props.role==='alert'));expectNoMetrics()
    element.props.task=view.task;element.props.candidate=view.task.state.experiments[0];panel.render()
    const vanished=call();element.props.tasks=[view];panel.render()
    pending.shift()(report);await vanished
    assert.equal(find('button'),undefined);expectNoMetrics()
    view.task.plan.engine_source_profile='custom-source'
    assert.equal(nodes(taskUi.render()).find(n=>n.type?.name==='DeploymentComparison'),undefined)
  }
})

test('paused deployment tests submit the current candidate and launch from the task in either language',async()=>{
  const action='test-current-service',launch='a'.repeat(32)
  for(const [locale,label] of [['zh','验收当前服务'],['en','Test current service']]){
    let stale=false
    const view={task:{...task,plan:{...task.plan,kind:'deploy_verify',gpu_ids:[0],serving:{context_length:512},workload:{input_lengths:[16],concurrency:[1]}},
      state:{status:'paused',experiments:[],hypotheses:[],strategy:{mode:'single'},strategy_history:[]}},
      actions:[action],service_candidate:'current',service_launch_job_id:launch,candidates:[],events:[],budget:{used_tokens:1000,requests:1}}
    const ui=receiptFixture({selected:'original-root',locale:{getSnapshot:()=>({active:locale})},handler:async(method,payload)=>{
      if(method==='catalog')return {assets:{ready:true},tasks:[view]}
      if(method==='view')return view
      assert.equal(method,action)
      assert.deepEqual({...payload},{session_id:'original-root',candidate_id:'current',launch_job_id:launch})
      if(stale)throw new Error('Current service differs from the reviewed launch')
      return {job_id:'verified-job'}
    }})
    const body=ui.mount(ui.main());await settleUi()
    const panel=ui.mount(nodes(body.render()).find(n=>n.type?.name==='Task'))
    const button=()=>nodes(panel.render()).find(n=>n.type==='button'&&text(n)===label)
    assert.ok(button())
    await button().props.onClick()
    assert.deepEqual(ui.requests.map(r=>r.method).filter(m=>!['catalog','view'].includes(m)),[action])
    stale=true;await button().props.onClick()
    assert.match(text(nodes(body.render()).find(n=>n.props.role==='alert')),locale==='zh'?/当前服务与已审阅的启动作业不符/:/Current service differs from the reviewed launch/)
    view.service_launch_job_id=null;assert.equal(button(),undefined)
    view.service_launch_job_id=launch;view.actions=[];view.task.state.active_job='verified-job'
    assert.equal(button(),undefined)
    assert.match(text(panel.render()),locale==='zh'?/对话已暂停，可在本任务中查看当前作业/:/The conversation is paused/)
  }
})

test('the bilingual baseline button submits only the selected session and task revision',async()=>{
  const action='launch-reviewed-baseline'
  for(const [locale,label] of [['zh','启动已审批基线'],['en','Launch approved baseline']]){
    const view={task:{...task,revision:4,plan:{...task.plan,kind:'deploy_verify',gpu_ids:[0],serving:{context_length:512},workload:{input_lengths:[16],concurrency:[1]}},
      state:{status:'draft',experiments:[],hypotheses:[],strategy:{mode:'single'},strategy_history:[]}},
      actions:[action],candidates:[],events:[],budget:{used_tokens:0}}
    const ui=receiptFixture({selected:'original-root',locale:{getSnapshot:()=>({active:locale})},handler:async(method,payload)=>{
      if(method==='catalog')return {assets:{ready:true},tasks:[view]}
      if(method==='view')return view
      assert.equal(method,action)
      assert.deepEqual({...payload},{session_id:'original-root',request_id:'baseline-'+view.task.id+'-4',expected_revision:4})
      return {job_id:'original'}
    }})
    const body=ui.mount(ui.main());await settleUi()
    const panel=ui.mount(nodes(body.render()).find(n=>n.type?.name==='Task'))
    const button=()=>nodes(panel.render()).find(n=>n.type==='button'&&text(n)===label)
    await button().props.onClick()
    assert.deepEqual(ui.requests.map(r=>r.method).filter(m=>!['catalog','view'].includes(m)),[action])
    view.actions=[];assert.equal(button(),undefined)
  }
})

async function mountEngineView({ current = false, tampered = false, measurements = {}, ttft_slo_ms = null, language='zh', events=[] } = {}) {
  const last = { candidate_id: 'c1', passed: true, gates: { identity: true, quality: true, test_complete: true, performance: true }, cases: [], ...measurements }
  const view = { task: { ...task, plan: { ...task.plan, kind: 'deploy_verify', machine_id: 'server', gpu_ids: [7],serving:{context_length:4096},workload:{input_lengths:[128],concurrency:[1],requests_per_case:2,max_new_tokens:24} },
    state: { status: 'running', execution_mode: 'manual', active_job: null, experiments: [last], hypotheses: [], repairs: 0,
      strategy: { mode: 'single', reason: 'fixture' }, strategy_history: [] } }, candidates: [], actions: [], events,
    budget: { max_tokens: 1000, used_tokens: 0, requests: 0 }, authority: { valid: true }, service_candidate: 'c1',
    current_acceptance: { current }, engine_source: { profile: 'fixture', prepared: true, file_count: 3, manual_mutation: true,
      candidates: [{ candidate_id: 'c1', build: tampered ? 'unverified' : 'passed', changed_files: [], active: true,
        source_digest: 'source', decision: 'allowed-once', ...(tampered ? { error: 'Installed artifact changed' } : {}) }] } }
  view.task.plan.ttft_slo_ms=ttft_slo_ms
  const ui = receiptFixture({ selected: 'engine-root', locale:{getSnapshot:()=>({active:language})}, handler: async method => method === 'view' ? view : { assets: { ready: true }, tasks: [view] } })
  const body = ui.mount(ui.main()); await settleUi()
  const taskUi = ui.mount(nodes(body.render()).find(n => n.type?.name === 'Task'))
  const engineUi = ui.mount(nodes(taskUi.tree()).find(n => n.type?.name === 'EnginePanel'))
  return { ui, taskUi, engineUi }
}

test('performance target is unconfigured without SLO and old missing metrics never crash',async()=>{
  const sample={input_length:128,concurrency:1,attempted:4,successful:3,ttft_p95_ms:20,output_tokens_per_second:null}
  const noTarget=await mountEngineView({current:true,measurements:{cases:[sample]}})
  assert.match(text(noTarget.taskUi.tree()),/性能目标 · 未设置（仅报告测量）/)
  assert.doesNotMatch(text(noTarget.taskUi.tree()),/性能目标 · 通过/)
  assert.match(text(noTarget.taskUi.tree()),/TPOT估算 P95/)
  const target=await mountEngineView({current:true,ttft_slo_ms:100})
  assert.match(text(target.taskUi.tree()),/性能目标 · 通过/)
})

test('trace evidence failures show the observed stage and bound in both languages',async()=>{
  for(const [language,expected] of [['zh','解析采样文件 · 事件数超过上限'],['en','Parse profile · Event count exceeds the limit']]){
    const operator_profile={status:'trace_unverified',diagnostic:{stage:'parse',code:'event_limit',limit:100000}}
    const {taskUi}=await mountEngineView({language,measurements:{operator_profile}})
    assert.ok(text(taskUi.tree()).includes(expected+' (100000)'))
    operator_profile.retained_files=[{file:'rank-00.json.gz',bytes:120,sha256:'a'.repeat(64)}]
    const archived=await mountEngineView({language,measurements:{operator_profile}})
    assert.ok(text(archived.taskUi.tree()).includes(language==='en'?'Compressed files with verified digests':'原作业保留了已核对摘要的压缩文件'))
  }
})

test('an interrupted profile shows completed request counts without marking the job accepted',async()=>{
  const pair=n=>({successful:n,attempted:4})
  for(const [language,label] of [['zh','采样中断前的请求记录（验收未完成）'],['en','Requests before profiling was interrupted (acceptance incomplete)']]){
    const result={passed:false,failure_layer:'operator_profile',diagnostic:{stage:'stop',code:'control_unconfirmed'},
      pre_profile_counts:{quality:pair(2),warmup:pair(3),measured:pair(0)}}
    const events=[{kind:'job_settled',seq:1,data:{action:'test',status:'unknown',evidence:'jobs/example/result.json',result}}]
    const {taskUi}=await mountEngineView({language,events})
    assert.ok(text(taskUi.tree()).includes(label))
    assert.match(text(taskUi.tree()),/2\/4.*3\/4.*0\/4/)
    result.pre_profile_counts.measured=pair(5)
    const invalid=await mountEngineView({language,events})
    assert.ok(!text(invalid.taskUi.tree()).includes(label))
  }
})

test('token count mismatches preserve phase denominators and suppress zero-success token throughput',async()=>{
  const mismatch={input_tokens:464,output_tokens:46,requests:2}
  const c={input_length:464,expected_output_tokens:48,concurrency:1,attempted:4,successful:0,warmup_attempted:2,
    output_tokens_per_second:0,requests_per_second:0,token_count_mismatches:{warmup:[mismatch],measured:[{...mismatch,requests:4}]}}
  for(const language of ['zh','en']){
    const {taskUi}=await mountEngineView({language,measurements:{cases:[c]}})
    const tree=taskUi.tree()
    const tables=nodes(tree).filter(n=>n.type==='table')
    const mismatches=tables.find(t=>text(t).includes(language==='zh'?'请求 token 数与方案不符':'Request token counts differ'))
    const rows=nodes(mismatches).filter(n=>n.type==='tr').slice(1).map(text)
    assert.deepEqual(rows,[(language==='zh'?'预热请求':'Warm-up requests')+' 1 464 48 464 46 2 / 2',
      (language==='zh'?'正式请求':'Measured requests')+' 1 464 48 464 46 4 / 4'])
    const metrics=tables.find(t=>text(t).includes('E2E P95(ms)'))
    const values=nodes(metrics).filter(n=>n.type==='td').map(text)
    assert.deepEqual(values.slice(-2),['0.0',language==='zh'?'缺测':'Not measured'])
  }
  const {taskUi}=await mountEngineView({measurements:{cases:[{...c,warmup_attempted:undefined,token_count_mismatches:undefined}]}})
  assert.match(text(taskUi.tree()),/缺测/);assert.doesNotMatch(text(taskUi.tree()),/请求 token 数与方案不符/)
})

test('matrix fields accept Chinese commas and submit current values without relying on blur',async()=>{
  const assets={ready:true,machines:[{id:'server',allowed_gpu_ids:[7]}],models:[{id:'qwen'}],images:[{id:'sglang',engine:'sglang'}]}
  const ui=receiptFixture({handler:async()=>({assets,tasks:[]})})
  const body=ui.mount(ui.main());await settleUi();body.render()
  nodes(body.tree()).find(n=>n.type==='button'&&text(n)==='手动填写方案').props.onClick()
  const element=nodes(body.render()).find(n=>n.type?.name==='Editor')
  let saved,validity=''
  const editor=ui.mount({...element,props:{...element.props,onSave:plan=>{saved=plan}}})
  const kind=nodes(editor.tree()).find(n=>n.type==='label'&&n.children[0]==='业务类型')
  assert.ok(kind&&!nodes(kind).some(n=>n.props.value==='capacity_calibration'))
  const field=()=>nodes(nodes(editor.tree()).find(n=>n.type==='label'&&text(n).startsWith('输入 token 长度'))).find(n=>n.type==='input')
  field().props.onChange({target:{value:'128，256',setCustomValidity:v=>{validity=v}}})
  editor.render()
  assert.equal(validity,'')
  editor.tree().props.onSubmit({preventDefault(){}})
  assert.deepEqual(Array.from(saved.workload.input_lengths),[128,256])
  field().props.onChange({target:{value:'128,',setCustomValidity:v=>{validity=v}}})
  assert.match(validity,/不重复整数/)
  editor.render()
  assert.equal(field().props.value,'128,')
})

async function mountNewEditor(assets,language='zh',initial,resourceReview=false) {
  const ui=receiptFixture({locale:{getSnapshot:()=>({active:language})},handler:async()=>({assets:{...assets,ready:true},tasks:[]})})
  const body=ui.mount(ui.main())
  await settleUi()
  nodes(body.render()).find(n=>n.type==='button'&&text(n)===(language==='zh'?'手动填写方案':'Manually fill in the plan')).props.onClick()
  const element=nodes(body.render()).find(n=>n.type?.name==='Editor')
  const saved=[]
  const editor=ui.mount({...element,props:{...element.props,initial,resourceReview,onSave:plan=>saved.push(plan)}})
  const field=(label,type='select')=>nodes(nodes(editor.tree()).find(n=>n.type==='label'&&n.children[0]===label)).find(n=>n.type===type)
  const change=(label,value)=>{field(label).props.onChange({target:{value}});editor.render()}
  const submit=()=>editor.tree().props.onSubmit({preventDefault(){}})
  return {editor,field,change,saved,submit}
}

test('deployment editor enforces the selected machine limit and reserves higher fractions for resource proposals',async()=>{
  const assets={machines:[{id:'host',transport:'local',allowed_gpu_ids:[0],max_deployment_memory_fraction:.85},
    {id:'limited',transport:'local',allowed_gpu_ids:[1],max_deployment_memory_fraction:.12}],
    models:[{id:'m'}],images:[{id:'image',engine:'sglang'}]}
  for(const resourceReview of [false,true]){
    const {editor,field,change,saved,submit}=await mountNewEditor(assets,'zh',undefined,resourceReview)
    const memory=()=>field('静态显存比例','input')
    assert.equal(memory().props.max,resourceReview?.85:.6)
    memory().props.onChange({target:{value:'.8'}});editor.render();submit()
    assert.equal(saved.length,Number(resourceReview))
    if(!resourceReview)assert.ok(text(editor.tree()).includes('提高单机部署显存比例需要独立资源审批'))
    change('目标机器','limited')
    assert.equal(memory().props.max,.12);assert.equal(memory().props.value,.12)
    memory().props.onChange({target:{value:'.13'}});editor.render();submit()
    assert.ok(text(editor.tree()).includes('单机部署显存比例超过节点所有者上限'))
    assert.equal(saved.length,Number(resourceReview))
    memory().props.onChange({target:{value:'.12'}});editor.render();submit()
    assert.equal(saved.at(-1).machine_id,'limited');assert.equal(saved.at(-1).serving.mem_fraction_static,.12)
  }
})

test('the reviewed vLLM TP layout exposes its prefill budget and clears it when changing engines',async()=>{
  const image={id:'vllm',engine:'vllm',platform:'cuda',environment:{packages:{vllm:'0.10.2'},cli_checks:{vllm_server_help:true},
    cli_diagnostics:{vllm_server_help:{status:'ok',available_flags:['--enable-chunked-prefill','--max-num-batched-tokens','--max-num-seqs','--worker-cls']}}}}
  const assets={machines:[{id:'host',transport:'local',allowed_gpu_ids:[0,1]}],models:[{id:'model'}],images:[image,{id:'sglang',engine:'sglang'}]}
  const {editor,field,change,saved,submit}=await mountNewEditor(assets)
  const parallel=()=>nodes(editor.tree()).find(n=>n.type?.name==='ParallelFields')
  const label='vLLM 分块预填充每步 token 预算'
  assert.ok(!field(label,'input'))
  parallel().props.change({tensor_parallel_size:2});editor.render()
  field(label,'input').props.onChange({target:{value:'512'}});editor.render();submit()
  assert.equal(saved.at(-1).serving.prefill_token_budget,512)
  parallel().props.change({tensor_parallel_size:2,decode_context_parallel_size:2});editor.render();submit()
  assert.ok(!field(label,'input')&&!('prefill_token_budget' in saved.at(-1).serving))
  parallel().props.change({tensor_parallel_size:2});editor.render()
  field(label,'input').props.onChange({target:{value:'2048'}});editor.render()
  change('Docker引擎镜像','sglang');submit()
  assert.ok(!field(label,'input')&&!('prefill_token_budget' in saved.at(-1).serving))
})

test('quality cases survive editing, preserve exact Unicode answers and require a complete input pair',async()=>{
  const assets={machines:[{id:'fixture',transport:'local',allowed_gpu_ids:[0]}],models:[{id:'model'}],images:[{id:'engine',engine:'sglang'}]}
  for(const language of ['zh','en']){
    const [question,answer,add,remove]=language==='en'?['Workload question','Expected full response','Add acceptance case','Remove case']
      :['业务问题','期望的完整回复','添加验收样本','移除样本']
    const {editor,field,saved,submit}=await mountNewEditor(assets,language)
    const set=(label,value)=>{field(label,'textarea').props.onChange({target:{value}});editor.render()}
    const button=(view,label)=>nodes(view.tree()).find(n=>n.type==='button'&&text(n)===label)
    const prompt='请输出部署标签',reference=' 模型😀\n'
    set(question,prompt)
    submit()
    assert.equal(saved.length,0)
    assert.ok(button(editor,add).props.disabled)
    set(answer,'😀'.repeat(2048))
    assert.equal(Boolean(button(editor,add).props.disabled),false)
    set(answer,'😀'.repeat(2049))
    assert.ok(button(editor,add).props.disabled)
    submit()
    assert.equal(saved.length,0)
    set(answer,reference)
    const pending=button(editor,add).props.onClick()
    await Promise.all([pending,button(editor,add).props.onClick()])
    editor.render()
    submit()
    const frozen=saved[0]
    assert.deepEqual(Array.from(frozen.workload.quality_cases,row=>({...row})),[
      {prompt,expected_sha256:createHash('sha256').update(reference,'utf8').digest('hex')},
    ])
    assert.equal(field(answer,'textarea').props.value,'')
    set(question,prompt)
    set(answer,'other')
    assert.ok(button(editor,add).props.disabled)
    submit()
    assert.equal(saved.length,1)
    const reopened=await mountNewEditor(assets,language,frozen)
    assert.ok(text(reopened.editor.tree()).includes(prompt))
    button(reopened.editor,remove).props.onClick()
    reopened.editor.render()
    reopened.submit()
    assert.ok(!('quality_cases' in reopened.saved[0].workload))
    assert.equal(frozen.workload.quality_cases.length,1)
  }
})

test('deployment editor can set and clear the optional JIT compile jobs in either language',async()=>{
  const assets={machines:[{id:'fixture',transport:'local',allowed_gpu_ids:[0]}],models:[{id:'model'}],images:[{id:'engine',engine:'sglang'}]}
  for(const language of ['zh','en']){
    const {editor,field,saved,submit}=await mountNewEditor(assets,language)
    const label=language==='zh'?'JIT 编译并发（1–4，可留空）':'JIT compile jobs (1–4, optional)'
    const control=()=>field(label,'input')
    const input=control().props
    assert.deepEqual([input.type,input.min,input.max,input.step,input.value],['number',1,4,1,''])
    assert.ok(!input.required)
    for(const value of ['1','4','']){
      control().props.onChange({target:{value}});editor.render()
      assert.equal(control().props.value,value===''?'':Number(value))
      submit();assert.equal(saved.at(-1).serving.jit_compile_jobs,value===''?null:Number(value))
    }
  }
})

test('deployment editor selects supported node-local images and updates memory, attention and source profile on switches',async()=>{
  const machines=[{id:'unsupported',transport:'ssh'},{id:'host',transport:'local',allowed_gpu_ids:[1]},
    {id:'peer',transport:'ssh',allowed_gpu_ids:[4]},{id:'empty',transport:'ssh',allowed_gpu_ids:[2]}]
  const models=[{id:'qwen'},{id:'remote-model',server_id:'peer'},{id:'old-model',server_id:'unsupported'}]
  const images=[{id:'old',server_id:'unsupported',engine:'other'},{id:'shared',engine:'sglang',serving_defaults:{mem_fraction_static:.22}},
    {id:'process',server_id:'peer',backend:'process'},{id:'other-engine',server_id:'peer',engine:'other'},
    {id:'remote-first',server_id:'peer',engine:'sglang',stack_recipe:{attention_backends:['torch_native']},serving_defaults:{mem_fraction_static:.31}},
    {id:'shared',server_id:'peer',engine:'vllm',stack_recipe:{attention_backends:['flash_attn']},serving_defaults:{mem_fraction_static:.42}}]
  const {editor,field,change,saved,submit}=await mountNewEditor({machines,models,images,engine_source_profiles:[{id:'source',image_id:'shared',label:'Baseline',version:'1'}]})
  assert.equal(field('目标机器').props.value,'host')
  assert.equal(field('静态显存比例','input').props.value,.22)
  change('任务内引擎源码配方','source')
  const profile=nodes(editor.tree()).find(n=>n.type==='label'&&text(n).trim()==='独立采样服务算子热点')
  nodes(profile).find(n=>n.type==='input').props.onChange({target:{checked:true}})
  editor.render()
  change('目标机器','peer')
  assert.doesNotMatch(text(editor.tree()),/独立采样服务算子热点/)
  assert.equal(field('模型资产').props.value,'remote-model')
  assert.deepEqual(nodes(field('Docker引擎镜像')).filter(n=>n.type==='option').map(n=>n.props.value),['remote-first','shared'])
  assert.equal(field('静态显存比例','input').props.value,.31)
  assert.equal(field('注意力后端').props.value,'torch_native')
  change('Docker引擎镜像','shared')
  assert.equal(field('GPU显存利用率','input').props.value,.42)
  assert.deepEqual(nodes(field('注意力后端')).filter(n=>n.type==='option').map(n=>n.props.value),['flash_attn'])
  assert.doesNotMatch(text(editor.tree()),/任务内引擎源码配方/)
  submit()
  assert.equal(saved[0].serving.attention_backend,'flash_attn')
  assert.equal(saved[0].engine_source_profile,null)
  assert.equal(saved[0].workload.operator_profile,false)
  assert.deepEqual(Array.from(saved[0].gpu_ids),[4])
  change('目标机器','unsupported')
  assert.equal(field('Docker引擎镜像').props.value,'')
  assert.match(text(editor.tree()),/此节点尚无可选的推理镜像/)
  change('目标机器','empty')
  assert.equal(field('模型资产').props.value,'')
  assert.match(text(editor.tree()),/此节点尚无已核验的模型/)
  submit()
  assert.equal(saved.length,1)
})

test('remote service profiling follows the verified SGLang capability when switching images',async()=>{
  const sources=[{id:'source',image_id:'checked',label:'Baseline',version:'1'}]
  const assets={machines:[{id:'peer',transport:'ssh',allowed_gpu_ids:[2],service_profile_supported:true},{id:'old',transport:'ssh',allowed_gpu_ids:[2]}],
    models:[{id:'weights',server_id:'peer'},{id:'weights-old',server_id:'old'}],engine_source_profiles:sources,
    images:[{id:'checked',engine:'sglang',server_id:'peer'},{id:'other',engine:'vllm',server_id:'peer'},{id:'checked',engine:'sglang',server_id:'old'}]}
  for(const language of ['zh','en']){
    const {editor,change,submit,saved}=await mountNewEditor(assets,language)
    const tr=k=>language==='zh'?k:english[k]
    const profile=()=>nodes(editor.tree()).find(n=>n.type==='label'&&text(n).trim()===tr('独立采样服务算子热点'))
    for(const unsupported of ['other','old']){
      change(tr('目标机器'),'peer');change(tr('Docker引擎镜像'),'checked')
      assert.ok(!text(editor.tree()).includes(tr('任务内引擎源码配方')))
      nodes(profile()).find(n=>n.type==='input').props.onChange({target:{checked:true}});editor.render()
      submit();assert.equal(saved.at(-1).workload.operator_profile,true)
      change(tr(unsupported==='old'?'目标机器':'Docker引擎镜像'),unsupported)
      assert.equal(profile(),undefined);submit();assert.equal(saved.at(-1).workload.operator_profile,false)
    }
  }
})

test('a node operator profile only attaches to its registered image and requires service profiling',async()=>{
  const profile={id:'node-source',backend:'sglang-node-module',server_id:'peer',image_id:'image',version:'1',label:'Layer'}
  const assets={machines:[{id:'peer',transport:'ssh',allowed_gpu_ids:[0],service_profile_supported:true,operator_module_supported:true}],
    models:[{id:'model',server_id:'peer'}],images:[{id:'image',engine:'sglang',server_id:'peer',environment:{runtime_packages_sha256:'6'.repeat(64)}},
      {id:'other',engine:'sglang',server_id:'peer'}],engine_source_profiles:[profile,{...profile,id:'other-owner',server_id:'elsewhere'}]}
  const {editor,change,field,submit,saved}=await mountNewEditor(assets)
  const options=nodes(field('任务内引擎源码配方')).filter(n=>n.type==='option').map(n=>n.props.value)
  assert.deepEqual(options,['','node-source'])
  change('任务内引擎源码配方','node-source')
  const capture=nodes(editor.tree()).find(n=>n.type==='label'&&text(n).trim()==='独立采样服务算子热点')
  assert.equal(nodes(capture).find(n=>n.type==='input').props.disabled,true)
  submit();assert.equal(saved.at(-1).workload.operator_profile,true)
  change('Docker引擎镜像','other')
  submit();assert.equal(saved.at(-1).engine_source_profile,null)
})

test('SGLang KV page size uses an explicit one-token option, clears on vLLM, and follows the selected node',async()=>{
  const assets={machines:[{id:'local',transport:'local',allowed_gpu_ids:[0]},{id:'remote',transport:'ssh',allowed_gpu_ids:[0]}],
    models:[{id:'a'},{id:'b'},{id:'remote',server_id:'remote'}],
    images:[{id:'sglang'},{id:'vllm',engine:'vllm'},{id:'vllm',server_id:'remote',engine:'vllm'}]}
  for(const language of ['zh','en']){
    const {editor,field,change,saved,submit}=await mountNewEditor(assets,language)
    const translated=key=>language==='zh'?key:english[key]
    const label=translated('SGLang KV 缓存页大小')
    const running=()=>field(translated('最大在途请求数'),'input').props
    assert.equal(running().min,1);assert.equal(running().max,256);assert.equal(running().value,'')
    running().onChange({target:{value:'8'}});editor.render()
    submit();assert.equal(saved.at(-1).serving.max_running_requests,8)
    running().onChange({target:{value:''}});editor.render()
    submit();assert.ok(!Object.hasOwn(saved.at(-1).serving,'max_running_requests'))
    running().onChange({target:{value:'16'}});editor.render()
    assert.deepEqual(nodes(field(label)).filter(n=>n.type==='option').map(n=>[n.props.value,text(n)]),
      [['',translated('沿用镜像默认值')],['1','1 token']])
    assert.equal(field(label).props.value,'')
    submit();assert.ok(!Object.hasOwn(saved.at(-1).serving,'page_size'))
    change(label,'1');change(translated('模型资产'),'b')
    submit();assert.equal(saved.at(-1).serving.page_size,1)
    change(label,'');submit();assert.ok(!Object.hasOwn(saved.at(-1).serving,'page_size'))
    change(label,'1');change(translated('Docker引擎镜像'),'vllm')
    submit();assert.ok(!Object.hasOwn(saved.at(-1).serving,'page_size'));assert.ok(!text(editor.tree()).includes(label))
    assert.ok(!Object.hasOwn(saved.at(-1).serving,'max_running_requests'))
    change(translated('Docker引擎镜像'),'sglang');assert.equal(field(label).props.value,'')
    change(label,'1');change(translated('目标机器'),'remote')
    submit();assert.ok(!Object.hasOwn(saved.at(-1).serving,'page_size'));assert.ok(!text(editor.tree()).includes(label))
    change(translated('目标机器'),'local');assert.equal(field(label).props.value,'')
  }
})

test('an empty machine catalog cannot select legacy host assets or save a phantom machine',async()=>{
  const {editor,field,saved,submit}=await mountNewEditor({machines:[],models:[{id:'local-model'}],images:[{id:'local-image'}]})
  for(const label of ['目标机器','模型资产','Docker引擎镜像','注意力后端']){
    assert.equal(field(label).props.value,'')
    assert.equal(field(label).props.disabled,true)
  }
  const issue=nodes(editor.tree()).find(n=>n.props.role==='status').children[0]
  const english=JSON.parse(readFileSync(new URL('../harness/runtime/plugins/brand/en.json',import.meta.url),'utf8'))
  assert.match(issue,/登记目标机器/)
  assert.match(english[issue],/Register a target machine/)
  assert.equal(nodes(editor.tree()).find(n=>n.props.type==='submit').props.disabled,true)
  submit()
  assert.equal(saved.length,0)
})

test('resource approval initializes serving from the assessed machine and compatible image',async()=>{
  const assets={machines:[{id:'host',transport:'local',allowed_gpu_ids:[0]},{id:'peer',transport:'ssh',allowed_gpu_ids:[]}],
    models:[{id:'host-model'},{id:'peer-model',server_id:'peer'}],
    images:[{id:'shared',engine:'sglang'},{id:'other',server_id:'peer',engine:'sglang'},
      {id:'shared',server_id:'peer',engine:'vllm',stack_recipe:{attention_backends:['flash_attn']}}]}
  const servers=assets.machines.map(m=>({id:m.id,label:m.id,connection:{transport:m.transport},revision:1,
    enabled:true,executor_available:true,policy:{approvable_gpu_ids:[2],mode:'review'},
    observation:{identity:{},cpu:{},memory:{},gpus:[]}}))
  const assessment={server_id:'peer',suggested_gpu_ids:[2],suggested_serving:{mem_fraction_static:.391},
    requirements:{},engines:[{id:'other',compatible:false},{id:'shared',compatible:true}],
    limitations:[],recommendation_ready:true}
  const ui=receiptFixture({handler:async(method,args)=>{
    if(method==='catalog')return {assets:{...assets,ready:true},tasks:[]}
    if(method==='resource-catalog')return {servers,assets,proposals:[],audit:[]}
    assert.equal(method,'resource-assess')
    assert.equal(args.server_id,'peer');assert.equal(args.model_asset,'peer-model')
    return assessment
  }})
  const body=ui.mount(ui.main())
  const button=(tree,title)=>nodes(tree).find(n=>n.type==='button'&&text(n)===title)
  button(body.tree(),'服务器与权限').props.onClick()
  const page=ui.mount(nodes(body.render()).find(n=>n.type?.name==='Resources'))
  await settleUi();page.render();page.render()
  button(page.tree(),'peer').props.onClick();page.render();page.render()
  const selector=nodes(page.tree()).find(n=>n.type==='label'&&n.children[0]==='模型')
  assert.deepEqual(nodes(selector).filter(n=>n.type==='option').map(n=>n.props.value),['peer-model'])
  await button(page.tree(),'分析整机与适配方案').props.onClick();page.render()
  button(page.tree(),'制定资源审批方案').props.onClick()
  const entry=nodes(page.render()).find(n=>n.type?.name==='Editor')
  const editor=ui.mount(entry)
  assert.equal(entry.props.initial.image_asset,'shared')
  assert.equal(entry.props.initial.serving.attention_backend,'flash_attn')
  assert.equal(entry.props.initial.serving.mem_fraction_static,.391)
  const fraction=nodes(editor.tree()).find(n=>n.type==='label'&&n.children[0]==='GPU显存利用率')
  assert.equal(nodes(fraction).find(n=>n.type==='input').props.step,'any')
  const images=nodes(editor.tree()).find(n=>n.type==='label'&&n.children[0]==='Docker引擎镜像')
  assert.deepEqual(nodes(images).filter(n=>n.type==='option').map(n=>n.props.value),['shared'])
})

test('old acceptance after reloading the same candidate cannot show current gates or finish', async () => {
  const { taskUi, engineUi } = await mountEngineView({ current: false })
  assert.match(text(taskUi.tree()), /历史验收记录/)
  assert.doesNotMatch(text(engineUi.tree()), /确认当前验收并交付/)
  const accepted = await mountEngineView({ current: true })
  assert.match(text(accepted.taskUi.tree()), /独立验收/)
  assert.match(text(accepted.engineUi.tree()), /确认当前验收并交付/)
})

test('unverified artifact hides load and test actions while retaining source reads', async () => {
  const { engineUi } = await mountEngineView({ tampered: true })
  assert.match(text(engineUi.tree()), /Installed artifact changed/)
  assert.doesNotMatch(text(engineUi.tree()), /加载此制品|核对已加载制品|独立验收此制品/)
  assert.match(text(engineUi.tree()), /读取源码/)
})

test('task console selects its existing draft and shows the review contract without empty execution panels',async()=>{
  const view={task:{id:'draft',revision:1,plan:{title:'Qwen部署',goal:'部署并验收',kind:'deploy_verify',machine_id:'server',gpu_ids:[7],model_asset:'qwen',image_asset:'sglang',serving:{context_length:4096},workload:{input_lengths:[256],concurrency:[1],requests_per_case:2,max_new_tokens:24}},state:{status:'draft',session_id:'root',experiments:[],hypotheses:[],strategy:{mode:'single',reason:'no faults'},strategy_history:[]}},candidates:[],events:[],actions:['edit','start'],budget:{used_tokens:0,max_tokens:500000,requests:0}}
  const ui=receiptFixture({handler:async method=>method==='view'?view:{assets:{ready:true},tasks:[view],source_workbench:{available:false}}})
  const body=ui.mount(ui.main());await settleUi();body.render();await settleUi();const rendered=body.render()
  const taskUi=ui.mount(nodes(rendered).find(n=>n.type?.name==='Task'))
  assert.match(text(taskUi.tree()),/方案与执行范围/)
  assert.match(text(taskUi.tree()),/4096/)
  assert.doesNotMatch(text(taskUi.tree()),/部署候选|故障分析与原始证据|历史验收记录|执行进度与协作/)
  assert.doesNotMatch(text(rendered),/历史应用|领域评测|源码与构建|还没有任务方案/)
  assert.equal(ui.storage.get('pilot-infra-selected'),'root')
  assert.ok(ui.requests.every(r=>['catalog','view'].includes(r.method)))
})

test('initial resource load failure shows an error and retry recovers the catalog', async () => {
  let disconnected = true
  const ui = receiptFixture({ handler: async method => {
    if (method === 'resource-catalog') {
      if (disconnected) throw new Error('Connection unavailable')
      return { servers: [], assets: { models: [] }, proposals: [], audit: [] }
    }
    return { assets: { ready: false }, tasks: [] }
  } })
  const body = ui.mount(ui.main())
  nodes(body.tree()).find(n => n.type === 'button' && text(n) === '服务器与权限').props.onClick()
  const resources = ui.mount(nodes(body.render()).find(n => n.type?.name === 'Resources'))
  await settleUi(); resources.render()
  assert.match(text(resources.tree()), /资源读取失败：Connection unavailable/)
  assert.doesNotMatch(text(resources.tree()), /正在读取服务器与权限/)
  disconnected = false
  await nodes(resources.tree()).find(n => n.type === 'button' && text(n) === '重试读取资源').props.onClick()
  resources.render()
  assert.match(text(resources.tree()), /服务器资源与权限/)
  assert.doesNotMatch(text(resources.tree()), /Connection unavailable/)
})

test('resource page clears only deleted selection and retains valid proposal-only roots', async () => {
  for (const missing of [true, false]) {
    const ui = receiptFixture({ selected: 'old-root', handler: async method => {
      if (method === 'view') return { task: null }
      if (method === 'resource-catalog') return { servers: [], assets: { models: [] }, proposals: [], audit: [],
        ...(missing ? { session_selection: { session_id: 'old-root', status: 'missing' } } : {}) }
      return { assets: { ready: false }, tasks: [] }
    } })
    const body = ui.mount(ui.main())
    await settleUi()
    nodes(body.tree()).find(n => n.type === 'button' && text(n) === '服务器与权限').props.onClick()
    ui.mount(nodes(body.render()).find(n => n.type?.name === 'Resources'))
    await settleUi()
    const resource = nodes(body.render()).find(n => n.type?.name === 'Resources')
    assert.equal(resource.props.sessionId, missing ? null : 'old-root')
    assert.equal(ui.storage.get('pilot-infra-selected'), missing ? undefined : 'old-root')
  }
})

test('tool-only plan and revision retain their own receipt and open native task controls without execution', () => {
  const ui = receiptFixture(), revised = { ...task, revision: 2, plan: { ...task.plan, title: '修订后部署' } }
  const history = ui.replay([call(1), result(1, { task, requires_start: true }),
    call(2, 'pilot_infra_revise'), result(2, { task: revised, requires_start: true })])
  const old = ui.render(history.get('1')), latest = ui.render(history.get('2'))
  assert.match(text(old), /部署 Qwen3/)
  assert.doesNotMatch(text(old), /修订后部署/)
  assert.match(text(latest), /方案版本 2/)
  assert.match(text(latest), /保存方案不会执行/)
  assert.equal(ui.render(history.get('2'), 'running'), null)
  nodes(latest).find(node => node.type === 'button').props.onClick()
  assert.deepEqual(ui.opened, ['pilot-infra'])
})

test('failed, unmatched and unrelated results never produce a plan or successful completion', () => {
  const ui = receiptFixture(), success = { task, requires_start: true }
  for (const events of [[call(1), result(1, success, true)], [result(1, success)],
    [call(1, 'pilot_infra_status'), result(1, success)], [call(1), result(1, { task })],
    [call(1), result(2, success)], [call(1, 'pilot_infra_finish'), result(1, { task, passed: true })]]) {
    assert.equal(ui.render(ui.replay(events).get('1')), null)
  }
  const completed = { ...task, state: { status: 'completed', outcome: { passed: true, current_candidate: 'c2' } } }
  const receipt = ui.replay([call(3, 'pilot_infra_finish'), result(3, { task: completed, passed: true })]).get('3')
  assert.match(text(ui.render(receipt)), /独立验收通过/)
  assert.match(text(ui.render(receipt)), /验收候选：c2/)
  assert.doesNotMatch(text(ui.render(receipt)), /性能达标/)
})

test('workbench draft and restoration keep distinct receipts without claiming inference acceptance', () => {
  const ui = receiptFixture(), build = { id: 'build-a', plan: { title: 'MUSA 编译', goal: '隔离编译并清理' }, status: 'draft' }
  const draft = ui.replay([call(1, 'pilot_infra_workbench_plan'), result(1, { build_task: build, requires_start: true })]).get('1')
  assert.match(text(ui.render(draft)), /方案保存后需准备节点专属工作区/)
  nodes(ui.render(draft)).find(node => node.type === 'button').props.onClick()
  assert.deepEqual(ui.opened, ['pilot-infra-workbench'])
  const restored = ui.replay([call(2, 'pilot_infra_workbench_cleanup'), result(2, { ...build, status: 'restored', restored: true })]).get('2')
  assert.match(text(ui.render(restored)), /工作区已清理/)
  assert.doesNotMatch(text(ui.render(restored)), /独立验收通过/)
})

test('global new-chat button uses fresh root RPC, coalesces clicks and leaves other clicks alone', async () => {
  const ui = receiptFixture()
  let prevented = 0
  const event = { target: { closest: () => ({}) }, preventDefault: () => prevented++, stopImmediatePropagation() {} }
  ui.listeners.get('click')(event)
  ui.listeners.get('click')(event)
  for (let i = 0; i < 8; i++) await Promise.resolve()
  assert.equal(ui.requests.length, 1)
  assert.equal(ui.requests[0].method, 'new-session')
  assert.deepEqual(ui.opened, ['fresh-root'])
  ui.listeners.get('click')({ ...event, target: { closest: () => null } })
  assert.equal(prevented, 2)
})

test('new-chat interception follows the active native locale label', async () => {
  const locale={bind:namespace=>{assert.equal(namespace,'sidebar');return key=>{assert.equal(key,'session.new.label');return 'New session'}}}
  const ui=receiptFixture({locale})
  let observed
  ui.listeners.get('click')({target:{closest:selector=>{observed=selector;return {}}},preventDefault(){},stopImmediatePropagation(){}})
  await settleUi()
  assert.equal(observed,'button[aria-label="New session"]')
  assert.equal(ui.requests[0].method,'new-session')
})

test('new chat uses native mainView selection and cannot steal a later navigation',async()=>{
  let finish;const navigation=new AbortController(),ui=receiptFixture({selected:'current-root',navigation,handler:()=>new Promise(resolve=>finish=resolve)})
  ui.listeners.get('click')({target:{closest:()=>({})},preventDefault(){},stopImmediatePropagation(){}})
  assert.equal(ui.requests[0].payload.session_id,'current-root');navigation.abort();finish({sessionId:'fresh-in-old-workspace'})
  await settleUi();assert.deepEqual(ui.opened,[])
})

test('successful chat plan renames its native Session and ends the planning turn without launching work', async () => {
  let tool
  const renamed = [], operations = [], value = { task, requires_start: true }
  const ctx = { effect: fn => fn(), tools: { register: definition => { tool = definition } },
    sandboxPolicy: { resolve: () => ({ mode: 'workspace-write' }) }, pilotWorkspace: {
    rootId: () => 'root', ensure: async () => value,intent:()=>Intent.classify('帮我部署Qwen3'),
    request: async (operation) => { operations.push(operation); return value },
    rename: async (agent, title) => renamed.push({ sessionId: agent.id, title }),
  } }
  const code = readFileSync(new URL('../harness/runtime/plugins/workspace/index.mjs', import.meta.url), 'utf8')
    .replace(/^import .*$/gm, '').replaceAll('export ', '')
  vm.runInNewContext(code + '\nregisterTools(ctx, {role:"infra-lead",tools:[{name:"infra_plan"}]})', {
    ctx, Intent,Service: class {}, defineTool: value => value,
  })
  let ended = 0
  await tool.execute({}, { agent: { id: 'root' }, concludeTurn: () => ended++ })
  assert.equal(renamed[0].title, task.plan.title)
  assert.equal(renamed[0].sessionId, 'root')
  assert.deepEqual(operations, ['infra-tool'])
  assert.equal(ended, 1)
})

test('agent workbench runs require a writable session and host admission before submitting', async () => {
  const tools = new Map(), operations = []
  let mode='read-only',syncing=true
  const ctx = { effect: fn => fn(), tools: { register: definition => tools.set(definition.name, definition) },
    pilotHostSettings:{withResourceOperation:run=>{if(syncing)throw new Error('syncing');return run()}},
    sandboxPolicy: { resolve: () => ({ mode }) }, pilotWorkspace: {
      rootId: () => 'root', ensure: async () => ({}),intent:()=>Intent.classify('帮我部署Qwen3'),
      request: async operation => { operations.push(operation); return {} },
    } }
  const code = readFileSync(new URL('../harness/runtime/plugins/workspace/index.mjs', import.meta.url), 'utf8')
    .replace(/^import .*$/gm, '').replaceAll('export ', '')
  vm.runInNewContext(code + '\nregisterTools(ctx, {role:"infra-lead",tools:[{name:"infra_plan"},{name:"infra_resource_observe"},{name:"infra_workbench_run"}]})', {
    ctx, Intent,Service: class {}, defineTool: value => value,
  })
  await assert.rejects(() => tools.get('pilot_infra_plan').execute({}, { agent: { id: 'root' } }), /observation-only|read-only/i)
  assert.deepEqual(operations, [])
  await tools.get('pilot_infra_resource_observe').execute({}, { agent: { id: 'root' } })
  assert.deepEqual(operations, ['infra-tool'])
  const run=()=>tools.get('pilot_infra_workbench_run').execute({}, {agent:{id:'root'}})
  await assert.rejects(run,/observation-only/i)
  mode='workspace-write';await assert.rejects(run,/syncing/)
  assert.deepEqual(operations,['infra-tool'])
  syncing=false;await run();assert.deepEqual(operations,['infra-tool','infra-tool'])
})

test('resource approval shows the reviewed container PID limit and SGLang KV page size',async()=>{
  let tool,reason
  const review={id:'proposal',digest:'digest',server_id:'node',reason:'Review this deployment',limits:{cpu_cores:4},
    plan:{gpu_ids:[0,1],model_asset:'model',image_asset:'image',serving:{}}}
  const ctx={effect:fn=>fn(),tools:{register:definition=>{tool=definition}},sandboxPolicy:{resolve:()=>({mode:'workspace-write'})},
    approval:{request:async value=>{reason=value.displayReason;return 'allowed-once'}},pilotWorkspace:{rootId:()=>'root',ensure:async()=>({}),
      intent:()=>Intent.classify('帮我部署Qwen3'),request:async op=>op==='infra-tool'?review:{...review,decision:'allowed-once'}}}
  const code=readFileSync(new URL('../harness/runtime/plugins/workspace/index.mjs',import.meta.url),'utf8').replace(/^import .*$/gm,'').replaceAll('export ','')
  vm.runInNewContext(code+'\nregisterTools(ctx,{role:"infra-lead",tools:[{name:"infra_resource_request_approval"}]})',{ctx,Intent,Service:class {},defineTool:v=>v})
  const request=()=>tool.execute({}, {agent:{id:'root'},callId:'call',concludeTurn(){}})
  await request();assert.doesNotMatch(reason,/KV cache page size/);assert.match(reason,/Container PID limit: 512 \(default\)/)
  review.plan.serving.page_size=1;review.limits.pid_limit=768
  review.plan.serving.weight_load_mode='sequential'
  review.recommendation_evidence={calibration_failure:{job_id:'a'.repeat(32)}}
  await request();assert.match(reason,/SGLang KV cache page size: 1 token/);assert.match(reason,/Container PID limit: 768\n/)
  review.limits.pid_limit=512;await request();assert.match(reason,/Container PID limit: 512\n/)
  assert.match(reason,/SGLang weight loader: sequential/);assert.match(reason,/Weight-loader failure job: a{32}/)
})

test('asset approval shows the exact source to the Owner but redacts the model result', async () => {
  let tool,reason,ended=0,decision='allowed-once',guarded=false,approvals=0,submits=0
  const review={id:'review',digest:'digest',decision:null,scope:{asset:{asset_id:'asset',server_id:'node',revision:1,source:{kind:'existing',location:'/private-model'},max_bytes:1024},
    probe_model:{asset_id:'model-a',revision:3,architectures:['FixtureModel'],manifest_digest:'d'.repeat(64)},
    image_probe_limits:{gpu_count:1,exclusive_gpu_id:0,cpu_cores:2,memory_gib:4,duration_seconds:150,network:'none'}}}
  const decided={...review,decision:'allowed-once',job_id:'job',operation:{id:'job',asset_id:'asset',server_id:'node',status:'submitted',executor_snapshot:{server_snapshot:{connection:{host:'private-host'}}}}}
  const ctx={effect:fn=>fn(),tools:{register:definition=>{tool=definition}},sandboxPolicy:{resolve:()=>({mode:'workspace-write'})},
    pilotHostSettings:{withResourceOperation:async(run,options)=>{assert.equal(options.waitForSync,true);guarded=true;try{return await run()}finally{guarded=false}}},
    approval:{request:async request=>{assert.equal(guarded,false);approvals++;reason=request.displayReason;return decision}},
    pilotWorkspace:{rootId:()=> 'root',ensure:async()=>({}),intent:()=>Intent.classify('帮我部署Qwen3'),
      request:async(op,id,role,args)=>{
        if(op==='infra-tool')return review
        assert.equal(op,'infra-asset-native-decision');assert.equal(role,'native-approval');assert.equal(id,'root')
        assert.deepEqual({...args},{review_id:'review',expected_digest:'digest',decision})
        assert.equal(guarded,decision==='allowed-once');submits++
        return decision==='allowed-once'?decided:{...review,decision}
      }}}
  const code=readFileSync(new URL('../harness/runtime/plugins/workspace/index.mjs',import.meta.url),'utf8').replace(/^import .*$/gm,'').replaceAll('export ','')
  vm.runInNewContext(code+'\nregisterTools(ctx,{role:"infra-lead",tools:[{name:"infra_asset_request_prepare"}]})',{ctx,Intent,Service:class {},defineTool:value=>value})
  const run=()=>tool.execute({}, {agent:{id:'root'},callId:'call',concludeTurn:()=>ended++})
  const result=await run()
  assert.match(reason,/private-model/);assert.equal(result.decision,'allowed-once');assert.equal(result.job_id,'job');assert.equal(ended,1)
  assert.match(reason,/network none \/ exclusive GPU 0/)
  assert.match(reason,/Model class check: model-a \/ revision 3 \/ FixtureModel \/ manifest SHA256 d{64}/)
  assert.doesNotMatch(JSON.stringify(result),/private-model|private-host|executor_snapshot|FixtureModel/)
  for(decision of ['rejected','cancelled','unavailable'])assert.equal((await run()).decision,decision)
  review.decision='cancelled';assert.equal((await run()).decision,'cancelled')
  assert.equal(approvals,4);assert.equal(submits,4);assert.equal(ended,1)
})


test('an idle parent with a running expert cannot accept manual source or permission changes', async () => {
  const root={id:'root',status:'idle',session:{}}, child={id:'expert',status:'running'},calls=[]
  const rpc=rpcFixture(async(op)=>{calls.push(op);return {}},{
    sessionController:{resolveAgent:async()=>({agent:root})},
    sandboxPolicy:{resolve:()=>({mode:'workspace-write'})},agentPresets:{composedPreset:()=> 'infra-lead'},
    subagents:{listChildren:async()=>[{id:'expert'}]},agents:{get:()=>child},permissionPresets:{set:()=>calls.push('permission-set')},
  })
  assert.equal((await rpc('engine-source-patch','root',{path:'sglang/srt/a.py'})).ok,false)
  assert.equal((await rpc('resource-session-permission','root',{mode:'observe'})).ok,false)
  assert.deepEqual(calls,[])
  assert.equal((await rpc('engine-source-read','root',{path:'sglang/srt/a.py'})).ok,true)
  child.status='idle'
  assert.equal((await rpc('resource-session-permission','root',{mode:'observe'})).ok,true)
})
