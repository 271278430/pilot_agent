import test from 'node:test'
import assert from 'node:assert/strict'
import {mkdtempSync,mkdirSync,readFileSync,rmSync,symlinkSync,writeFileSync} from 'node:fs'
import {join} from 'node:path'
import {fileURLToPath} from 'node:url'
import {Context} from '../harness/runtime/node_modules/@deepseek-ai/cordis/lib/index.js'
import * as Plugin from '../harness/runtime/plugins/host-settings/index.mjs'
import * as C from '../harness/runtime/plugins/host-settings/config.mjs'
import * as InfraDomain from '../harness/runtime/plugins/infra-domain/index.mjs'
import {PilotWorkspace} from '../harness/runtime/plugins/workspace/index.mjs'
import {resolveChildAgentOptions} from '../harness/runtime/node_modules/@deepseek-ai/dsh-subagent/lib/index.js'
const privateRoot=fileURLToPath(new URL('../.local/',import.meta.url))
const model=(extra={})=>({model_id:'scripted',base_url:'https://fixture.invalid/v1',context_window:32768,max_output_tokens:6000,auth_required:true,...extra})
async function fixture({infra=false}={}){
 mkdirSync(privateRoot,{recursive:true})
 const root=mkdtempSync(join(privateRoot,'host-settings-test-'));mkdirSync(join(root,'runs/harness-inbox'),{recursive:true})
 const ctx=new Context(),routes=new Map(),keys=new Map([['REPOPILOT_API_KEY','fixture-secret-2']]);let selection=C.selection(model()),providers={apps:C.profile({...model(),credential_ref:'REPOPILOT_API_KEY'})},revision=1,idle=true,fail=false
 const actor={id:'root',status:'idle',model:{current:()=>actor.selected,select:s=>actor.selected=s},selected:selection}
 await ctx.plugin({apply(c){
  c.provide('connection',{rpc:{handle:(path,fn)=>{routes.set(path,fn);return()=>routes.delete(path)}}})
  c.provide('pilotWorkspace',{request:async()=>({idle})})
  c.provide('settings',{describe:()=>[{ns:'llm-pi-ai',value:{providers},revision}],mutate:async(_n,ops,r)=>{if(r!==undefined)assert.equal(r,revision);assert.equal(ops.length,1);assert.equal(ops[0].op,'set');assert.deepEqual(ops[0].path,['providers']);providers=ops[0].value;revision++}})
  c.provide('credentials',{config:{path:join(root,'.local/.credentials.yaml')},describe:async ref=>({configured:keys.has(ref)}),resolve:async ref=>({value:keys.get(ref)}),set:async(ref,key)=>{keys.set(ref,key)}})
  c.provide('llm',{resolveCallConfig:async()=>{if(fail)throw new Error('fixture failure')}})
  c.provide('agents',{list:()=>[actor]});c.provide('agentPresets',{});c.provide('sessionController',{})
  if(infra)for(const name of ['workspaceRegistry','subagents','permissionPresets','sandboxPolicy'])c.provide(name,{})
  c.provide('agentDefaultModel',{currentSelection:()=>selection,saveSelection:async s=>{selection=s}})
 }})
 await ctx.plugin(Plugin,{root})
 if(infra)await ctx.plugin(InfraDomain)
 const rpc=path=>(op,p={},principal='owner')=>routes.get(path)(op,p,undefined,{principal:{kind:principal}})
 return {root,ctx,actor,keys,clearProfiles:()=>{providers={}},call:rpc('/pilot-host-settings-api'),infra:rpc('/pilot-infra-api'),idle:v=>idle=v,fail:v=>fail=v,close:async()=>{await ctx.fiber.dispose();rmSync(root,{recursive:true})}}
}
test('Owner resource operations share the settings barrier in both orders and keep unconfirmed receipts fenced',async()=>{
 const f=await fixture({infra:true})
 try{
  const sync=()=>f.call('sync',{expected_revision:0}),calls=[]
  const original=f.ctx.pilotWorkspace.request
  let pending,entered,lost=false
  f.ctx.pilotWorkspace.request=async(op,id,role,args)=>{
   calls.push(op);assert.equal(role,'owner')
   if(op===pending?.op){entered.resolve();await pending.release.promise}
   if(op==='settings-preflight')return original(op,id,role,args)
   if(op==='infra-distributed-view')return {id:args.task_id}
   if(op==='infra-workbench-catalog')return {tasks:[{id:'build'}]}
   if(op==='infra-asset-prepare'&&lost){f.idle(false);throw new Error('lost receipt')}
   return {}
  }
  const actions=[['resource-executor',{enabled:true}],['resource-executor',{enabled:false}],['asset-executor-cleanup',{}],['asset-prepare',{}],
   ['distributed-start',{task_id:'deployment'}],['distributed-probe-site-lane',{task_id:'deployment'}],['network-run',{task_id:'network'}],
   ['workbench-prepare',{task_id:'build'}],['workbench-run',{task_id:'build'}]]
  for(const [op,args] of actions){
   pending={op:'infra-'+op,release:Promise.withResolvers()};entered=Promise.withResolvers()
   const running=f.infra(op,args)
   await entered.promise
   assert.match((await sync()).error.message,/尚未确认/)
   pending.release.resolve();assert.equal((await running).ok,true)
  }
  pending={op:'settings-preflight',release:Promise.withResolvers()};entered=Promise.withResolvers()
  const syncing=sync();await entered.promise
  const count=calls.length
  for(const [op,args] of actions){
   assert.equal((await f.infra(op,args,'agent')).error.code,'pilot/forbidden')
   assert.match((await f.infra(op,args)).error.message,/配置正在同步/)
  }
  assert.deepEqual(calls.slice(count),['infra-network-view','infra-workbench-catalog','infra-workbench-catalog'])
  for(const op of ['asset-executor-check','asset-catalog','asset-refresh','asset-reconcile','asset-cancel','network-cleanup','distributed-recover','workbench-cleanup','workbench-recover'])assert.equal((await f.infra(op)).ok,true)
  pending.release.resolve();assert.equal((await syncing).ok,true)

  lost=true;pending=null
  assert.match((await f.infra('asset-prepare')).error.message,/lost receipt/)
  assert.equal(f.ctx.pilotHostSettings.resourceOperations,0)
  assert.match((await sync()).error.message,/尚未确认/)
  assert.equal(calls.at(-1),'settings-preflight')
  f.idle(true);assert.equal((await sync()).ok,true)
 }finally{await f.close()}
})
test('an approved asset submission survives a concurrent settings sync and is executed once after settlement',async()=>{
 const f=await fixture()
 try{
  const settings=f.ctx.pilotHostSettings
  for(const idle of [true,false]){
   const started=Promise.withResolvers(),finish=Promise.withResolvers(),calls=[]
   f.ctx.pilotWorkspace.request=async()=>{started.resolve();await finish.promise;return {idle}}
   const syncing=f.call('sync',{expected_revision:0});await started.promise
   const approved=settings.withResourceOperation(()=>calls.push('submit'),{waitForSync:true})
   assert.equal(settings.resourceOperations,0);assert.deepEqual(calls,[])
   finish.resolve();assert.equal((await syncing).ok,idle)
   await approved;assert.deepEqual(calls,['submit']);assert.equal(settings.resourceOperations,0)
  }
 }finally{await f.close()}
})
test('saved parameters and key remain unapplied until idle native sync; failures restore profile and selection',async()=>{
 const f=await fixture();try{
  let r=await f.call('view');assert.equal(r.ok,true);assert.equal(r.value.desired.model.key_configured,true)
  assert.equal((await f.call('save',{section:'model',model:model({model_id:'new-model',api_key:'fixture-secret-2-1'}),expected_revision:0})).ok,true)
  assert.equal(f.actor.model.current().model,'scripted');assert.equal(C.stored(f.root).applied.model.model_id,'scripted')
  assert.doesNotMatch(readFileSync(C.pathOf(f.root),'utf8'),/fixture-secret-2-1|fixture-secret-2/)
  assert.equal((await f.call('save',{section:'workspace',workspace_root:f.root,expected_revision:0})).ok,false)
  f.actor.status='running';assert.equal((await f.call('sync',{expected_revision:1})).ok,false);f.actor.status='idle'
  f.idle(false);assert.equal((await f.call('sync',{expected_revision:1})).ok,false);f.idle(true)
  f.fail(true);r=await f.call('sync',{expected_revision:1});assert.equal(r.ok,false);assert.equal(f.actor.model.current().model,'scripted');assert.equal(C.stored(f.root).applied_revision,0)
  f.fail(false);r=await f.call('sync',{expected_revision:1});assert.equal(r.ok,true);assert.equal(r.value.pending,false);assert.equal(f.actor.model.current().model,'new-model')
  assert.equal(r.value.compaction_restart_required,true)
  const path=join(f.root,'new-root');r=await f.call('save',{section:'workspace',workspace_root:path,create_missing:true,expected_revision:1});assert(r.ok);assert.notEqual(C.appliedRoot(f.root),path)
  r=await f.call('sync',{expected_revision:2});assert(r.ok);assert.equal(C.appliedRoot(f.root),path)
  const inbox=await PilotWorkspace.prototype.newInbox.call({inboxPath:()=>path,ctx:{workspaceRegistry:{create:async folder=>({path:folder})}}},'manual-task')
  assert(inbox.path.startsWith(path));assert.notEqual(inbox.path,path)
  assert.equal((await f.call('save',{section:'model',model:model({auth_required:false}),expected_revision:2})).ok,true)
  assert.equal((await f.call('sync',{expected_revision:3})).ok,true);assert.equal(C.stored(f.root).applied.model.credential_ref,C.NOAUTH_REF)
 }finally{await f.close()}
})

test('probe never exposes provider bodies, forwards redirects or uses saved Key at an unconfirmed new URL',async()=>{
 const f=await fixture(),original=globalThis.fetch;try{
  let requests=[];globalThis.fetch=async(url,options)=>{requests.push({url,options});return new Response('fixture-secret-2',{status:302,headers:{location:'https://other.invalid'}})}
  let r=await f.call('test-model',{model:model({base_url:'https://new.invalid/v1'})});assert.equal(r.ok,false);assert.equal(requests.length,0)
  r=await f.call('test-model',{model:model()});assert(r.ok);assert.equal(r.value.passed,false);assert.equal(requests[0].options.redirect,'manual');assert.doesNotMatch(JSON.stringify(r),/fixture-secret-2/)
  globalThis.fetch=async()=>new Response(JSON.stringify({choices:[{message:{content:'fixture-secret-2'}}],usage:{prompt_tokens:10,completion_tokens:1}}))
  r=await f.call('test-model',{model:model()});assert.equal(r.value.passed,true);assert.equal(r.value.usage.output_tokens,1);assert.doesNotMatch(JSON.stringify(r),/fixture-secret-2/)
  globalThis.fetch=async()=>new Response('x'.repeat(65537));r=await f.call('test-model',{model:model()});assert.equal(r.value.passed,false)
  globalThis.fetch=async()=>{throw new Error('fixture-secret-2')};r=await f.call('test-model',{model:model()});assert.equal(r.value.passed,false);assert.doesNotMatch(JSON.stringify(r),/fixture-secret-2/)
  assert.equal(C.stored(f.root),null)
 }finally{globalThis.fetch=original;await f.close()}
})

test('multiple routes retain independent credentials, Session choice and explicit default',async()=>{
 const f=await fixture();try{
  let v=(await f.call('save',{section:'model',add_new:true,model:model({display_name:'视觉',vision:true,reasoning:'off',api_key:'fixture-secret-3'}),expected_revision:0})).value
  const vision=v.desired.models[1];assert.equal(v.desired.models.length,2);assert.notEqual(vision.provider,'apps')
  assert.equal((await f.call('sync',{expected_revision:1})).ok,true)
  f.actor.model.select({provider:vision.provider,model:'scripted',reasoningEffort:'off'})
  await f.ctx.agentDefaultModel.saveSelection(f.actor.model.current())
  assert.equal(f.ctx.agentDefaultModel.currentSelection().provider,'apps')
  await f.ctx.parallel('agent/created',{agent:f.actor})
  assert.equal(f.actor.model.current().provider,vision.provider)
  v=(await f.call('save',{section:'default-model',config_id:vision.config_id,expected_revision:1})).value
  assert.equal((await f.call('sync',{expected_revision:2})).ok,true)
  assert.equal(f.ctx.agentDefaultModel.currentSelection().provider,vision.provider)
  await f.call('save',{section:'default-model',config_id:'apps',expected_revision:2});assert.equal((await f.call('sync',{expected_revision:3})).ok,true)
  assert.equal(f.actor.model.current().provider,vision.provider)
  await f.call('save',{section:'remove-model',config_id:vision.config_id,expected_revision:3})
  assert.equal((await f.call('sync',{expected_revision:4})).ok,false)
  f.actor.model.select(C.selection(C.stored(f.root).applied.models[0]));assert.equal((await f.call('sync',{expected_revision:4})).ok,true)
  assert.doesNotMatch(readFileSync(C.pathOf(f.root),'utf8'),/fixture-secret-3|fixture-secret-2/)
 }finally{await f.close()}
})

test('a provider probe requires visible answer text in the selected protocol',async()=>{
 const f=await fixture(),original=globalThis.fetch
 try{
  for(const [protocol,bodies] of [
   ['openai-completions',[
    [{choices:[{message:{content:'  ',reasoning_content:'private reasoning'}}]},false],
    [{choices:[{message:{content:null,reasoning_content:'private reasoning'}}]},false],
    [{choices:[{message:{content:'OK',reasoning_content:'private reasoning'}}]},true],
   ]],
   ['anthropic-messages',[
    [{content:[{type:'thinking',thinking:'private reasoning'},{type:'text',text:'  '}]},false],
    [{content:[{type:'text',text:''},{type:'text',text:'OK'}]},true],
   ]],
  ]){
   const view=(await f.call('view')).value
   const provider={id:'apps',display_name:'Fixture',base_url:'https://fixture.invalid/v1',auth_required:true,confirm_saved_key:true,protocol}
   const saved=await f.call('save',{section:'provider',provider,expected_revision:view.revision})
   assert(saved.ok)
   for(const [body,expected] of bodies){
    globalThis.fetch=async()=>Response.json(body)
    const result=(await f.call('test-model',{provider_id:'apps',model:model()})).value
    assert.equal(result.http_status,200)
    assert.equal(result.passed,expected)
    if(!expected)assert.equal(result.error_category,'empty-answer')
    assert.doesNotMatch(JSON.stringify(result),/private reasoning/)
   }
  }
 }finally{globalThis.fetch=original;await f.close()}
})

test('legacy migration preserves Key references and has no silent vision assumption',async()=>{
 const f=await fixture();try{
  const m={...model(),credential_ref:'REPOPILOT_API_KEY',credential_file:join(f.root,'.local/.credentials.yaml')}
  const value={version:1,revision:3,applied_revision:3,desired:{workspace_root:join(f.root,'runs/harness-inbox'),model:m},applied:{workspace_root:join(f.root,'runs/harness-inbox'),model:m}}
  mkdirSync(join(f.root,'.local'),{recursive:true})
  writeFileSync(C.pathOf(f.root),JSON.stringify(value));const v=C.stored(f.root)
  assert.equal(v.version,2);assert.equal(v.applied.models[0].credential_ref,'REPOPILOT_API_KEY');assert.equal(v.applied.model.vision,false)
  assert.equal(JSON.parse(readFileSync(C.pathOf(f.root))).version,1)
 }finally{await f.close()}
})

test('one provider shares its connection across models while preserving applied sessions and secrets',async()=>{
 const f=await fixture();try{
  let r=await f.call('save',{section:'provider',add_new:true,provider:{display_name:'Fixture provider',base_url:'https://models.fixture.invalid/v1',auth_required:true,api_key:'fixture-provider-secret'},expected_revision:0})
  assert(r.ok);const provider=r.value.desired.providers.find(p=>p.display_name==='Fixture provider');assert(provider.key_configured);assert.deepEqual(provider.model_ids,[])
  for(const [index,id] of ['alpha','beta'].entries()){
   r=await f.call('save',{section:'model',provider_id:provider.id,add_new:true,model:model({model_id:id,display_name:id,api_key:''}),expected_revision:1+index})
   assert(r.ok)
  }
  let stored=C.stored(f.root),group=stored.desired.provider_groups.find(p=>p.id===provider.id),members=stored.desired.models.filter(m=>group.model_ids.includes(m.config_id))
  assert.equal(members.length,2);assert(members.every(m=>m.credential_ref===group.credential_ref&&m.base_url===group.base_url))
  assert.doesNotMatch(readFileSync(C.pathOf(f.root),'utf8'),/fixture-provider-secret/)
  assert.equal((await f.call('sync',{expected_revision:3})).ok,true)
  assert.equal(f.actor.model.current().provider,'apps')
  const changed={id:provider.id,display_name:'Fixture provider',base_url:'https://other.fixture.invalid/v1',auth_required:true,api_key:''}
  assert.equal((await f.call('save',{section:'provider',provider:changed,expected_revision:3})).ok,false)
  r=await f.call('save',{section:'provider',provider:{...changed,confirm_saved_key:true},expected_revision:3});assert(r.ok)
  stored=C.stored(f.root);group=stored.desired.provider_groups.find(p=>p.id===provider.id)
  members=stored.desired.models.filter(m=>group.model_ids.includes(m.config_id))
  assert(members.every(m=>m.base_url===changed.base_url));assert(stored.applied.models.filter(m=>group.model_ids.includes(m.config_id)).every(m=>m.base_url!==changed.base_url))
  assert.equal((await f.call('save',{section:'default-model',config_id:members[0].config_id,expected_revision:4})).ok,true)
  assert.equal((await f.call('save',{section:'remove-provider',provider_id:provider.id,expected_revision:5})).ok,false)
 }finally{await f.close()}
})

test('provider discovery and model probe use the saved shared key without following redirects or exposing bodies',async()=>{
 const f=await fixture(),original=globalThis.fetch;try{
  let v=(await f.call('save',{section:'provider',add_new:true,provider:{display_name:'Shared',base_url:'https://fixture.invalid/v1',auth_required:true,api_key:'fixture-shared-secret'},expected_revision:0})).value
  const id=v.desired.providers.find(p=>p.display_name==='Shared').id;let requests=[]
  globalThis.fetch=async(url,options)=>{requests.push({url,options});return new Response(JSON.stringify({data:[{id:'alpha'},{id:'alpha'},{id:'beta'},{id:'bad name'},{id:'fixture-shared-secret'}]}))}
  let r=await f.call('discover-models',{provider_id:id});assert(r.ok&&r.value.passed);assert.deepEqual(r.value.models.map(m=>m.id),['alpha','beta'])
  assert.equal(requests[0].options.redirect,'manual');assert.equal(requests[0].options.headers.Authorization,'Bearer fixture-shared-secret')
  globalThis.fetch=async(url,options)=>{requests.push({url,options});return new Response(JSON.stringify({choices:[{message:{content:'OK'}}]}))}
  r=await f.call('test-model',{provider_id:id,add_new:true,model:model({model_id:'alpha',api_key:''})});assert(r.ok&&r.value.passed)
  assert.equal(requests.at(-1).options.headers.Authorization,'Bearer fixture-shared-secret');assert.doesNotMatch(JSON.stringify(r),/fixture-shared-secret/)
  globalThis.fetch=async()=>new Response('fixture-shared-secret',{status:302,headers:{location:'https://other.invalid'}})
  r=await f.call('discover-models',{provider_id:id});assert.equal(r.value.passed,false);assert.doesNotMatch(JSON.stringify(r),/fixture-shared-secret/)
 }finally{globalThis.fetch=original;await f.close()}
})

test('Anthropic provider uses Messages protocol for discovery, probing and native profiles',async()=>{
 const f=await fixture(),original=globalThis.fetch;try{
  let r=await f.call('save',{section:'provider',add_new:true,provider:{display_name:'Messages',base_url:'https://fixture.invalid/anthropic/v1/messages',protocol:'anthropic-messages',enabled:true,auth_required:true,api_key:'fixture-anthropic-secret'},expected_revision:0})
  assert(r.ok);const group=r.value.desired.providers.find(p=>p.display_name==='Messages');assert.equal(group.base_url,'https://fixture.invalid/anthropic')
  let requests=[];globalThis.fetch=async(url,options)=>{requests.push({url,options});return new Response(JSON.stringify(url.includes('/models')?{data:[{id:'alpha'}]}:{content:[{type:'text',text:'OK'}],usage:{input_tokens:4,output_tokens:1}}))}
  r=await f.call('discover-models',{provider_id:group.id});assert(r.value.passed);assert.equal(requests[0].url,'https://fixture.invalid/anthropic/v1/models?limit=128');assert.equal(requests[0].options.headers['x-api-key'],'fixture-anthropic-secret')
  const draft=model({model_id:'alpha',display_name:'Alpha',api_key:'',vision:true})
  r=await f.call('test-model',{provider_id:group.id,model:draft,test_image:true});assert(r.value.passed);assert.equal(requests[1].url,'https://fixture.invalid/anthropic/v1/messages');assert.equal(requests[1].options.headers['anthropic-version'],'2023-06-01');assert.equal(JSON.parse(requests[1].options.body).messages[0].content[1].type,'image')
  r=await f.call('save',{section:'model',provider_id:group.id,model:draft,add_new:true,expected_revision:1});assert(r.ok)
  const stored=C.stored(f.root),entry=stored.desired.models.find(m=>m.model_id==='alpha'),profile=C.providers(stored.desired)[C.providerOf(entry)]
  r=await f.call('test-model',{model:{...draft,config_id:entry.config_id,base_url:group.base_url}});assert(r.value.passed);assert.equal(requests.at(-1).url,'https://fixture.invalid/anthropic/v1/messages')
  assert.equal(profile.api,'anthropic-messages');assert.equal(profile.displayName,'Messages');assert.equal((await f.call('sync',{expected_revision:2})).ok,true)
  r=await f.call('save',{section:'provider',provider:{id:group.id,display_name:'Messages',base_url:group.base_url,protocol:'anthropic-messages',enabled:false,auth_required:true,api_key:''},expected_revision:2});assert(r.ok)
  assert.equal((await f.call('sync',{expected_revision:3})).ok,true);assert.equal(C.providers(C.stored(f.root).applied)[C.providerOf(entry)],undefined)
 }finally{globalThis.fetch=original;await f.close()}
})

test('the first unsaved text-only route refuses image content before forwarding',async()=>{
 const f=await fixture()
 try{
  let forwarded=0
  const selection=f.actor.model.current()
  const step=content=>f.ctx.parallel('agent/pre-step',{modelSelection:selection,messages:[{content}]},async()=>{forwarded++})
  await assert.rejects(step([{type:'image'}]),error=>error.errors?.some(reason=>reason.message.includes('仅支持文本')))
  assert.equal(forwarded,0)
  await step([{type:'text',text:'KV cache'}])
  assert.equal(forwarded,1)
 }finally{await f.close()}
})

test('native experts inherit the latest requested route, and plain models omit effort',()=>{
 const model={config_id:'a'.repeat(32),model_id:'vision',reasoning:'off'},selected=C.selection(model)
 assert.equal(selected.reasoningEffort,undefined)
 const parent={options:{provider:'apps',model:'old',reasoningEffort:'low',maxTokens:1024},session:{requestHeader:()=>({config:selected})}}
 for(const role of ['infra-expert','repo-expert']){
  const child=resolveChildAgentOptions(parent,undefined,1)
  assert.equal(child.provider,selected.provider,role);assert.equal(child.model,'vision',role);assert.equal(child.reasoningEffort,undefined,role)
 }
})

test('GLM model detection is case-insensitive without changing the requested model ID',()=>{
 const entry={...model({model_id:'GLM-5.3-Flash'}),config_id:'apps',credential_ref:'REPOPILOT_API_KEY',reasoning:'auto'}
 const profile=C.profile(entry,{protocol:'openai-completions'})
 assert.equal(profile.models[0].id,'GLM-5.3-Flash')
 assert.equal(profile.reasoning,'low')
 assert.deepEqual(profile.models[0].reasoningEfforts,{low:'low',high:'high'})
 assert.equal(C.selection(entry).reasoningEffort,'low')
})

test('missing native catalog retains editable saved settings and can synchronize repair',async()=>{
 const f=await fixture();try{
  assert.equal((await f.call('sync',{expected_revision:0})).ok,true)
  f.clearProfiles();const view=await f.call('view');assert(view.ok);assert.equal(view.value.live_model,null);assert(view.value.live_error);assert(view.value.pending)
  assert.equal(view.value.desired.models.length,1)
  assert.equal((await f.call('sync',{expected_revision:0})).ok,true);assert.equal((await f.call('view')).value.pending,false)
 }finally{await f.close()}
})

test('synchronization repairs native default and stale Pilot routes while preserving explicit session choices',async()=>{
 const f=await fixture()
 try{
  const added=await f.call('save',{section:'model',provider_id:'apps',add_new:true,model:model({display_name:'Second route'}),expected_revision:0})
  assert(added.ok)
  const route=added.value.desired.models[1],choice={provider:route.provider,model:route.model_id,reasoningEffort:'low'}
  assert((await f.call('sync',{expected_revision:1})).ok)
  f.actor.model.select(choice)
  await f.ctx.pilotHostSettings.persistDefault(choice)
  let view=(await f.call('view')).value
  assert.equal(view.pending,true)
  assert.equal(view.live_model.provider,route.provider)
  const persist=f.ctx.pilotHostSettings.persistDefault
  f.ctx.pilotHostSettings.persistDefault=async()=>{}
  assert.equal((await f.call('sync',{expected_revision:1})).ok,false)
  assert.equal(C.stored(f.root).last_sync.stage,'read-back')
  f.ctx.pilotHostSettings.persistDefault=persist
  assert((await f.call('sync',{expected_revision:1})).ok)
  assert.equal(f.ctx.agentDefaultModel.currentSelection().provider,'apps')
  assert.deepEqual(f.actor.model.current(),choice)
  const {value,ns,revision}=f.ctx.pilotHostSettings.descriptor(),stale='pilot_model_'+'d'.repeat(32)
  await f.ctx.settings.mutate(ns,[{op:'set',path:['providers'],value:{...value.providers,[stale]:value.providers.apps,external:value.providers.apps}}],revision)
  assert.equal((await f.call('view')).value.pending,true)
  view=(await f.call('sync',{expected_revision:1})).value
  assert.equal(view.pending,false)
  const native=f.ctx.pilotHostSettings.descriptor().value.providers
  assert(!native[stale])
  assert(native.external)
  assert.deepEqual(f.actor.model.current(),choice)
 }finally{await f.close()}
})

test('non-Owner Web principals cannot read or change local model settings',async()=>{
 const app=await fixture()
 try {
  for(const name of ['view','save','sync']){
   const result=await app.call(name,{},'agent')
   assert.equal(result.ok,false);assert.equal(result.error.code,'pilot/forbidden')
  }
 }finally{await app.close()}
})
