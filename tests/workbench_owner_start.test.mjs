import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import test from 'node:test'
import vm from 'node:vm'

function fixture({status='prepared',active=null,mode='review',agentStatus='idle',childStatus='idle',onStart,onRecover}={}) {
  let handler
  const calls=[], prompts=[], task={id:'a'.repeat(32),session_id:'root',status,active_operation:active,plan:{title:'Software goal'}}
  const agent={id:'root',status:agentStatus,session:{},ctx:{}}
  const ctx={effect:fn=>fn(),on(){},connection:{rpc:{handle:(_path,fn)=>{handler=fn}}},
    pilotWorkspace:{request:async(op,id,role,args)=>{calls.push({op,id,role,args});if(op==='infra-distributed-start'&&onStart)return onStart();if(op==='infra-distributed-recover'&&onRecover)return onRecover();if(op==='infra-workbench-catalog')return {tasks:[task]};if(op==='infra-network-run')return {...task,status:'failed',restored:true};if(op==='infra-workbench-create')return task;return task}},
    pilotHostSettings:{withResourceOperation:run=>run()},
    sessionController:{resolveAgent:async()=>({agent}),prompt:async args=>{prompts.push(args)},create:async()=>{throw new Error('Duplicate Session')}},
    agents:{get:()=>({status:childStatus})},subagents:{listChildren:async()=>[{id:'child'}]},agentPresets:{composedPreset:()=> 'infra-lead'},
    sandboxPolicy:{resolve:()=>({mode:mode==='observe'?'read-only':'review'})}}
  const code=readFileSync(new URL('../harness/runtime/plugins/infra-domain/index.mjs',import.meta.url),'utf8').replace(/^import .*$/mg,'').replaceAll('export ','')
  vm.runInNewContext(code+'\napply(ctx)',{ctx,SessionId:id=>id,crypto:globalThis.crypto,AbortController,setInterval:()=>({unref(){}}),clearInterval(){}})
  return {calls,prompts,invoke:(endpoint,principal='owner',args={})=>handler(endpoint,{task_id:task.id,...args},{},{principal:{kind:principal}})}
}
test('Owner explicitly starts only the existing prepared native root',async()=>{
  const f=fixture(),r=await f.invoke('workbench-agent')
  assert.equal(r.ok,true);assert.equal(r.value.sessionId,'root');assert.equal(f.prompts.length,1)
  assert.equal(f.prompts[0].sessionId,'root');assert.match(f.prompts[0].content[0].text,/frozen node.*restore task-owned/)
  assert.deepEqual(f.calls.map(c=>c.op),['infra-workbench-catalog'])
})
for(const config of [{status:'draft'},{status:'restored'},{active:'unknown-op'},{mode:'observe'},{agentStatus:'running'},{childStatus:'running'}])
  test('Owner start rejects an unsettled or unauthorized native tree '+JSON.stringify(config),async()=>{
    const f=fixture(config),r=await f.invoke('workbench-agent');assert.equal(r.ok,false);assert.equal(f.prompts.length,0)
    assert.ok(!f.calls.some(c=>c.op==='infra-workbench-run'))
  })
test('Preparation remains manual and does not prompt a model',async()=>{
  const f=fixture({status:'draft'}),r=await f.invoke('workbench-prepare');assert.equal(r.ok,true);assert.equal(f.prompts.length,0)
})
test('retire-profile passes the reviewed recipe identity through the Owner RPC only',async()=>{
  const f=fixture(),args={profile_id:'rms',expected_revision:4,expected_digest:'a'.repeat(64)}
  assert.equal((await f.invoke('workbench-retire-profile','guest',args)).ok,false)
  assert.deepEqual(f.calls,[])
  assert.equal((await f.invoke('workbench-retire-profile','owner',args)).ok,true)
  assert.equal(f.calls.length,1)
  assert.equal(f.calls[0].op,'infra-workbench-retire-profile')
  assert.equal(f.calls[0].role,'owner')
  assert.equal(f.calls[0].args.expected_digest,args.expected_digest)
})
test('Retrying create reuses an already bound Session',async()=>{
  const f=fixture(),r=await f.invoke('workbench-create');assert.equal(r.ok,true);assert.equal(r.value.sessionId,'root');assert.equal(f.prompts.length,0)
})
test('Bound network execution reports actual failure and restoration to the same native root',async()=>{
  const f=fixture({status:'draft'}),r=await f.invoke('network-run')
  assert.equal(r.ok,true);assert.equal(r.value.status,'failed');assert.equal(r.value.restored,true)
  assert.equal(f.prompts.length,1);assert.equal(f.prompts[0].sessionId,'root')
  assert.match(f.prompts[0].content[0].text,/not RDMA or PD/)
  assert.deepEqual(f.calls.map(c=>c.op),['infra-network-view','infra-network-run'])
})
test('Observation-only network root rejects Owner run before any remote changes',async()=>{
  const f=fixture({mode:'observe'}),r=await f.invoke('network-run')
  assert.equal(r.ok,false);assert.equal(f.prompts.length,0)
  assert.deepEqual(f.calls.map(c=>c.op),['infra-network-view'])
})

test('distributed launch uses its bound session and serializes the task across caller selections',async()=>{
  let finish,started
  const launched=new Promise(resolve=>started=resolve)
  const f=fixture({onStart:()=>{started();return new Promise(resolve=>finish=resolve)}})
  const expected_digest='c'.repeat(64)
  const first=f.invoke('distributed-start','owner',{session_id:'unrelated',expected_digest})
  await launched
  const duplicate=await f.invoke('distributed-start','owner',{session_id:'other',expected_digest})
  finish({status:'running'})
  assert.equal(duplicate.ok,false);assert.equal((await first).value.status,'running')
  assert.deepEqual(f.calls.map(c=>c.op),['infra-distributed-view','infra-distributed-start'])
  assert.equal(f.calls[1].args.expected_digest,expected_digest)
  assert.equal(f.calls[1].id,'');assert.equal(f.calls[1].args.session_id,undefined)
  assert.equal(f.prompts.length,0)
})
test('owner can inspect and fence an in-flight launch while duplicate submissions stay blocked',async()=>{
  const start=Promise.withResolvers(),startEntered=Promise.withResolvers()
  const recovery=Promise.withResolvers(),recoveryEntered=Promise.withResolvers()
  const f=fixture({onStart:()=>{startEntered.resolve();return start.promise},onRecover:()=>{recoveryEntered.resolve();return recovery.promise}})
  const launching=f.invoke('distributed-start')
  await startEntered.promise
  assert.equal((await f.invoke('distributed-view')).ok,true)
  const settling=f.invoke('distributed-recover')
  await recoveryEntered.promise
  assert.equal((await f.invoke('distributed-view')).ok,true)
  assert.equal((await f.invoke('distributed-review')).ok,false)
  assert.equal((await f.invoke('distributed-stop')).ok,false)
  start.reject(new Error('Control connection lost'))
  assert.equal((await launching).ok,false)
  assert.equal((await f.invoke('distributed-start')).ok,false)
  assert.equal((await f.invoke('distributed-recover')).ok,false)
  recovery.resolve({status:'failed',restored:true})
  assert.equal((await settling).value.restored,true)
  assert.equal(f.calls.filter(c=>c.op==='infra-distributed-start').length,1)
  assert.equal(f.calls.filter(c=>c.op==='infra-distributed-recover').length,1)
})
test('restricted or busy distributed sessions cannot start but can recover existing operations',async()=>{
  for(const restrictions of [{mode:'observe'},{agentStatus:'running'},{childStatus:'running'}]){
    const f=fixture(restrictions)
    assert.equal((await f.invoke('distributed-start')).ok,false)
    assert.equal((await f.invoke('distributed-recover')).ok,true)
    assert.deepEqual(f.calls.map(c=>c.op),['infra-distributed-view','infra-distributed-recover'])
  }
})

test('non-Owner Web principals cannot inspect private distributed results or start a job',async()=>{
 const owner=fixture()
 for(const op of ['distributed-workload-result','distributed-start','workbench-start','resource-executor']){
  const response=await owner.invoke(op,'agent')
  assert.equal(response.ok,false);assert.equal(response.error.code,'pilot/forbidden')
 }
 assert.equal(owner.calls.length,0);assert.equal(owner.prompts.length,0)
})
