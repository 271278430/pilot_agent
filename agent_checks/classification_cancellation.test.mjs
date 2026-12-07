import test from 'node:test'
import assert from 'node:assert/strict'
import {fileURLToPath} from 'node:url'
import {IntentRouter} from '../harness/runtime/plugins/intent-router/index.mjs'

function fixture() {
 const text='你能部署Qwen吗',message={id:'input',source:{kind:'user'},content:[{type:'text',text}]}
 const actor={id:'root',ctx:{},session:{header:{},snapshotEvents:()=>[{type:'user/message',data:message}]},
  model:{current:()=>({provider:'fixture',model:'fixture'})}}
 const workspace={rootId:()=>actor.id,latestInput:()=>undefined,attachRouter(){},cachedView:()=>({}),
  availability:async()=>({}),routingHints:async()=>({})}
 const ctx={reflect:{provide(){}},agents:{get:()=>actor,withInitiator:async(_agent,fn)=>fn()},agentPresets:{composedPreset:()=> 'infra-lead'},pilotWorkspace:workspace,llm:{}}
 const router=new IntentRouter(ctx,{catalog:fileURLToPath(new URL('../src/pilot_infra/intent_catalog.json',import.meta.url)),history_tools:[],read_tools:[]})
 const response=()=>({type:'text-delta',text:JSON.stringify({relevance:'related',intent:'domain_question',confidence:1,reason:'fixture',evidence_quote:text,missing_fields:[]})})
 return {ctx,router,actor,response}
}

test('tool admission reuses an immutable snapshot until an answer, new claim or session arrives',()=>{
 const {router,actor,ctx}=fixture()
 let records=Object.freeze(actor.session.snapshotEvents()),claim
 actor.session.snapshotEvents=()=>records
 ctx.pilotWorkspace.latestInput=()=>claim
 const original=router.input(actor)
 assert.equal(router.input(actor),original)
 records=Object.freeze([...records,{type:'tool/call',data:{name:'ask_user_question',callId:'q'}},
  {type:'tool/result',data:{message:{toolCallId:'q',content:[{type:'text',text:JSON.stringify({answers:[{selected:['Only inspect']}]})}]}}}])
 const answered=router.input(actor)
 assert.notEqual(answered.anchor,original.anchor)
 assert.deepEqual(answered.answers,[{selected:['Only inspect'],custom:''}])
 claim={id:'next',source:{kind:'user'},content:[{type:'text',text:'Thanks'}]}
 const latest=router.input(actor)
 assert.equal(latest.text,'Thanks')
 assert.notEqual(latest.anchor,answered.anchor)
 actor.session={...actor.session}
 assert.notEqual(router.input(actor),latest)
})

test('one cancelled consumer does not interrupt another consumer',async()=>{
 const f=fixture(),first=new AbortController(),second=new AbortController()
 let release,entered,upstream
 const ready=new Promise(resolve=>{entered=resolve}),gate=new Promise(resolve=>{release=resolve})
 f.ctx.llm.stream=async function*({signal}){upstream=signal;entered();await gate;yield f.response()}
 const cancelled=f.router.ensure(f.actor,first.signal),other=f.router.ensure(f.actor,second.signal)
 const failure=assert.rejects(cancelled,/first cancelled/)
 await ready;first.abort(new Error('first cancelled'));await failure
 assert.equal(upstream.aborted,false)
 release();assert.equal((await other).scope,'domain_question')
})

test('the shared classifier stops when all consumers leave and a later request can retry',async()=>{
 const f=fixture(),first=new AbortController(),second=new AbortController()
 let entered,upstream
 const ready=new Promise(resolve=>{entered=resolve})
 f.ctx.llm.stream=async function*({signal}){upstream=signal;entered();await new Promise(()=>{})}
 const one=f.router.ensure(f.actor,first.signal),two=f.router.ensure(f.actor,second.signal)
 const failures=Promise.all([assert.rejects(one,/first cancelled/),assert.rejects(two,/second cancelled/)])
 await ready;first.abort(new Error('first cancelled'));second.abort(new Error('second cancelled'));await failures
 assert.equal(upstream.aborted,true)
 f.ctx.llm.stream=async function*(){yield f.response()}
 assert.equal((await f.router.ensure(f.actor)).scope,'domain_question')
})

test('a late non-cooperative classifier cannot overwrite its retry',async()=>{
 const f=fixture(),first=new AbortController()
 let release
 const input=f.router.input(f.actor),oldRoute={anchor:input.anchor,intent:'observe'},newRoute={anchor:input.anchor,intent:'domain_question'}
 f.router.classify=()=>new Promise(resolve=>{release=resolve})
 const old=f.router.sharedClassification(f.actor,input,{},first.signal)
 const failure=assert.rejects(old,/cancelled/)
 first.abort(new Error('cancelled'));await failure
 f.router.classify=async()=>newRoute
 assert.equal(await f.router.sharedClassification(f.actor,input,{}),newRoute)
 release(oldRoute);await new Promise(resolve=>setImmediate(resolve))
 assert.equal(f.router.decisions.get(f.actor.id),newRoute)
})

test('disposing a root ends its waiting classification even if the provider ignores cancellation',async()=>{
 const f=fixture(),input=f.router.input(f.actor)
 f.router.classify=()=>new Promise(()=>{})
 const pending=f.router.sharedClassification(f.actor,input,{})
 const failure=assert.rejects(pending,/Session disposed/)
 f.router.dispose(f.actor);await failure
 assert.equal(f.router.pending.size,0)
})

test('classification times out when the context lookup does not respond to cancellation',async()=>{
 const f=fixture(),input=f.router.input(f.actor)
 f.router.config.classification_timeout_ms=100
 f.ctx.pilotWorkspace.routingHints=()=>new Promise(()=>{})
 const result=await f.router.classify(f.actor,input,{},new AbortController().signal)
 assert.equal(result.error_code,'INTENT_CLASSIFICATION_TIMEOUT')
})
