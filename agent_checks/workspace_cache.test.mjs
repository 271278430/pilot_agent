import test from 'node:test'
import assert from 'node:assert/strict'
import {PilotWorkspace} from '../harness/runtime/plugins/workspace/index.mjs'

function fixture() {
  const workspace=Object.create(PilotWorkspace.prototype), requests=[]
  Object.assign(workspace, {
    available:new Map(), hints:new Map(), domainViews:new Map(), rootEpochs:new Map(), userInputs:new Map(),
    rootId:()=> 'root',
    request:(operation,_id,_role,_args,signal)=>new Promise((resolve,reject)=>requests.push({operation,resolve,reject,signal})),
  })
  return {workspace,requests,agent:{session:{header:{}}}}
}

test('an older view finishing last cannot replace a newer session view',async()=>{
  const {workspace,requests,agent}=fixture()
  const first=workspace.ensure(agent),second=workspace.ensure(agent)
  const newer={revision:2},older={revision:1}
  requests[1].resolve(newer)
  assert.equal(await second,newer)
  requests[0].resolve(older)
  assert.equal(await first,newer)
  assert.equal(workspace.cachedView(agent),newer)
  assert.equal(await workspace.availability(agent),newer)
})

test('disposing a child preserves its root cache; disposing the root clears it',()=>{
  const {workspace}=fixture()
  const root={id:'root',session:{id:'root',header:{}}}
  const child={id:'child',session:{id:'child',header:{parentSession:'root'}}}
  workspace.rootEpoch('root')
  workspace.domainViews.set('root',{revision:1})
  workspace.userInputs.set('child',{})
  workspace.releaseAgent(child)
  assert.equal(workspace.userInputs.has('child'),false)
  assert.equal(workspace.domainViews.has('root'),true)
  workspace.releaseAgent(root)
  assert.equal(workspace.domainViews.has('root'),false)
  assert.equal(workspace.rootEpochs.has('root'),false)
})

test('a previous input cannot clear or repopulate the next input cache',async()=>{
  const {workspace,requests,agent}=fixture()
  const old=workspace.availability(agent)
  const oldFailure=assert.rejects(old,/old read failed/)
  workspace.forgetRoot('root')
  const current=workspace.availability(agent)
  const currentEntry=workspace.available.get('root')
  requests[0].reject(new Error('old read failed'))
  await oldFailure
  assert.equal(workspace.available.get('root'),currentEntry)
  const fresh={revision:2}
  requests[1].resolve(fresh)
  assert.equal(await current,fresh)
  assert.equal(workspace.cachedView(agent),fresh)

  const late=workspace.view(agent)
  workspace.forgetRoot('root')
  requests[2].resolve({revision:3})
  await late
  assert.equal(workspace.domainViews.has('root'),false)
  assert.equal(workspace.rootEpochs.has('root'),false)
})

test('old capability hints cannot overwrite or discard hints for a new input',async()=>{
  const {workspace,requests,agent}=fixture()
  const old=workspace.routingHints(agent)
  const oldFailure=assert.rejects(old,/old hints failed/)
  workspace.forgetRoot('root')
  const current=workspace.routingHints(agent),view={revision:2}
  const currentEntry=workspace.hints.get('root')
  workspace.domainViews.set('root',view)
  requests[0].reject(new Error('old hints failed'))
  await oldFailure
  assert.equal(workspace.hints.get('root'),currentEntry)
  const fresh={cpu_build_executors:1}
  requests[1].resolve(fresh)
  assert.equal(await current,fresh)
  assert.equal(view.routing_capabilities,fresh)

  workspace.forgetRoot('root')
  const late=workspace.routingHints(agent)
  workspace.forgetRoot('root')
  const next=workspace.routingHints(agent),nextView={revision:3}
  workspace.domainViews.set('root',nextView)
  requests[2].resolve({cpu_build_executors:0})
  await late
  assert.equal(nextView.routing_capabilities,undefined)
  requests[3].resolve(fresh)
  await next
  assert.equal(nextView.routing_capabilities,fresh)
})

for(const kind of ['availability','routingHints'])test(`${kind} isolates consumer cancellation and discards abandoned results`,async()=>{
  const {workspace,requests,agent}=fixture(),one=new AbortController(),two=new AbortController()
  const first=workspace[kind](agent,one.signal),second=workspace[kind](agent,two.signal)
  const cancelled=assert.rejects(first,/first cancelled/)
  assert.equal(requests.length,1)
  one.abort(new Error('first cancelled'));await cancelled
  assert.equal(requests[0].signal.aborted,false)
  requests[0].resolve({revision:1})
  assert.deepEqual(await second,{revision:1})

  workspace.forgetRoot('root')
  const abandoned=new AbortController(),old=workspace[kind](agent,abandoned.signal)
  const oldFailure=assert.rejects(old,/abandoned/)
  abandoned.abort(new Error('abandoned'));await oldFailure
  assert.equal(requests[1].signal.aborted,true)
  const retry=workspace[kind](agent)
  requests[2].resolve({revision:2})
  assert.deepEqual(await retry,{revision:2})
  requests[1].resolve({revision:0})
  await new Promise(resolve=>setImmediate(resolve))
  assert.deepEqual(await workspace[kind](agent),{revision:2})
  if(kind==='availability')assert.deepEqual(workspace.cachedView(agent),{revision:2})
})
