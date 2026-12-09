import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'
import vm from 'node:vm'
import {apply} from '../harness/runtime/plugins/context/index.mjs'

test('the lead receives delegation guidance only when the current step exposes a specialist', async () => {
  const hooks = new Map()
  let section
  const agent = { id: 'root', session: { header: {} }, ctx: {
    effect: fn => fn(), systemPrompt: { section: spec => { section = spec }, context: () => {} },
  } }
  apply({
    on: (event, fn) => hooks.set(event, fn), agentPresets: { composedPreset: () => 'infra-lead' },
    pilotWorkspace: { rootId: () => agent.id, ensure: async () => ({}) },
  }, { infraLeadGuide: 'delegation guidance' })
  await hooks.get('agent/created')({ agent })
  const view = names => section.text({ scope: 'current', toolSet: { view: scope => {
    assert.equal(scope, 'current')
    return new Map(names.map(name => [name, {}]))
  } } })
  assert.equal(view(['pilot_infra_distributed_readiness', 'pilot_infra_status']), '')
  assert.equal(view(['repo_specialist']), 'delegation guidance')
  assert.equal(view(['infra_specialist']), 'delegation guidance')
  assert.equal(view([]), '')
})

test('a frozen resource proposal remains visible on a business follow-up and absent from a local scope reply',async()=>{
 const hooks={},view={resource_proposals:[{id:'frozen-id'}]},requests=[]
 let contribution,route={managed:true,scope:'plan',source:'semantic',relevance:'related'}
 const agent={id:'root',session:{header:{}},ctx:{effect:fn=>fn(),systemPrompt:{context:def=>{contribution=def}}}}
 apply({on:(name,fn)=>{hooks[name]=fn},agentPresets:{composedPreset:()=> 'infra-lead'},pilotWorkspace:{
  router:{},rootId:()=>agent.id,ensure:async()=>view,stepView:async()=>view,cachedView:()=>view,intent:()=>route,routing:()=>route,
  request:async(name)=>{requests.push(name);return {text:'proposal frozen-id awaits owner approval'}},
 }})
 await hooks['agent/created']({agent})
 assert.match(contribution.text(),/frozen-id awaits owner approval/)
 assert.doesNotMatch(contribution.text(),/No task has been requested/)
 route={managed:true,scope:'reply',source:'rules'}
 await hooks['agent/pre-step']({agent},async()=>{})
 assert.doesNotMatch(contribution.text(),/frozen-id/)
 assert.deepEqual(requests,['context'])
})

test('official context includes prepared workbench verdict instead of unapproved application planning', async () => {
  const hooks = new Map(), requests = []
  let projection, view = { build_task: { status: 'prepared' } }
  const agent = { id: 'root', session: { header: {} }, ctx: {
    effect: callback => callback(), systemPrompt: { context: spec => { projection = spec } },
  } }
  const ctx = {
    on: (event, fn) => hooks.set(event, fn), agentPresets: { composedPreset: () => 'infra-lead' },
    pilotWorkspace: {
      rootId: () => 'root', ensure: async () => view, stepView: async () => view,
      request: async (...args) => { requests.push(args); return { text: 'candidate c2; business_goal=not_validated' } },
    },
  }
  const code = readFileSync(new URL('../harness/runtime/plugins/context/index.mjs', import.meta.url), 'utf8').replaceAll('export ', '')
  vm.runInNewContext(code + '\napply(ctx)', { ctx })
  await hooks.get('agent/created')({ agent })
  assert.match(projection.text(), /Prepared node software workbench/)
  assert.match(projection.text(), /business_goal=not_validated/)
  assert.doesNotMatch(projection.text(), /No task is approved|Planning only: propose/)
  assert.equal(requests[0][0], 'context')
  view = { build_task: { status: 'restored' } }
  const beforeStep = { contexts: [{ name: 'pilot:delivery-facts', text: projection.text() }] }
  const assembled = await hooks.get('system-prompt/assemble')(beforeStep, { agent }, async () => beforeStep)
  assert.match(assembled.contexts[0].text, /Historical workbench review/)
  assert.doesNotMatch(assembled.contexts[0].text, /Prepared node software workbench/)
  await hooks.get('agent/pre-step')({ agent }, async () => {})
  assert.match(projection.text(), /Historical workbench review/)
  assert.doesNotMatch(projection.text(), /Prepared node software workbench/)
})
