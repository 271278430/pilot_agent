import test from 'node:test'
import assert from 'node:assert/strict'
import {gatedToolContext} from '../harness/runtime/plugins/intent-router/gated-tools.mjs'

test('native activation and Pilot admission both gate declarations and hints', async () => {
  let registration, permitted = false
  const definition = {name: 'infra_specialist'}
  const ctx = {
    tools: {register: (tool, options) => { registration = {tool, options}; return () => {} }, get: () => definition},
    pilotWorkspace: {
      toolAllowed: async () => permitted,
      routingDenial: () => permitted ? undefined : 'denied',
    },
  }
  const wrapped = gatedToolContext(ctx)
  wrapped.tools.register(definition, {when: async ({allowed}) => allowed})
  assert.equal(registration.tool, definition)
  assert.equal(await registration.options.when({allowed: false}), false)
  assert.equal(await registration.options.when({allowed: true}), false)
  assert.equal(wrapped.tools.get(definition.name, {}), undefined)
  permitted = true
  assert.equal(await registration.options.when({allowed: true}), true)
  assert.equal(wrapped.tools.get(definition.name, {}), definition)
})
