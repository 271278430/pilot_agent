import test from 'node:test'
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import {createRequire} from 'node:module'

const require = createRequire(new URL('../harness/runtime/package.json', import.meta.url))
const acorn = require('acorn'), walk = require('acorn-walk')
const english = JSON.parse(readFileSync(new URL('../harness/runtime/plugins/brand/en.json', import.meta.url), 'utf8'))

test('each marked client string has an English translation and preserves placeholders', () => {
  const missing = []
  for (const name of ['brand', 'host-settings', 'infra-domain', 'delivery-ui', 'tool-system']) {
    const path = new URL(`../harness/runtime/plugins/${name}/client.js`, import.meta.url)
    const tree = acorn.parse(readFileSync(path, 'utf8'), {ecmaVersion: 'latest'})
    walk.simple(tree, {CallExpression(node) {
      const argument = node.arguments[0]
      if (node.callee.type !== 'Identifier' || node.callee.name !== 'T' || argument?.type !== 'Literal' || typeof argument.value !== 'string') return
      const translation = english[argument.value]
      if (!translation) { missing.push(`${name}: ${argument.value}`); return }
      const placeholders = value => [...value.matchAll(/\{(\w+)\}/g)].map(match => match[1]).sort()
      assert.deepEqual(placeholders(translation), placeholders(argument.value), `${name}: ${argument.value}`)
    }})
  }
  assert.deepEqual(missing, [])
})

test('static errors from Pilot Web settings and workspace actions have an English translation', () => {
  const missing = []
  for (const module of ['host-settings/config', 'host-settings/index', 'tool-system/config', 'tool-system/index',
    'execution-sandbox/index', 'infra-domain/index', 'delivery-ui/index']) {
    const source = readFileSync(new URL('../harness/runtime/plugins/' + module + '.mjs', import.meta.url), 'utf8')
    const inspect = node => {
      const value = node.arguments[0]?.value
      if (typeof value === 'string' && /[\u3400-\u9fff]/.test(value) && !english[value]) missing.push(module + ': ' + value)
    }
    walk.simple(acorn.parse(source, {ecmaVersion: 'latest', sourceType: 'module'}), {
      NewExpression(node) {
        if (['Error', 'SettingError'].includes(node.callee.name ?? node.callee.property?.name)) inspect(node)
      },
      CallExpression(node) { if (node.callee.name === 'fail') inspect(node) }
    })
  }
  assert.deepEqual(missing, [])
})
