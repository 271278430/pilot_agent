import assert from 'node:assert/strict'
import test from 'node:test'
import { constants, zstdCompressSync } from 'node:zlib'
import { repairScopeLog } from '../harness/runtime/session-repair.mjs'

const pack = rows => Buffer.from(rows.map(row => JSON.stringify(row)).join('\n') + '\n')
const frame = rows => zstdCompressSync(pack(rows), {params: {[constants.ZSTD_c_checksumFlag]: 1}})

function legacy({afterTurn = false} = {}) {
  const step = {turn: 1, step: 1}
  const header = {type: 'session', version: 4, id: 'fixture', createdAt: 1, delegationDepth: 0, isSeeded: false}
  const records = []
  function add(type, data, extra) {
    records.push({type, seq: records.length, time: records.length + 1, data, ...extra})
  }
  add('turn/start', {turn: 1})
  add('step/start', step)
  add('user/message', {role: 'user', id: 'human', source: {kind: 'user'},
    content: [{type: 'text', text: 'A fixture question'}]}, {surfaceOp: 'append'})
  add('assistant/message', {...step, stream: [], message: {id: 'reply', role: 'assistant',
    source: {kind: 'model', provider: 'fixture', model: 'fixture'}, content: [{type: 'text', text: 'Pilot'}]}}, {surfaceOp: 'append'})
  add('step/end', step)
  const end = () => add('turn/end', {turn: 1, reason: {kind: 'completed'}})
  if (afterTurn) { end(); add('session/end-seed', {}) }
  for (const seq of [2, 3]) {
    add('developer/message', {...step, message: {role: 'developer', id: 'omit-' + seq,
      source: {kind: 'pilot-scope'}, content: []}},
    {surfaceOp: {op: 'replace', startSeq: seq, endSeq: seq}, sourceEventSeqs: [seq]})
  }
  if (!afterTurn) end()
  return [header, ...records]
}

for (const afterTurn of [false, true]) {
  test('restores Pilot masks without renumbering either side of the conversation, afterTurn=' + afterTurn, () => {
    const original = legacy({afterTurn})
    const result = repairScopeLog(pack(original))
    assert.equal(result.changed, 2)
    const rows = result.bytes.toString().trimEnd().split('\n').map(JSON.parse)
    assert.deepEqual(rows.slice(0, 5), original.slice(0, 5))
    const payloads = records => records.slice(1).map(({seq, ...rest}) => rest).sort((a,b) => a.time-b.time)
    assert.deepEqual(payloads(rows), payloads(original))
    assert.deepEqual(rows.slice(5, 8).map(row => row.type), ['developer/message','developer/message','step/end'])
    assert.deepEqual(repairScopeLog(result.bytes), {status: 'valid'})
  })
}

test('validates every compressed frame and leaves unaffected frames byte-identical', () => {
  const rows = legacy()
  const prefix = Buffer.concat([frame([rows[0]]), frame(rows.slice(1, 5))])
  const tail = frame(rows.slice(-1))
  const original = Buffer.concat([prefix, frame(rows.slice(5, -1)), tail])
  const {bytes} = repairScopeLog(original)
  assert.ok(bytes.subarray(0, prefix.length).equals(prefix))
  assert.ok(bytes.subarray(-tail.length).equals(tail))
  assert.deepEqual(repairScopeLog(bytes), {status: 'valid'})
  assert.throws(() => repairScopeLog(original.subarray(0, -1)), /Truncated/)
  const corrupt = Buffer.from(original)
  corrupt[corrupt.length - 1] ^= 1
  assert.throws(() => repairScopeLog(corrupt))
})

test('declines foreign repairs, inherited boundary crossings and references to a moved slot', () => {
  const foreign = legacy()
  foreign[6].data.message.source.kind = 'another-plugin'
  assert.throws(() => repairScopeLog(pack(foreign)))
  const inherited = legacy({afterTurn: true})
  inherited.find(row => row.type === 'session/end-seed').data.inherited = true
  assert.throws(() => repairScopeLog(pack(inherited)))
  const referenced = legacy()
  referenced.push({type: 'example/pointer', ignorable: true, seq: referenced.length - 1, time: 30,
    data: {sourceEventSeq: 4}})
  assert.throws(() => repairScopeLog(pack(referenced)), /referenced/)
  referenced.at(-1).data = {custom: 'opaque plugin payload'}
  assert.throws(() => repairScopeLog(pack(referenced)), /Unknown session event/)
  const range = legacy()
  range.push({...range[6], seq: range.length - 1, time: 12, sourceEventSeqs: [[2, 7]]})
  assert.throws(() => repairScopeLog(pack(range)), /referenced/)
  assert.throws(() => repairScopeLog(pack(legacy()).subarray(0, -1)), /Incomplete/)
})
