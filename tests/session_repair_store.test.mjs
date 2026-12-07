import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { pathToFileURL } from 'node:url'
import { constants, zstdCompressSync } from 'node:zlib'
import { repairStoredSessions } from '../harness/runtime/session-repair-store.mjs'

const require = createRequire(new URL('../harness/runtime/package.json', import.meta.url))
const native = async name => import(pathToFileURL(require.resolve(name)).href)

async function example(t, compressed = false) {
  const home = await mkdtemp(join(tmpdir(), 'pilot-session-store-'))
  t.after(() => rm(home, { recursive: true, force: true }))
  const id = 'session-fixture'
  const dir = join(home, 'sessions', '_no-cwd', id)
  await mkdir(dir, { recursive: true })
  const step = { turn: 1, step: 1 }
  const header = { type: 'session', version: 4, id, createdAt: 1, isSeeded: false, delegationDepth: 0 }
  const rows = [
    ['turn/start', {turn: 1}],
    ['step/start', step],
    ['user/message', {role: 'user', id: 'input', source: {kind: 'user'}, content: [{type: 'text', text: 'test question'}]}, {surfaceOp: 'append'}],
    ['step/end', step],
    ['developer/message', {...step, message: {role: 'developer', id: 'mask', source: {kind: 'pilot-scope'}, content: []}},
      {surfaceOp: {op: 'replace', startSeq: 2, endSeq: 2}, sourceEventSeqs: [2]}],
    ['turn/end', {turn: 1, reason: {kind: 'completed'}}],
  ].map(([type, data, extra], seq) => ({type, data, ...extra, seq, time: seq+1}))
  const pack = items => Buffer.from(items.map(item => JSON.stringify(item)).join('\n') + '\n')
  const frame = items => zstdCompressSync(pack(items), { params: { [constants.ZSTD_c_checksumFlag]: 1 } })
  const bytes = compressed ? Buffer.concat([frame([header]), frame(rows)]) : pack([header, ...rows])
  const log = join(dir, 'session.v4.jsonl' + (compressed ? '.zstd' : ''))
  await writeFile(log, bytes)
  return { home, id, dir, log, bytes }
}

for (const compressed of [false, true]) {
  test(`back up, invalidate just the affected session and settle once (${compressed ? 'zstd' : 'raw'})`, async t => {
    const { home, id, dir, log, bytes } = await example(t, compressed)
    const table = join(home, 'storages', 'session_projcache', 'sessions')
    await mkdir(table, { recursive: true })
    await writeFile(join(table, id + '.json'), 'old derived checkpoint')
    await writeFile(join(table, 'other.json'), 'unrelated')
    const before = await readdir(dir)
    const audit = await repairStoredSessions(home)
    assert.equal(audit.repairable, 1)
    assert.equal(audit.repaired, 0)
    assert.deepEqual(await readdir(dir), before)
    assert.deepEqual(await readFile(log), bytes)
    const result = await repairStoredSessions(home, {apply: true})
    assert.equal(result.repaired, 1, JSON.stringify(result))
    assert.equal(result.changed, 1)
    const hash = createHash('sha256').update(bytes).digest('hex')
    assert.deepEqual(await readFile(join(dir, `pilot-scope-v1-${hash}.bak`)), bytes)
    assert.notDeepEqual(await readFile(log), bytes)
    assert.deepEqual(await readdir(table), ['other.json'])
    const again = await repairStoredSessions(home, {apply: true})
    assert.equal(again.valid, 1)
    assert.equal(again.repaired, 0)
  })
}

test('honors the native writer and rejects a mismatching pre-existing backup', async t => {
  const { home, id, dir, log, bytes } = await example(t)
  const {Context} = await native('@deepseek-ai/cordis')
  const ctx = new Context()
  const fork = ctx.plugin(await native('@deepseek-ai/dsh-session-persistence-jsonl'),
    { root: join(home, 'sessions'), compression: 'none' })
  await fork.await()
  try {
    const lease = await ctx.sessionPersistence.acquireLease(id, undefined, dir)
    try {
      const busy = await repairStoredSessions(home, {apply: true})
      assert.equal(busy.busy, 1, JSON.stringify(busy))
      assert.deepEqual(await readFile(log), bytes)
    } finally { await lease.release() }
  } finally { await fork.dispose() }
  const hash = createHash('sha256').update(bytes).digest('hex')
  await writeFile(join(dir, `pilot-scope-v1-${hash}.bak`), 'different')
  const result = await repairStoredSessions(home, {apply: true})
  assert.equal(result.conflicts, 1)
  assert.deepEqual(await readFile(log), bytes)
})

test('leaves a newer generation and an unrecognized corrupted log alone', async t => {
  const {home, dir, log, bytes} = await example(t)
  const newer = join(dir, 'session.v5.jsonl')
  await writeFile(newer, 'newer')
  assert.equal((await repairStoredSessions(home, {apply: true})).unsupported, 1)
  assert.deepEqual(await readFile(log), bytes)
  await rm(newer)
  await writeFile(log, '{not-json}\n')
  assert.equal((await repairStoredSessions(home, {apply: true})).failed, 1)
  assert.equal(await readFile(log, 'utf8'), '{not-json}\n')
})
