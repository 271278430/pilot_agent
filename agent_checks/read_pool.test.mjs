import test from 'node:test'
import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { PassThrough, Writable } from 'node:stream'
import { ReadPool } from '../harness/runtime/plugins/workspace/read-pool.mjs'

function fixture(options = {}) {
  const children = [], requests = []
  const spawnProcess = () => {
    const child = new EventEmitter()
    child.stdout = new PassThrough()
    child.stderr = new PassThrough()
    child.killed = false
    child.stdin = new Writable({write(chunk, _encoding, callback) {
      const frame = JSON.parse(String(chunk))
      requests.push(frame.request.session_id)
      child.reply = () => child.stdout.write(JSON.stringify({id: frame.id, ok: true, value: frame.request.session_id}) + '\n')
      callback()
      if (!frame.request.session_id.startsWith('hold')) queueMicrotask(child.reply)
    }})
    child.kill = () => { if (!child.killed) { child.killed = true; queueMicrotask(() => child.emit('close', 1)) } }
    children.push(child)
    return child
  }
  const pool = new ReadPool({root: '.', python: 'fixture'}, {spawnProcess, ...options})
  return {pool, children, requests}
}

test('aborting one active read does not affect another worker or replay the request', async () => {
  const {pool, children, requests} = fixture()
  try {
    const controller = new AbortController()
    const first = pool.request('view', 'hold-a', 'supervisor', {}, controller.signal)
    const rejection = assert.rejects(first, /cancelled/)
    assert.equal(await pool.request('view', 'b', 'supervisor'), 'b')
    controller.abort(new Error('cancelled'))
    await rejection
    assert.equal(children[0].killed, true)
    assert.equal(await pool.request('view', 'c', 'supervisor'), 'c')
    assert.deepEqual(requests, ['hold-a', 'b', 'c'])
  } finally { pool.close() }
})

test('queued cancellation leaves the in-flight read intact', async () => {
  const {pool, children, requests} = fixture({size: 1})
  try {
    const active = pool.request('view', 'hold-a', 'supervisor')
    const controller = new AbortController()
    const queued = pool.request('view', 'hold-b', 'supervisor', {}, controller.signal)
    const rejection = assert.rejects(queued, /cancelled/)
    controller.abort(new Error('cancelled'))
    await rejection
    assert.equal(children[0].killed, false)
    children[0].reply()
    assert.equal(await active, 'hold-a')
    assert.deepEqual(requests, ['hold-a'])
  } finally { pool.close() }
})

test('reads from one session execute in order while another session can proceed', async () => {
  const {pool, children, requests} = fixture({size: 2})
  try {
    const first=pool.request('view','hold-a','supervisor')
    const second=pool.request('context','hold-a','supervisor')
    assert.equal(await pool.request('view','b','supervisor'),'b')
    assert.deepEqual(requests,['hold-a','b'])
    children[0].reply()
    assert.equal(await first,'hold-a')
    assert.deepEqual(requests,['hold-a','b','hold-a'])
    children[0].reply()
    assert.equal(await second,'hold-a')
  } finally {pool.close()}
})

test('one session cannot occupy the entire waiting queue', async () => {
  const {pool, children, requests}=fixture({size:1,maxQueue:4,maxPerSession:2})
  try {
    const active=pool.request('view','hold-a','supervisor')
    const first=pool.request('view','hold-a','supervisor')
    const second=pool.request('view','hold-a','supervisor')
    await assert.rejects(pool.request('view','hold-a','supervisor'),/queue is full/)
    const other=pool.request('view','b','supervisor')
    children[0].reply();await active
    children[0].reply();await first
    children[0].reply();await second
    assert.equal(await other,'b')
    assert.deepEqual(requests,['hold-a','hold-a','hold-a','b'])
  } finally {pool.close()}
})

test('workers reject mutations and fail closed on malformed replies', async () => {
  const {pool, children} = fixture({size: 1})
  try {
    await assert.rejects(pool.request('plan', 'a', 'supervisor'), /not admitted/)
    const active = pool.request('view', 'hold-a', 'supervisor')
    children[0].stdout.write('{not json}\n')
    await assert.rejects(active, /Invalid read worker response/)
    assert.equal(children[0].killed, true)
    assert.equal(await pool.request('view', 'next', 'supervisor'), 'next')
  } finally { pool.close() }
})

test('a timed-out read is not replayed and the next read gets a new worker', async () => {
  const {pool, children, requests} = fixture({size: 1, timeoutMs: 25})
  try {
    const timeout = pool.request('view', 'hold-a', 'supervisor')
    // Keep the test alive even though the pool timer does not keep the Host alive.
    const keepAlive = setTimeout(() => {}, 100)
    await assert.rejects(timeout, /timed out/)
    clearTimeout(keepAlive)
    assert.equal(children[0].killed, true)
    assert.equal(await pool.request('view', 'next', 'supervisor'), 'next')
    assert.deepEqual(requests, ['hold-a', 'next'])
  } finally { pool.close() }
})

test('queue time is bounded without interrupting an unrelated active read', async () => {
  const {pool, children, requests} = fixture({size: 1, timeoutMs: 500})
  try {
    const active = pool.request('view', 'hold-a', 'supervisor')
    pool.timeoutMs = 25
    const queued = pool.request('view', 'hold-b', 'supervisor')
    const keepAlive = setTimeout(() => {}, 100)
    await assert.rejects(queued, /timed out in queue/)
    clearTimeout(keepAlive)
    assert.equal(children[0].killed, false)
    children[0].reply()
    assert.equal(await active, 'hold-a')
    assert.deepEqual(requests, ['hold-a'])
  } finally { pool.close() }
})
