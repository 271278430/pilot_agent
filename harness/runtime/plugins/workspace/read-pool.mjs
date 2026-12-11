/** Bounded pool for domain reads. Mutations always use the one-shot bridge. */
import { spawn } from 'node:child_process'
import { resolve } from 'node:path'
import { randomUUID } from 'node:crypto'

export const READ_OPERATIONS = new Set(['view', 'context', 'infra-routing-context'])
const OWNER_CATALOGS = new Set(['infra-resource-catalog', 'infra-asset-catalog'])
const MAX_FRAME = 1_000_000, MAX_RESPONSE = 4_000_000

export function canPoolRead(operation,role) {
  return READ_OPERATIONS.has(operation) || role==='owner' && OWNER_CATALOGS.has(operation)
}

export class ReadPool {
  constructor(config, { size = 2, maxQueue = 64, maxPerSession = 16, timeoutMs = 30_000, spawnProcess = spawn, diagnostics = null } = {}) {
    if(!Number.isSafeInteger(size)||size<1||!Number.isSafeInteger(maxQueue)||maxQueue<1
      ||!Number.isSafeInteger(maxPerSession)||maxPerSession<1||!Number.isFinite(timeoutMs)||timeoutMs<=0)
      throw new RangeError('Invalid read worker pool limits')
    this.config = config
    this.maxQueue = maxQueue
    this.maxPerSession = maxPerSession
    this.timeoutMs = timeoutMs
    this.spawnProcess = spawnProcess
    this.diagnostics = diagnostics
    this.queue = []
    this.slots = Array.from({length: size}, () => ({child: null, job: null, buffer: '', workerPid: null}))
    this.closed = false
    // Warm one interpreter during Host startup, without holding up startup.
    this.start(this.slots[0])
  }

  start(slot) {
    if (this.closed || slot.child) return
    const child = this.spawnProcess(this.config.python, ['-u', '-m', 'pilot_host.bridge', this.config.root, '--read-worker'], {
      cwd: this.config.root, windowsHide: true,
      env: {...process.env, PILOT_HOST_ROOT: this.config.root,
        PYTHONPATH: this.config.pythonPath ?? resolve(this.config.root, 'src'), PYTHONIOENCODING: 'utf-8'},
      stdio: ['pipe', 'pipe', 'pipe'],
    })
    slot.child = child
    slot.buffer = ''
    slot.workerPid = null
    child.stderr.resume() // never write diagnostics or credentials to the client
    child.stdout.setEncoding('utf8')
    child.stdout.on('data', chunk => {
      if (slot.child !== child) return
      slot.buffer += chunk
      if (Buffer.byteLength(slot.buffer, 'utf8') > MAX_RESPONSE) return this.fail(slot, new Error('Read worker response exceeds byte budget'))
      for (;;) {
        const end = slot.buffer.indexOf('\n')
        if (end < 0) break
        const line = slot.buffer.slice(0, end)
        slot.buffer = slot.buffer.slice(end + 1)
        let frame
        try { frame = JSON.parse(line) } catch { return this.fail(slot, new Error('Invalid read worker response')) }
        if (frame.type === 'ready' && slot.workerPid === null && Number.isSafeInteger(frame.pid) && frame.pid > 0) {
          slot.workerPid = frame.pid
          continue
        }
        if (!slot.job || frame.id !== slot.job.id || typeof frame.ok !== 'boolean')
          return this.fail(slot, new Error('Unexpected read worker response'))
        const job = slot.job
        slot.job = null
        this.finish(job, frame.ok ? null : new Error(String(frame.error ?? 'Read operation failed')), frame.value)
        this.drain()
      }
    })
    child.once('error', () => { if (slot.child === child) this.fail(slot, new Error('Read worker failed to start')) })
    child.once('close', () => { if (slot.child === child) this.fail(slot, new Error('Read worker exited')) })
    child.stdin.on('error', () => { if (slot.child === child) this.fail(slot, new Error('Read worker input failed')) })
  }

  request(operation, sessionId, role, arguments_ = {}, signal) {
    if (!canPoolRead(operation,role)) return Promise.reject(new Error('Operation is not admitted to the read worker'))
    if (this.closed) return Promise.reject(new Error('Read worker pool is closed'))
    if (signal?.aborted) return Promise.reject(signal.reason)
    if (this.queue.length >= this.maxQueue || this.queue.filter(job=>job.sessionId===sessionId).length >= this.maxPerSession) {
      const now=this.diagnostics?.now()
      this.diagnostics?.record('read_queue',now,'error')
      return Promise.reject(new Error('Read worker queue is full'))
    }
    const id = randomUUID()
    const frame = JSON.stringify({id, request: {operation, session_id: sessionId, role, arguments: arguments_}}) + '\n'
    if (Buffer.byteLength(frame, 'utf8') > MAX_FRAME) return Promise.reject(new Error('Read request exceeds byte budget'))
    return new Promise((resolve, reject) => {
      const job = {id, frame, sessionId, signal, resolve, reject, slot: null, timer: null, done: false,
        queuedAt:this.diagnostics?.now(), startedAt:undefined}
      job.abort = () => {
        if (job.done) return
        if (job.slot?.job === job) this.fail(job.slot, signal.reason ?? new Error('Read cancelled'), 'cancelled')
        else {
          const index = this.queue.indexOf(job)
          if (index >= 0) this.queue.splice(index, 1)
          this.finish(job, signal.reason ?? new Error('Read cancelled'), undefined, 'cancelled')
        }
      }
      signal?.addEventListener('abort', job.abort, {once: true})
      job.timer = setTimeout(() => {
        if (job.slot?.job === job) this.fail(job.slot, new Error('Read worker timed out'), 'timeout')
        else {
          const index = this.queue.indexOf(job)
          if (index >= 0) this.queue.splice(index, 1)
          this.finish(job, new Error('Read worker timed out in queue'), undefined, 'timeout')
        }
      }, this.timeoutMs)
      job.timer.unref?.()
      this.queue.push(job)
      this.drain()
    })
  }

  drain() {
    if (this.closed) return
    // Per-session ordering keeps later reads from observing an earlier state
    // simply because a different worker happened to run first. Other roots
    // can still use free workers while a session is busy.
    const active = new Set(this.slots.filter(slot=>slot.job).map(slot=>slot.job.sessionId))
    for (const slot of this.slots) {
      if (!this.queue.length) break
      if (slot.job) continue
      const index=this.queue.findIndex(job=>!active.has(job.sessionId))
      if(index<0)break
      if (!slot.child) this.start(slot)
      const [job] = this.queue.splice(index,1)
      slot.job = job
      job.slot = slot
      active.add(job.sessionId)
      this.diagnostics?.record('read_queue',job.queuedAt)
      job.startedAt=this.diagnostics?.now()
      slot.child.stdin.write(job.frame, error => { if (error && slot.job === job) this.fail(slot, new Error('Read worker input failed')) })
    }
  }

  finish(job, error, value, outcome = error ? 'error' : 'ok') {
    if (job.done) return
    job.done = true
    this.diagnostics?.record(job.startedAt===undefined?'read_queue':'read_execution',job.startedAt??job.queuedAt,outcome)
    clearTimeout(job.timer)
    job.signal?.removeEventListener('abort', job.abort)
    if (error) job.reject(error)
    else job.resolve(value)
  }

  fail(slot, error, outcome = 'error') {
    const child = slot.child, job = slot.job
    const workerPid = slot.workerPid
    slot.child = null
    slot.job = null
    slot.buffer = ''
    slot.workerPid = null
    // Windows venv launchers may create a second Python process. Close its
    // input and terminate the reported interpreter as well as the launcher.
    child?.stdin.destroy()
    if (process.platform === 'win32' && workerPid && workerPid !== child?.pid) {
      try { process.kill(workerPid) } catch { /* already exited */ }
    }
    child?.kill()
    if (job) this.finish(job, error, undefined, outcome)
    this.drain()
  }

  close() {
    if (this.closed) return
    this.closed = true
    for (const job of this.queue.splice(0)) this.finish(job, new Error('Read worker pool closed'), undefined, 'interrupted')
    for (const slot of this.slots) this.fail(slot, new Error('Read worker pool closed'), 'interrupted')
  }
}
