import { createHash, randomUUID } from 'node:crypto'
import { constants } from 'node:fs'
import { link, lstat, open, readdir, realpath, rename, unlink } from 'node:fs/promises'
import { basename, dirname, join, relative, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { Context } from '@deepseek-ai/cordis'
import * as jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'
import { repairScopeLog } from './session-repair.mjs'

const v4 = /^session\.v4\.jsonl(?:\.zstd)?$/
const future = /^session\.v([1-9]\d*)\.jsonl(?:\.zstd)?$/
const sha = bytes => createHash('sha256').update(bytes).digest('hex')

class Changed extends Error {}
class Unsupported extends Error {}

async function maybeStat(path) {
  try { return await lstat(path, { bigint: true }) }
  catch (error) { if (error.code === 'ENOENT') return undefined; throw error }
}

async function directory(path) {
  const st = await maybeStat(path)
  if (!st) return false
  if (!st.isDirectory() || relative(path, await realpath(path)) !== '') throw new Changed()
  return true
}

function sameFile(a, b) {
  return a && b && a.dev === b.dev && a.ino === b.ino && a.size === b.size &&
    a.mtimeNs === b.mtimeNs && a.ctimeNs === b.ctimeNs
}

async function snapshot(path) {
  const before = await maybeStat(path)
  if (!before?.isFile() || !await directory(dirname(path))) throw new Changed()
  const handle = await open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0))
  try {
    if (!sameFile(before, await handle.stat({ bigint: true }))) throw new Changed()
    const bytes = await handle.readFile()
    if (BigInt(bytes.length) !== before.size || !sameFile(before, await maybeStat(path))) throw new Changed()
    return { bytes, stat: before }
  } finally { await handle.close() }
}

async function syncDirectory(path) {
  if (process.platform === 'win32') return
  const handle = await open(path, 'r')
  try { await handle.sync() } finally { await handle.close() }
}

async function stage(dir, bytes) {
  const path = join(dir, `.pilot-scope-${randomUUID()}.tmp`)
  const handle = await open(path, 'wx', 0o600)
  try {
    try { await handle.writeFile(bytes); await handle.sync() } finally { await handle.close() }
  } catch (error) { await unlink(path); throw error }
  return path
}

async function saveOriginal(dir, bytes, digest) {
  const backup = join(dir, `pilot-scope-v1-${digest}.bak`)
  if (!await maybeStat(backup)) {
    const temp = await stage(dir, bytes)
    try {
      try { await link(temp, backup) }
      catch (error) { if (error.code !== 'EEXIST') throw error }
    } finally { await unlink(temp) }
    await syncDirectory(dir)
  }
  if (sha((await snapshot(backup)).bytes) !== digest) throw new Changed()
}

async function selectedV4(dir) {
  const names = await readdir(dir)
  const targets = names.filter(name => v4.test(name))
  if (!targets.length) return
  if (targets.length !== 1 || names.some(name => Number(future.exec(name)?.[1]) > 4)) throw new Unsupported()
  return join(dir, targets[0])
}

// An already-running Host can retain in-memory projections. Apply is an offline
// maintenance operation. The official query index separately tracks file revisions.
async function invalidateProjection(home, id) {
  const stores = join(home, 'storages')
  if (!await directory(stores)) return
  const domain = join(stores, 'session_projcache')
  const table = join(domain, 'sessions')
  if (!await directory(domain) || !await directory(table)) {
    // Legacy whole-unit data can bootstrap a new per-record domain. Never
    // accidentally resurrect a stale checkpoint or erase the other sessions.
    if (await maybeStat(join(stores, 'session_projcache.json'))) throw new Unsupported()
    return
  }
  // The official per-record backend refuses keys outside this alphabet.
  if (!/^[A-Za-z0-9_-]+$/.test(id)) return
  const path = join(table, id + '.json')
  const st = await maybeStat(path)
  if (!st) return
  if (!st.isFile() || st.isSymbolicLink()) throw new Changed()
  await unlink(path)
  await syncDirectory(table)
}

async function commit(home, service, path, original, result) {
  const dir = dirname(path)
  const id = basename(dir).replace(/~([0-9A-F]{4})/g, (_, code) => String.fromCharCode(parseInt(code, 16)))
  // The pinned backend exposes its own kernel lease here. Its public write
  // handle takes the same lease but rejects this damaged log before returning.
  // Refuse writes if an upgraded backend removes the primitive.
  if (typeof service.acquireLease !== 'function') throw new Unsupported()
  const lease = await service.acquireLease(id, undefined, dir)
  try {
    const registered = await service.stat(id)
    if (registered?.header.id !== id || !registered.location?.path ||
        relative(path, registered.location.path) !== '' || await selectedV4(dir) !== path) throw new Changed()
    const digest = sha(original.bytes)
    const verify = async () => {
      const now = await snapshot(path)
      if (!sameFile(original.stat, now.stat) || sha(now.bytes) !== digest) throw new Changed()
    }
    await verify()
    await saveOriginal(dir, original.bytes, digest)
    const temp = await stage(dir, result.bytes)
    let published = false
    try {
      const staged = await snapshot(temp)
      if (!staged.bytes.equals(result.bytes) || repairScopeLog(staged.bytes).status !== 'valid') throw new Changed()
      // Invalidate before publishing. A crash here merely evicts derived data;
      // it cannot leave the new history paired with an old durable checkpoint.
      await invalidateProjection(home, id)
      if (await selectedV4(dir) !== path) throw new Changed()
      await verify()
      await rename(temp, path)
      published = true
      await syncDirectory(dir)
      if (!(await snapshot(path)).bytes.equals(result.bytes)) throw new Changed()
    } finally { if (!published) await unlink(temp) }
  } finally { await lease.release() }
}

/** Inspect or repair the canonical V4 artifacts of one Harness home. Counts only. */
export async function repairStoredSessions(home, { apply = false } = {}) {
  const counts = { scanned: 0, valid: 0, repairable: 0, repaired: 0, unsupported: 0,
    busy: 0, conflicts: 0, failed: 0, changed: 0 }
  if (typeof home !== 'string' || !home || typeof apply !== 'boolean') throw new TypeError('Invalid maintenance options')
  const base = resolve(home), sessions = join(base, 'sessions')
  const backends = new Map()
  const record = error => {
    if (error instanceof Unsupported) counts.unsupported++
    else if (error instanceof Changed || error.code === 'ENOENT') counts.conflicts++
    else if (error.name === 'SessionAlreadyOwnedError' || error.code === 'SESSION_ALREADY_OWNED') counts.busy++
    else counts.failed++
  }
  try {
    if (!await directory(base) || !await directory(sessions)) return counts
    for (const project of await readdir(sessions, { withFileTypes: true })) {
      if (project.name !== '_no-cwd' && !/^--.+--$/.test(project.name)) continue
      const parent = join(sessions, project.name)
      if (!await directory(parent)) continue
      for (const entry of await readdir(parent, { withFileTypes: true })) {
        if (!entry.isDirectory() && !entry.isSymbolicLink()) continue
        try {
          const dir = join(parent, entry.name)
          if (!await directory(dir)) continue
          const path = await selectedV4(dir)
          if (!path) continue
          counts.scanned++
          const original = await snapshot(path)
          const result = repairScopeLog(original.bytes)
          if (result.status === 'valid') { counts.valid++; continue }
          if (result.status === 'unsupported') throw new Unsupported()
          if (result.status !== 'repaired' || !Buffer.isBuffer(result.bytes) ||
              !Number.isSafeInteger(result.changed) || result.changed < 1) throw new Error('Invalid repair result')
          counts.repairable++
          if (!apply) continue
          const compression = path.endsWith('.zstd') ? 'zstd' : 'none'
          if (!backends.has(compression)) {
            const ctx = new Context()
            const fork = ctx.plugin(jsonl, { root: sessions, compression })
            backends.set(compression, { ctx, fork })
            await fork.await()
          }
          await commit(base, backends.get(compression).ctx.sessionPersistence, path, original, result)
          counts.repaired++
          counts.changed += result.changed
        } catch (error) { record(error) }
      }
    }
  } catch (error) { record(error) }
  finally { for (const { fork } of backends.values()) await fork.dispose() }
  return counts
}

if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  const args = process.argv.slice(2)
  if (args.length > 1 || (args.length === 1 && args[0] !== '--apply')) {
    process.stderr.write('Usage: node harness/runtime/session-repair-store.mjs [--apply]\n')
    process.exitCode = 2
  } else {
    try {
      const home = fileURLToPath(new URL('../../.local/harness-web', import.meta.url))
      const counts = await repairStoredSessions(home, { apply: args.length === 1 })
      process.stdout.write(JSON.stringify(counts) + '\n')
      if (counts.failed || counts.busy || counts.conflicts || counts.unsupported) process.exitCode = 1
    } catch {
      process.stderr.write('Session maintenance could not finish.\n')
      process.exitCode = 1
    }
  }
}
