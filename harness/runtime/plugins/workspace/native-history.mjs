import { randomUUID } from 'node:crypto'
import { dshHomePath } from '@deepseek-ai/dsh-home-paths'
import { SessionFormatUnsupportedError, SessionPersistence, SessionPersistenceCorruptionError } from '@deepseek-ai/dsh-session-persistence'
import * as jsonl from '@deepseek-ai/dsh-session-persistence-jsonl'

export const name = 'pilot-session-history'

// Native API and streaming controllers relay storage messages to clients. Keep
// the validated error type, and put the backend diagnostic in the Host log.
function checked(promise, sessionId) {
  return promise.catch(error => {
    const corrupt = error instanceof SessionPersistenceCorruptionError
    if (!corrupt && !(error instanceof SessionFormatUnsupportedError)) throw error
    const reference = randomUUID()
    // The Web host does not attach an exporter to the Cordis logger. Its
    // process stderr goes to the owner's Host log, outside API/WS traffic.
    console.error('Session history diagnostic %s: %s', reference, String(error))
    const session = typeof sessionId === 'string' && /^[\w-]{1,160}$/.test(sessionId)
      ? ` for session "${sessionId}"` : ''
    const status = corrupt ? 'Stored history is corrupt' : 'Stored history has an unsupported format'
    const message = `${status}${session}. Check the local Host log for diagnostic ${reference}.`
    if (corrupt) throw new SessionPersistenceCorruptionError(message, { cause: error })
    throw new SessionFormatUnsupportedError(message)
  })
}

function publicHandle(handle) {
  const safe = promise => checked(promise, handle.id)
  return {
    id: handle.id, header: handle.header, access: handle.access,
    inheritedEventCount: handle.inheritedEventCount,
    read: (...args) => safe(handle.read(...args)),
    append: (...args) => safe(handle.append(...args)),
    flush: (...args) => safe(handle.flush(...args)),
    close: () => safe(handle.close()),
    [Symbol.asyncDispose]: () => safe(handle.close()),
  }
}

class PilotSessionHistory extends SessionPersistence {
  constructor(ctx, backend) {
    super(ctx)
    this.backend = backend
  }
  async create(header, options) {
    const handle = await checked(this.backend.create(header, options), header.id)
    return publicHandle(handle)
  }
  async open(id, access, options) {
    const handle = await checked(this.backend.open(id, access, options), id)
    return publicHandle(handle)
  }
  stat(id, options) { return checked(this.backend.stat(id, options), id) }
  list(options) { return checked(this.backend.list(options)) }
  flush() { return checked(this.backend.flush()) }
}

export async function apply(ctx, config) {
  const storage = ctx.isolate('sessionPersistence')
  await storage.plugin(jsonl, { root: dshHomePath('sessions'), ...config }).await()
  new PilotSessionHistory(ctx, storage.get('sessionPersistence'))
}
