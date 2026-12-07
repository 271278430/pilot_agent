import { constants, zstdCompressSync, zstdDecompressSync } from 'node:zlib'
import { decodeSeqRanges, KNOWN_SESSION_EVENT_TYPES } from '@deepseek-ai/dsh-session'
import { sessionFormatCatalog } from '@deepseek-ai/dsh-session-format-catalog'

// Native persistence writes one checksummed RFC 8878 frame per JSONL batch.
// Node's single-shot decoder can accept an incomplete trailing checksum and
// stops at the first frame. Establish physical bounds before decoding.
function frameEnd(bytes, start) {
  if (bytes.length - start < 5 || bytes.readUInt32LE(start) !== 0xfd2fb528)
    throw new Error('Invalid session frame header')
  const descriptor = bytes[start + 4]
  if (descriptor & 0x18) throw new Error('Reserved session frame flag')
  const single = !!(descriptor & 0x20)
  const sizeFlag = descriptor >>> 6
  const dictionary = [0, 1, 2, 4][descriptor & 3]
  const contentSize = sizeFlag ? 1 << sizeFlag : Number(single)
  let offset = start + 5 + Number(!single) + dictionary + contentSize
  let last
  do {
    if (offset + 3 > bytes.length) throw new Error('Truncated session frame')
    const block = bytes.readUIntLE(offset, 3)
    const type = (block >>> 1) & 3
    if (type === 3) throw new Error('Reserved session block type')
    last = block & 1
    offset += 3 + (type === 1 ? 1 : block >>> 3)
  } while (!last)
  if (descriptor & 4) offset += 4
  if (offset > bytes.length) throw new Error('Truncated session frame payload')
  return offset
}

function readLog(bytes) {
  if (!bytes.length) throw new Error('Empty session log')
  const compressed = bytes.length >= 4 && bytes.readUInt32LE(0) === 0xfd2fb528
  const frames = [], rows = []
  const decoder = new TextDecoder('utf-8', {fatal: true})
  for (let start = 0; start < bytes.length;) {
    const end = compressed ? frameEnd(bytes, start) : bytes.length
    const original = bytes.subarray(start, end)
    const plain = compressed ? zstdDecompressSync(original) : original
    if (!plain.length || plain.at(-1) !== 10) throw new Error('Incomplete session JSONL batch')
    const lines = decoder.decode(plain).slice(0, -1).split('\n')
    if (compressed && !frames.length && lines.length !== 1) throw new Error('Invalid session header frame')
    const first = rows.length
    for (const line of lines) rows.push(JSON.parse(line))
    frames.push({original, first, lines})
    start = end
  }
  return {compressed, frames, rows}
}

function validate([header, ...events]) {
  const restore = sessionFormatCatalog.createRestore(header, {recovery: 'strict', validation: 'current'})
  for (const event of events) restore.decodeRow(event)
  restore.finish()
}

const exactKeys = (object, keys) => object && typeof object === 'object'
  && Object.keys(object).length === keys.length && keys.every(key => Object.hasOwn(object, key))

// Only this exact, content-free single-node replacement was emitted by the old router.
function isScopeMask(row, close, events, firstSeq) {
  const {data, surfaceOp: op, sourceEventSeqs: sources} = row
  const message = data?.message
  if (row.type !== 'developer/message' || !exactKeys(data, ['turn','step','message'])
      || data.turn !== close.data.turn || data.step !== close.data.step
      || !exactKeys(message, ['source','content','role','id']) || message.role !== 'developer'
      || typeof message.id !== 'string' || !exactKeys(message.source, ['kind'])
      || message.source.kind !== 'pilot-scope' || !Array.isArray(message.content) || message.content.length
      || !exactKeys(op, ['op','startSeq','endSeq']) || op.op !== 'replace'
      || !Array.isArray(sources) || sources.length !== 1 || op.startSeq !== sources[0]
      || op.endSeq !== sources[0] || !Number.isInteger(sources[0])
      || sources[0] <= firstSeq || sources[0] >= close.seq) return false
  const target = events[sources[0]]
  return target?.surfaceOp === 'append' && ['user/message','assistant/message'].includes(target.type)
}

// An event coordinate may be stored in a later title, compaction, fork or
// plugin record. Decline the rewrite if somebody addresses a slot that moves.
function referencesMoved(value, moved, coordinate = false) {
  if (typeof value === 'number') return coordinate && moved.has(value)
  if (Array.isArray(value)) return value.some(child => referencesMoved(child, moved, coordinate))
  if (!value || typeof value !== 'object') return false
  return Object.entries(value).some(([key, child]) =>
    referencesMoved(child, moved, coordinate || /seq|offset|range|cut/i.test(key)))
}

function reorder(header, events) {
  const moved = new Set(), edits = new Map()
  let stepStart = -1, changed = 0
  for (let i = 0; i < events.length; i++) {
    const close = events[i]
    if (close.seq !== i) throw new Error('Unexpected session sequence')
    if (close.type === 'step/start') stepStart = i
    if (close.type !== 'step/end' || stepStart < 0) continue
    let next = i + 1
    if (events[next]?.type === 'turn/end' && events[next].data.turn === close.data.turn) next++
    // An ordinary seed terminator on an unseeded root has no inherited cut.
    if (header.isSeeded === false && events[next]?.type === 'session/end-seed'
        && exactKeys(events[next].data, [])) next++
    const masks = next
    while (next < events.length && isScopeMask(events[next], close, events, stepStart)) next++
    stepStart = -1
    if (next === masks) continue
    const ordered = [...events.slice(masks, next), ...events.slice(i, masks)]
    for (const [delta, event] of ordered.entries()) {
      const seq = i + delta
      if (events[seq].seq !== seq) throw new Error('Unexpected session sequence')
      moved.add(seq)
      edits.set(seq + 1, {...event, seq})
    }
    changed += next - masks
    i = next - 1
  }
  if (!changed) throw new Error('Unknown out-of-step session event')
  const firstMoved = moved.values().next().value
  for (const record of [header, ...events]) {
    const {seq, sourceEventSeqs, ...payload} = record
    if (sourceEventSeqs && decodeSeqRanges(sourceEventSeqs, seq).some(ref => moved.has(ref)))
      throw new Error('A moved session event is referenced')
    if (referencesMoved(payload, moved)) throw new Error('A moved session event is referenced')
    if (seq > firstMoved && !KNOWN_SESSION_EVENT_TYPES.has(record.type))
      throw new Error('Unknown session event after a moved slot')
  }
  return {edits, changed}
}

/** Verify a complete native V4 log. Return new bytes only for the known Pilot defect. */
export function repairScopeLog(bytes) {
  const {compressed, frames, rows} = readLog(bytes)
  const [header, ...events] = rows
  if (header.type !== 'session' || header.version !== 4) return {status: 'unsupported'}
  try {
    validate(rows)
    return {status: 'valid'}
  } catch (error) {
    if (error.message !== 'developer/message does not match an open turn and step') throw error
  }
  const {edits, changed} = reorder(header, events)
  const chunks = frames.map(({original, first, lines}) => {
    let dirty = false
    const updated = lines.map((line, i) => {
      const replacement = edits.get(first + i)
      if (!replacement) return line
      dirty = true
      return JSON.stringify(replacement)
    })
    if (!dirty) return original
    const plain = Buffer.from(updated.join('\n') + '\n')
    return compressed ? zstdCompressSync(plain, {params: {[constants.ZSTD_c_checksumFlag]: 1}}) : plain
  })
  const repaired = Buffer.concat(chunks)
  validate(readLog(repaired).rows)
  return {status: 'repaired', bytes: repaired, changed}
}
