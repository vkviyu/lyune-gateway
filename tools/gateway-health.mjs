// Read one gateway's stderr stream. Never signal a process or open a listener.
import { createReadStream } from 'node:fs'
import { createInterface } from 'node:readline'
import { parseArgs } from 'node:util'

const usage = 'node tools/gateway-health.mjs [--format health|json|prometheus] [--max-age seconds] [--pid pid] [--request id] [file|-]'
const maxSkewSeconds = 10
const required = 'node worker workers request routes installed ready_routes timestamp sample pid'.split(' ')
const counters = new Set((
  'install_failures flow_pauses rejected_streams terminal_overflows client_udp_rejected datagrams_in ' +
  'datagrams_dropped push_refused packets_enqueued packets_dropped messages_enqueued messages_dropped ' +
  'sent refused prewarm_attempts rejected no_responders reconnects decode_failures auth_failures ' +
  'address_mismatches refutations buddy_notifications sync_chunks_received'
).split(' '))

// Preserve full u64 counters in both output formats. Never import arbitrary
// log fields as metric names, label values or free-form diagnostic strings.
const groups = {
  HEALTH: 'routes installed ready_routes install_failures paused_routes flow_pauses recv_control rejected_streams terminal_overflows',
  METRICS: 'clients exchanges frame_spills inflight_routes inflight_auth backend_connections pending_backend_failures client_udp_pending client_udp_peak client_udp_rejected datagrams_in datagrams_dropped push_sessions push_refused packets_enqueued packets_dropped messages_enqueued messages_dropped',
  PEER_METRICS: 'sent refused inbound ready prewarm_attempts',
  NATS_METRICS: 'streams waiting incoming outgoing rejected no_responders reconnects',
  SWIM_METRICS: 'active_peers health_multiplier decode_failures auth_failures address_mismatches refutations buddy_notifications sync_chunks_received',
}

function uint(value) {
  if (!/^(0|[1-9]\d{0,19})$/.test(value) || BigInt(value) > 0xffff_ffff_ffff_ffffn) return undefined
  return Number.isSafeInteger(Number(value)) ? Number(value) : value
}

function metrics(tag, fields) {
  const data = {}
  for (const name of groups[tag].split(' ')) {
    const value = uint(fields[name])
    if (value !== undefined) data[name] = value
  }
  const pair = tag === 'NATS_METRICS' ? fields.ready : tag === 'METRICS' ? fields.recv_slots : undefined
  if (pair) {
    const [a, b, extra] = pair.split('/')
    if (extra === undefined && uint(a) !== undefined && uint(b) !== undefined) {
      const [used, capacity] = tag === 'NATS_METRICS' ? ['ready', 'links'] : ['recv_slots_used', 'recv_slots_capacity']
      data[used] = uint(a)
      data[capacity] = uint(b)
    }
  }
  return data
}

function health(fields) {
  const row = {}
  for (const key of required) {
    row[key] = uint(fields[key])
    if (row[key] === undefined) return null
  }
  if (row.node > 65535 || !row.pid || !row.workers || row.workers > 256 || row.worker >= row.workers ||
      !Number.isSafeInteger(row.timestamp) || !['configured', 'running', 'draining', 'stopped'].includes(fields.state) ||
      !['true', 'false'].includes(fields.ready)) return null
  const ready = fields.ready === 'true' && fields.state === 'running' &&
    row.ready_routes === row.routes && row.installed === row.routes
  return { ...row, ...metrics('HEALTH', fields), state: fields.state, ready }
}

function parseRecord(payload) {
  const fields = Object.create(null)
  for (const token of payload.trim().split(/\s+/)) {
    const [key, value, extra] = token.split('=')
    if (extra !== undefined || !value || Object.hasOwn(fields, key)) return {}
    fields[key] = value
  }
  return fields
}

async function snapshot(input, options) {
  // Within a Worker, METRICS and optional PEER precede HEALTH, then NATS
  // follows. Different Workers' lines can interleave in any order.
  const pending = new Map()
  const workers = new Map()
  let batch, swim, invalid
  for await (const line of createInterface({ input, crlfDelay: Infinity })) {
    const text = line.replace(/^(?:info|warning|error)(?:\([^)]*\))?:\s*/, '')
    if (/^(?:Starting Gateway on |\[SHUTDOWN\]|\[RELOAD\] applied:|Gateway worker \d+ stopped:)/.test(text)) {
      workers.clear()
      pending.clear()
      batch = swim = undefined
      invalid = 'waiting for a new snapshot'
      continue
    }
    const match = /^\[(HEALTH|METRICS|PEER_METRICS|NATS_METRICS|SWIM_METRICS)\]\s*(.*)$/.exec(text)
    if (!match) continue
    const [, tag, payload] = match
    const fields = parseRecord(payload)
    const id = uint(fields.worker)
    if (tag === 'SWIM_METRICS') {
      swim = { node: uint(fields.node), pid: uint(fields.pid), timestamp: uint(fields.timestamp), data: metrics(tag, fields) }
      continue
    }
    if (id === undefined || id >= 256) {
      invalid = 'invalid Worker identifier'
      workers.clear()
      pending.clear()
      batch = undefined
      continue
    }
    if (tag === 'METRICS') {
      pending.set(id, { metrics: metrics(tag, fields) })
    } else if (tag === 'PEER_METRICS') {
      if (pending.has(id)) pending.get(id).peer = metrics(tag, fields)
    } else if (tag === 'NATS_METRICS') {
      if (workers.has(id) && !pending.has(id)) workers.get(id).nats = metrics(tag, fields)
    } else {
      const row = health(fields)
      if (!row) {
        invalid = 'invalid HEALTH record'
        workers.clear()
        pending.clear()
        batch = undefined
        continue
      }
      // request only changes on SIGUSR1. Periodic snapshots reuse it.
      if (!batch || ['node', 'pid', 'request', 'workers'].some(k => batch[k] !== row[k]) ||
          workers.has(id) || Math.abs(row.timestamp - batch.timestamp) > maxSkewSeconds ||
          Math.abs(row.sample - batch.sample) > maxSkewSeconds * 1e6) {
        workers.clear()
        batch = row
      }
      invalid = undefined
      workers.set(id, { ...row, ...pending.get(id) })
      pending.delete(id)
    }
  }

  const now = Math.floor(Date.now() / 1000)
  const rows = [...workers.values()].sort((a, b) => a.worker - b.worker)
  const issues = []
  if (!batch) issues.push(invalid ?? 'no HEALTH records')
  if (pending.size || (batch && rows.length !== batch.workers)) issues.push('incomplete Worker snapshot')
  if (options.pid !== undefined && options.pid !== batch?.pid) issues.push('unexpected pid')
  if (options.request !== undefined && options.request !== batch?.request) issues.push('unexpected request')
  const fresh = ts => Number.isSafeInteger(ts) && ts <= now && now - ts <= options.maxAge
  if (rows.some(row => !fresh(row.timestamp))) issues.push('stale or future snapshot')
  if (rows.some(row => row.routes !== batch.routes)) issues.push('inconsistent route catalogs')
  const usable = issues.length === 0
  for (const row of rows) {
    if (!row.ready) issues.push(`Worker ${row.worker} not ready`)
  }
  const result = {
    ready: !issues.length, usable, issues, node: batch?.node, pid: batch?.pid, request: batch?.request,
    expected_workers: batch?.workers, workers: rows,
  }
  if (batch && swim && swim.node === batch.node && swim.pid === batch.pid && fresh(swim.timestamp) &&
      Math.abs(swim.timestamp - batch.timestamp) <= maxSkewSeconds) result.swim = swim.data
  return result
}

function prometheus(report) {
  const samples = new Map()
  function add(name, value, labels = '', counter = false) {
    const key = `lyune_gateway_${name}${counter ? '_total' : ''}`
    if (!samples.has(key)) samples.set(key, [`# TYPE ${key} ${counter ? 'counter' : 'gauge'}`])
    samples.get(key).push(`${key}${labels} ${value}`)
  }
  function emit(prefix, values, labels) {
    for (const [key, value] of Object.entries(values ?? {})) add(prefix + key, value, labels, counters.has(key))
  }
  add('ready', Number(report.ready))
  add('snapshot_usable', Number(report.usable))
  if (report.usable) {
    for (const row of report.workers) {
      const labels = `{node="${row.node}",worker="${row.worker}"}`
      add('worker_ready', Number(row.ready), labels)
      add('worker_timestamp_seconds', row.timestamp, labels)
      emit('worker_', metrics('HEALTH', row), labels)
      emit('worker_', row.metrics, labels)
      emit('peer_', row.peer, labels)
      emit('nats_', row.nats, labels)
    }
    emit('swim_', report.swim, `{node="${report.node}"}`)
  }
  return [...samples.values()].flat().join('\n')
}

async function main() {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      format: { type: 'string', default: 'health' }, 'max-age': { type: 'string', default: '90' },
      pid: { type: 'string' }, request: { type: 'string' }, help: { type: 'boolean', short: 'h' },
    },
  })
  if (values.help) return console.log(usage)
  const maxAge = uint(values['max-age'])
  const pid = uint(values.pid)
  const request = uint(values.request)
  if (positionals.length > 1 || !['health', 'json', 'prometheus'].includes(values.format) ||
      !Number.isSafeInteger(maxAge) || !maxAge || (values.pid !== undefined && !pid) ||
      (values.request !== undefined && request === undefined)) throw new Error(usage)
  const file = positionals[0] ?? '-'
  const result = await snapshot(file === '-' ? process.stdin : createReadStream(file), { maxAge, pid, request })
  if (values.format === 'json') console.log(JSON.stringify(result))
  else if (values.format === 'prometheus') console.log(prometheus(result))
  else console.log(result.ready
    ? `ready node=${result.node} pid=${result.pid} workers=${result.workers.length} request=${result.request}`
    : `not ready — ${result.issues.join(', ')}`)
  process.exitCode = result.ready ? 0 : 1
}

main().catch(err => {
  console.error(err.message)
  process.exitCode = 2
})
