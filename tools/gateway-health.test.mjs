import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmdirSync, unlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'

const script = fileURLToPath(new URL('./gateway-health.mjs', import.meta.url))
const now = Math.floor(Date.now() / 1000)

function health(worker, overrides = {}) {
  const fields = {
    node: 18, worker, workers: 2, request: 7, state: 'running', ready: true,
    routes: 2, installed: 2, ready_routes: 2, install_failures: 1,
    paused_routes: 0, flow_pauses: 6, recv_control: 0, rejected_streams: 4, terminal_overflows: 0,
    timestamp: now, sample: 12345678 + worker, pid: 2345, ...overrides,
  }
  return 'info: [HEALTH] ' + Object.entries(fields).map(([k, v]) => `${k}=${v}`).join(' ')
}

const batch = [
  'info: [METRICS] worker=0 clients=5 recv_slots=7/128 packets_dropped=18446744073709551615',
  'info: [METRICS] worker=1 clients=9 recv_slots=1/128',
  'info: [PEER_METRICS] worker=0 sent=2 refused=1 ready=2 inbound=1 prewarm_attempts=3',
  health(1),
  'info: [NATS_METRICS] worker=1 ready=1/2 streams=3 rejected=4 reconnects=1',
  health(0),
  `info: [SWIM_METRICS] node=18 active_peers=2 auth_failures=1 timestamp=${now} pid=2345`,
]

function run(status, lines, ...args) {
  const child = spawnSync(process.execPath, [script, ...args], {
    input: lines.join('\n') + '\n', encoding: 'utf8', timeout: 5000,
  })
  assert.ifError(child.error)
  assert.equal(child.status, status, child.stdout + child.stderr)
  return child.stdout
}

test('interleaved lines are assigned to their Worker and oversized counters stay exact', () => {
  const report = JSON.parse(run(0, batch, '--format', 'json', '--pid', '2345', '--request', '7', '-'))
  assert.equal(report.ready, true)
  assert.equal(report.workers[0].metrics.clients, 5)
  assert.equal(report.workers[0].metrics.packets_dropped, '18446744073709551615')
  assert.equal(report.workers[0].metrics.recv_slots_capacity, 128)
  assert.equal(report.workers[0].peer.inbound, 1)
  assert.equal(report.workers[0].nats, undefined)
  assert.equal(report.workers[1].nats.links, 2)
  assert.equal(report.workers[1].nats.ready, 1)
  assert.equal(report.swim.active_peers, 2)
})

test('Prometheus groups types and omits stale metrics', () => {
  const text = run(0, batch, '--format', 'prometheus')
  assert.equal(text.match(/# TYPE lyune_gateway_worker_clients gauge/g).length, 1)
  assert.match(text, /lyune_gateway_worker_packets_dropped_total\{node="18",worker="0"\} 18446744073709551615\n/)
  assert.match(text, /lyune_gateway_nats_reconnects_total\{node="18",worker="1"\} 1\n/)
  assert.match(text, /lyune_gateway_swim_auth_failures_total\{node="18"\} 1\n/)
  const stale = run(1, [health(0, { workers: 1, timestamp: now - 30 })], '--max-age', '5', '--format', 'prometheus')
  assert.match(stale, /lyune_gateway_ready 0\n/)
  assert.doesNotMatch(stale, /worker_ready/)
})

test('a newer incomplete snapshot supersedes earlier green results, even with unchanged request', () => {
  for (const tail of [
    [health(0)], [health(1, { request: 8 })], [batch[0]],
    ['info: [SHUTDOWN] worker 0 draining, up to 5000ms'],
    ['info: Starting Gateway on 127.0.0.1:8443'],
    ['info: [RELOAD] applied: 1 SNI name(s), 2 route(s) added'],
    ['info: [HEALTH] worker=0'], [health(1) + ' ready=true'],
  ]) run(1, [...batch, ...tail])
  run(0, [...batch, health(0, { request: 8 }), health(1, { request: 8 })], '--request', '8')
})

test('require a coherent, fresh and fully ready Worker set', () => {
  run(1, [])
  for (const change of [
    { node: 19 }, { request: 8 }, { pid: 2346 }, { workers: 3 }, { worker: 2 },
    { timestamp: now - 60 }, { timestamp: now + 600 }, { sample: 80000000 },
    { state: 'draining' }, { ready: false }, { installed: 1 }, { ready_routes: 1 },
    { routes: 3, installed: 3, ready_routes: 3 },
  ]) run(1, [health(0), health(1, change)])
  run(1, batch, '--pid', '777')
  run(1, batch, '--request', '8')
  const report = JSON.parse(run(1, [health(0), health(1, { ready: false })], '--format', 'json'))
  assert.equal(report.usable, true)
  assert.deepEqual(report.issues, ['Worker 1 not ready'])
})

test('optional telemetry from an old process is not carried into a fresh sample', () => {
  const lines = [...batch, health(0, { pid: 5678, request: 0 }), health(1, { pid: 5678, request: 0 })]
  const report = JSON.parse(run(0, lines, '--format', 'json'))
  assert.equal(report.swim, undefined)
  assert.equal(report.workers[0].peer, undefined)
  assert.equal(report.workers[1].nats, undefined)
})

test('file mode supports a single worker, detects read failures and rejects invalid options', () => {
  const dir = mkdtempSync(join(tmpdir(), 'lyune-health-'))
  const filename = join(dir, 'snapshot.log')
  writeFileSync(filename, health(0, { workers: 1, routes: 0, installed: 0, ready_routes: 0 }))
  try {
    assert.match(run(0, [], filename), /^ready node=18 pid=2345 workers=1 request=7/)
  } finally {
    unlinkSync(filename)
    rmdirSync(dir)
  }
  run(2, [], filename)
  run(2, batch, '--max-age', '0')
  run(2, batch, '--format', 'unknown')
})
