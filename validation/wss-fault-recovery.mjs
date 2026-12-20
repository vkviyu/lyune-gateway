#!/usr/bin/env node

// The same WSS session must survive service and broker outages. Only a
// gateway process restart requires the client to reconnect and authenticate.

import crypto from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'
import os from 'node:os'
import { execFileSync, spawn } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import { writeIMConfig } from './im-config.mjs'
import { WssValidationClient, GatewayError, GatewayReset } from './wss-smoke.mjs'

const mode = process.argv[2] ?? '--direct'
if (!['--direct', '--nats'].includes(mode)) throw new Error('Expected --direct or --nats')
const viaNats = mode === '--nats'
const reactorReady = viaNats ? 'NATS subscriptions ready' : 'QUIC server listening'
const gatewayRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const reactorRoot = path.resolve(gatewayRoot, 'validation/reactor/examples/im-sqlite')
const gatewayBinary = path.join(gatewayRoot, 'zig-out/bin/lyune_gateway')
const reactorBinary = process.env.LYUNE_REACTOR_BINARY || '/private/tmp/lyune-im-demo/lyune-reactor'
const suffix = crypto.randomBytes(5).toString('hex')
const username = `wss_fault_${suffix}`
const password = 'Wss-fault-valid-password-2026'
const work = fs.mkdtempSync(path.join(os.tmpdir(), 'lyune-wss-fault-'))
const configPath = path.join(work, 'gateway.json')
const databasePath = path.join(work, 'im.sqlite')

if (!fs.existsSync(gatewayBinary)) throw new Error(`missing Gateway binary: ${gatewayBinary}`)
if (!fs.existsSync(reactorBinary)) throw new Error(`missing Reactor binary: ${reactorBinary}; run ./run-im-demo.sh once or set LYUNE_REACTOR_BINARY`)

const reactorConfig = writeIMConfig({ gatewayFile: configPath, database: databasePath, nats: viaNats })
const brokerBinary = viaNats ? execFileSync('bash', [path.join(gatewayRoot, 'validation/nats-server.sh'), work],
  { encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] }).trim() : null
let brokerLog = ''
const children = new Set()
let reactorLog = ''
let gatewayLog = ''

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

function capture(child, sink) {
  child.stdout.on('data', (chunk) => sink(chunk.toString()))
  child.stderr.on('data', (chunk) => sink(chunk.toString()))
  children.add(child)
  child.once('exit', () => children.delete(child))
  return child
}

async function startBroker() {
  const offset = brokerLog.length
  const child = capture(spawn(brokerBinary, ['-a', '127.0.0.1', '-p', '4222'],
    { stdio: ['ignore', 'pipe', 'pipe'] }), (text) => { brokerLog += text })
  await waitForMarker(() => brokerLog.slice(offset), 'Server is ready', child)
  return child
}

function startReactor() {
  return capture(spawn(reactorBinary, ['--config', reactorConfig], { cwd: reactorRoot, stdio: ['ignore', 'pipe', 'pipe'] }), (text) => { reactorLog += text })
}

function startGateway() {
  return capture(spawn(gatewayBinary, ['server', '--config', configPath], {
    cwd: gatewayRoot,
    stdio: ['ignore', 'pipe', 'pipe'],
  }), (text) => { gatewayLog += text })
}

async function waitForMarker(read, marker, child, timeoutMS = 15000) {
  const deadline = Date.now() + timeoutMS
  while (Date.now() < deadline) {
    if (read().includes(marker)) return
    if (child.exitCode !== null) throw new Error(`process exited before marker ${marker}: ${read().slice(-2000)}`)
    await sleep(25)
  }
  throw new Error(`timeout waiting for marker ${marker}: ${read().slice(-2000)}`)
}

async function waitForExit(child, timeoutMS = 10000) {
  if (child.exitCode !== null || child.signalCode !== null) return
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("child process did not exit")), timeoutMS)
    child.once('exit', () => {
      clearTimeout(timer)
      resolve()
    })
  })
}

async function stop(child, signal = 'SIGINT', timeoutMS = 10000) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return
  child.kill(signal)
  try {
    await waitForExit(child, timeoutMS)
  } catch (error) {
    child.kill('SIGKILL')
    await waitForExit(child, 3000)
    if (signal === 'SIGKILL') throw error
  }
}

async function retry(action, timeoutMS = 15000) {
  const deadline = Date.now() + timeoutMS
  let lastError = null
  while (Date.now() < deadline) {
    try {
      return await action()
    } catch (error) {
      lastError = error
      await sleep(100)
    }
  }
  throw lastError ?? new Error('retry timeout')
}

function onlineTokens(log, destID) {
  const pattern = new RegExp(`presence online=true realm=0 dest_id=${destID} conn_token=([0-9A-Fa-f]+)`, 'g')
  return [...log.matchAll(pattern)].map((match) => match[1].toLowerCase())
}

// Arbitrary decoder failures and client timeouts are not valid rejections.
async function expectUnavailable(action) {
  const start = Date.now()
  try {
    await action()
  } catch (error) {
    const rejected = error instanceof GatewayError &&
      ['backend unavailable', 'backend connection failed'].includes(error.message)
    if (!rejected && !(error instanceof GatewayReset)) throw error
    return { failure: error.message, request_failure_ms: Date.now() - start }
  }
  throw new Error('request succeeded while its backend was unavailable')
}

let broker = null
let reactor = null
let gateway = null
let activeClient = null

try {
  if (viaNats) broker = await startBroker()
  reactor = startReactor()
  await waitForMarker(() => reactorLog, reactorReady, reactor)
  gateway = startGateway()
  await waitForMarker(() => gatewayLog, '[BACKEND] transport ready', gateway)
  await waitForMarker(() => gatewayLog, '[WSS] listener started', gateway)

  activeClient = new WssValidationClient()
  await activeClient.connect()
  let activeSession = await activeClient.authenticate(username, password, 'register')
  await activeClient.command(activeSession.token, { type: 'list_groups' })
  await retry(async () => {
    if (new Set(onlineTokens(reactorLog, activeSession.destID)).size < 1) {
      throw new Error('first lifecycle token not visible yet')
    }
  })

  const reactorCycles = []
  for (let cycle = 1; cycle <= 3; cycle += 1) {
    const stoppedAt = Date.now()
    await stop(reactor)
    const rejection = await expectUnavailable(() => activeClient.command(activeSession.token, { type: 'list_groups' }))
    const stopToFailureMS = Date.now() - stoppedAt

    const oldReactorLogLength = reactorLog.length
    const recoveryStarted = Date.now()
    reactor = startReactor()
    await waitForMarker(() => reactorLog.slice(oldReactorLogLength), reactorReady, reactor)
    await retry(() => activeClient.command(activeSession.token, { type: 'list_groups' }), 20000)
    const recoveryMS = Date.now() - recoveryStarted
    reactorCycles.push({
      cycle,
      stop_to_failure_ms: stopToFailureMS,
      ...rejection,
      recovery_ms: recoveryMS,
    })
  }

  const brokerCycles = []
  if (viaNats) {
    const command = (request) => activeClient.command(activeSession.token, request)
    const { group } = await command({ type: 'create_group', name: 'broker-recovery-' + suffix })
    const send = (text) => command({ type: 'send_message', group_id: group.id, text })
    // Keep both the browser session and the SQLite service alive across broker restarts.
    for (let cycle = 1; cycle <= 2; cycle++) {
      const gatewayOffset = gatewayLog.length
      const reactorOffset = reactorLog.length
      await stop(broker)
      await waitForMarker(() => gatewayLog.slice(gatewayOffset), '[NATS] reactor disconnected', gateway)
      const rejection = await expectUnavailable(() => send('offline-' + cycle))

      const started = Date.now()
      broker = await startBroker()
      await waitForMarker(() => gatewayLog.slice(gatewayOffset), '[NATS] reactor ready', gateway)
      await waitForMarker(() => reactorLog.slice(reactorOffset), reactorReady, reactor)
      const text = 'restored-' + cycle
      // Retry only read operations. A mutation is attempted exactly once.
      await retry(() => command({ type: 'list_groups' }))
      const [push, response] = await Promise.all([
        activeClient.waitForPush((event) => event.payload?.message?.text === text),
        send(text),
      ])
      const history = await command({ type: 'history', group_id: group.id })
      const id = response.message?.id
      if (!id || push.payload.message.id !== id || history.messages?.length !== cycle ||
          !history.messages.some((entry) => entry.id === id && entry.text === text) ||
          history.messages.some((entry) => entry.text.startsWith('offline-'))) {
        throw new Error('unexpected push or SQLite history after broker recovery')
      }
      brokerCycles.push({ cycle, ...rejection, recovery_ms: Date.now() - started, persisted: history.messages.length })
    }
  }

  const gatewayCycles = []
  for (let cycle = 1; cycle <= 2; cycle += 1) {
    const gatewayStoppedAt = Date.now()
    const closed = activeClient.waitForClose(10000)
    await stop(gateway, 'SIGKILL', 3000)
    const closeCode = await closed

    const oldGatewayLogLength = gatewayLog.length
    gateway = startGateway()
    await waitForMarker(() => gatewayLog.slice(oldGatewayLogLength), '[BACKEND] transport ready', gateway)
    await waitForMarker(() => gatewayLog.slice(oldGatewayLogLength), '[WSS] listener started', gateway)
    activeClient = new WssValidationClient()
    await activeClient.connect()
    activeSession = await activeClient.authenticate(username, password)
    await activeClient.command(activeSession.token, { type: 'list_groups' })
    gatewayCycles.push({
      cycle,
      transport_close_code: closeCode,
      relogin_ms: Date.now() - gatewayStoppedAt,
    })
  }

  const expectedIncarnations = gatewayCycles.length + 1
  await retry(async () => {
    if (new Set(onlineTokens(reactorLog, activeSession.destID)).size < expectedIncarnations) {
      throw new Error('all Gateway lifecycle tokens are not visible yet')
    }
  })
  const tokens = onlineTokens(reactorLog, activeSession.destID)
  if (new Set(tokens).size < expectedIncarnations) {
    throw new Error(`Gateway restart reused conn_token: ${JSON.stringify(tokens)}`)
  }

  console.log(JSON.stringify({
    ok: true,
    username,
    dest_id: activeSession.destID.toString(),
    backend: viaNats ? 'nats' : 'quic',
    reactor_cycles: reactorCycles,
    broker_cycles: brokerCycles,
    gateway_cycles: gatewayCycles,
    conn_token_incarnations: new Set(tokens).size,
  }))
} finally {
  activeClient?.close()
  await sleep(50)
  await stop(gateway).catch(() => undefined)
  await stop(reactor).catch(() => undefined)
  await stop(broker).catch(() => undefined)
  for (const child of children) child.kill('SIGKILL')
  fs.rmSync(work, { recursive: true, force: true })
}
