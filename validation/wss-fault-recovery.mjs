#!/usr/bin/env node

// 自包含的 WSS 进程故障门禁。脚本独立启动 Reactor/Gateway，保留一条真实 WSS 会话
// 穿过 Reactor 停止与恢复，再强杀 Gateway、重启并重新登录；SQLite 与 Reactor 进程
// 在 Gateway 重启期间保留，用来验证 conn_token incarnation 不会碰撞。

import crypto from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'
import os from 'node:os'
import { spawn } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import { WssValidationClient, GatewayError, GatewayReset } from './wss-smoke.mjs'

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

const baseConfig = JSON.parse(fs.readFileSync(path.join(gatewayRoot, 'config/validation-im-macos.json'), 'utf8'))
baseConfig.runtime.workers = 1
for (const key of ['certificate_file', 'private_key_file']) {
  baseConfig.listeners.tls[key] = path.resolve(gatewayRoot, 'config', baseConfig.listeners.tls[key])
}
fs.writeFileSync(configPath, JSON.stringify(baseConfig, null, 2))

const reactorConfig = path.join(work, 'reactor.json')
fs.writeFileSync(reactorConfig, JSON.stringify({
  ...baseConfig.listeners.tls, listen: '127.0.0.1:9443', database_path: databasePath,
  echo_delay: '0s', presence_lease: '45s',
}))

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

let reactor = null
let gateway = null
let activeClient = null

try {
  reactor = startReactor()
  await waitForMarker(() => reactorLog, 'QUIC server listening', reactor)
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
    const failureStarted = Date.now()
    let failure = null
    try {
      await activeClient.command(activeSession.token, { type: 'list_groups' })
    } catch (error) {
      // An arbitrary decoder error or a client-side timeout does not prove
      // that the Gateway promptly rejected an unavailable backend.
      const rejected = error instanceof GatewayError &&
        ['backend unavailable', 'backend connection failed'].includes(error.message)
      if (!rejected && !(error instanceof GatewayReset)) throw error
      failure = error.message
    }
    const failureMS = Date.now() - failureStarted
    const stopToFailureMS = Date.now() - stoppedAt
    if (!failure) throw new Error(`cycle ${cycle}: request falsely succeeded while Reactor was stopped`)

    const oldReactorLogLength = reactorLog.length
    const recoveryStarted = Date.now()
    reactor = startReactor()
    await waitForMarker(() => reactorLog.slice(oldReactorLogLength), 'QUIC server listening', reactor)
    await retry(() => activeClient.command(activeSession.token, { type: 'list_groups' }), 20000)
    const recoveryMS = Date.now() - recoveryStarted
    reactorCycles.push({
      cycle,
      stop_to_failure_ms: stopToFailureMS,
      request_failure_ms: failureMS,
      failure,
      recovery_ms: recoveryMS,
    })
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
    reactor_cycles: reactorCycles,
    gateway_cycles: gatewayCycles,
    conn_token_incarnations: new Set(tokens).size,
  }))
} finally {
  activeClient?.close()
  await sleep(50)
  await stop(gateway).catch(() => undefined)
  await stop(reactor).catch(() => undefined)
  for (const child of children) child.kill('SIGKILL')
  fs.rmSync(work, { recursive: true, force: true })
}
