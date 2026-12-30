// Invoked by run-client-sdk-im.sh with two Reactor processes and a trusted test CA.
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import fs from 'node:fs'
import path from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { Client, GatewayError } from '../bindings/node/client.mjs'

const [work, pid, secondPort] = process.argv.slice(2)
const configPath = path.join(work, 'named.json')
const logPath = path.join(work, 'named.log')
const config = JSON.parse(fs.readFileSync(configPath))
const clients = []
const username = 'realm_' + randomUUID().slice(0, 8)
const passwordA = randomUUID()
const passwordB = randomUUID()

async function waitForLog(marker, offset = 0) {
  for (let i = 0; i < 200; i++) {
    process.kill(Number(pid), 0)
    if (fs.readFileSync(logPath, 'utf8').slice(offset).includes(marker)) return
    await delay(50)
  }
  throw new Error('Missing gateway log entry: ' + marker)
}

async function reload(candidate, marker) {
  const offset = fs.readFileSync(logPath, 'utf8').length
  fs.writeFileSync(configPath + '.tmp', JSON.stringify(candidate))
  fs.renameSync(configPath + '.tmp', configPath)
  process.kill(Number(pid), 'SIGHUP')
  await waitForLog(marker, offset)
}

async function raw(serverName) {
  const c = await Client.connectRaw({
    host: '127.0.0.1', port: Number(process.env.SDK_RAW_PORT), serverName, caFile: process.env.SDK_CA,
  })
  clients.push(c)
  return c
}

function auth(client, action, password) {
  return client.authenticate(Buffer.from(JSON.stringify({ username, action, password })))
}

// A request can race background installation. Probe with side-effect-free echo
// while its backend handshake completes. Never retry an authentication or IM write.
async function readyEcho(c, group, key, text) {
  for (let i = 0; ; i++) {
    try {
      const reply = await c.request(group, key, Buffer.from(text))
      assert.equal(reply.body.toString(), 'echo: ' + text)
      return
    } catch (e) {
      if (i >= 100 || !(e instanceof GatewayError) || e.event.body.toString() !== 'backend unavailable') throw e
      await delay(50)
    }
  }
}

function wrongPassword(e) {
  return authFailure(e) && e.event.body.toString() === 'invalid username or password'
}

function authFailure(e) {
  return e instanceof GatewayError && e.event.routeKey === 0x12
}

try {
  await waitForLog('[BACKEND] transport ready')
  const a = await Client.connectWss({ url: process.env.SDK_WSS_URL, origin: 'http://localhost:5173' })
  clients.push(a)
  await assert.rejects(a.request(1, 0, Buffer.from('hello')), e =>
    e instanceof GatewayError && e.event.body.toString() === 'authentication required')
  await auth(a, 'register', passwordA)

  // B has its own endpoint, route key and database. Guest reuses B's backend.
  config.backends.second = {
    transport: 'quic', endpoints: [{ host: 'localhost', port: Number(secondPort) }],
    tls: { ...config.backends.reactor.tls },
  }
  const echo = { group: 1, route_key: 0, backend: 'second' }
  config.realms.push(
    { id: 65535, server_names: ['b.test', 'alias.test'], auth: 'optional', routes: [
      echo, { group: 9, route_key: 17, backend: 'second', handles: ['auth'] },
    ] },
    { id: 8, server_names: ['guest.test'], auth: 'disabled', routes: [echo] },
  )
  const incomplete = structuredClone(config)
  delete incomplete.backends.second.tls.client_certificate_file
  delete incomplete.backends.second.tls.client_private_key_file
  await reload(incomplete, 'configuration reload failed: InvalidBackendConfig')
  // The rejected batch must not affect the established session.
  await readyEcho(a, 1, 0, 'unchanged')
  await reload(config, '[RELOAD] applied')
  const b = await raw('b.test')
  await readyEcho(b, 1, 0, 'hello')
  await readyEcho(b, 9, 17, 'auth-route')
  await auth(b, 'register', passwordB)
  const alias = await raw('alias.test')
  await assert.rejects(auth(alias, 'login', passwordA), wrongPassword)
  await auth(alias, 'login', passwordB)
  const a2 = await raw('localhost')
  await assert.rejects(auth(a2, 'login', passwordB), wrongPassword)
  await auth(a2, 'login', passwordA)

  const guest = await raw('guest.test')
  await assert.rejects(auth(guest, 'login', passwordB), e =>
    authFailure(e) && e.event.body.toString() === 'authentication not configured')
  await readyEcho(guest, 1, 0, 'guest')
  await assert.rejects(async () => (await raw('unknown.test')).request(1, 0, Buffer.from('unknown')))
  await waitForLog('UnregisteredRealm')

  const changed = structuredClone(config)
  changed.realms[0].auth = 'optional'
  await reload(changed, 'configuration reload failed: RealmChanged')
  assert.equal((await a.request(1, 0, Buffer.from('alive'))).body.toString(), 'echo: alive')
  const fresh = await raw('localhost')
  await assert.rejects(fresh.request(1, 0, Buffer.from('hello')), e =>
    e instanceof GatewayError && e.event.body.toString() === 'authentication required')

  const query = "SELECT DISTINCT realm FROM sessions JOIN users ON users.id=sessions.user_id WHERE username='" + username + "'"
  for (const [db, realm] of [['im', 7], ['second', 65535]]) {
    assert.equal(execFileSync('sqlite3', [path.join(work, db + '.sqlite'), query], { encoding: 'utf8' }).trim(), String(realm))
  }
  console.log(JSON.stringify({ realms: [7, 65535, 8], distinctAuthRoutes: true, independentSQLite: true,
    crossPasswordRejected: true, modes: ['required', 'optional', 'disabled'], unknownSniRejected: true,
    reloadAdded: true, rejectedReloadPreservedPolicy: true }))
} finally {
  for (const c of clients) c.close()
}
