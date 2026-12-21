// node validation/client-sdk-im.cjs 或 electron validation/client-sdk-im.cjs。
// 注册临时测试账号并在目标 Reactor 数据库中保留群和消息。
const assert = require('node:assert/strict')
const { randomUUID } = require('node:crypto')
const { setTimeout: delay } = require('node:timers/promises')
const dgram = require('node:dgram')
const path = require('node:path')

// A round-trip barrier after the first chunk proves this is truly duplex.
// Neither the local write FIN nor the rest of the response exists at that point.
async function exerciseStreams(client) {
  const text = async stream => {
    const chunk = await stream.next()
    assert.equal(chunk.done, false)
    return chunk.value.toString()
  }
  const stream = client.openStream(1, 0, 'first', { timeoutMs: 10000 })
  assert.equal(await text(stream), 'echo: first')
  assert.equal(stream.writable, true)
  const payload = Buffer.alloc(16384, 0x61)
  for (let i = 0; i < 18; i++) {
    payload[0] = i
    stream.write(payload)
    const { value } = await stream.next()
    assert.ok(value.subarray(6).equals(payload), 'echo body changed')
  }
  stream.end('last')
  assert.equal(await text(stream), 'echo: last')
  assert.equal((await stream.next()).done, true)
  assert.throws(() => stream.write('closed'), /UploadClosed/)
  assert.equal((await client.stream(1, 0, 'prompt').collect()).toString(), 'echo: prompt')
  const oneWay = client.openStream(1, 0, 'start', { noResponse: true })
  oneWay.end('end')
  assert.equal((await oneWay.next()).done, true)
  const abort = new AbortController()
  const canceled = client.openStream(1, 0, 'abort', { signal: abort.signal })
  assert.equal(await text(canceled), 'echo: abort')
  const pending = canceled.next()
  abort.abort()
  await assert.rejects(pending, { name: 'AbortError' })
  for await (const chunk of client.openStream(1, 0, 'break')) {
    assert.equal(chunk.toString(), 'echo: break')
    break
  }
  await assert.rejects(client.stream(255, 255, 'missing').next(), { name: 'GatewayError' })
  await client.heartbeat()
  assert.equal((await client.ping('live')).toString(), 'live')
  console.log(JSON.stringify({ transport: client.transport, duplex: true, streamedBytes: 18 * payload.length, canceled: true }))
}

async function main() {
  const { Client, GatewayError } = await import('../bindings/node/client.mjs')
  const rawOptions = {
    host: '127.0.0.1', port: Number(process.env.SDK_RAW_PORT ?? 8443),
    serverName: 'localhost', caFile: process.env.SDK_CA ?? path.resolve(__dirname, '../server.crt'),
  }
  const wssOptions = {
    url: process.env.SDK_WSS_URL ?? 'wss://localhost:8444/lyune/v2',
    origin: 'http://localhost:5173',
  }
  const clients = []
  const json = value => Buffer.from(JSON.stringify(value))
  const suffix = randomUUID().slice(0, 8)
  const password = randomUUID()
  async function auth(c, username, action, secret = password) {
    const result = await c.authenticate(json({ action, username, password: secret }))
    assert.equal(result.routeKey, 0x11)
    assert.ok(result.destId > 0n)
    return { ...JSON.parse(result.body), destId: result.destId }
  }
  // This read-only login distinguishes the IM handler's denial from the Gateway's
  // startup rejection while the dedicated authentication route is handshaking.
  async function waitForAuthRoute(client) {
    const deadline = Date.now() + 10000
    while (true) {
      try {
        await auth(client, 'probe_' + suffix, 'login')
      } catch (e) {
        if (!(e instanceof GatewayError) || e.event.routeKey !== 0x12) throw e
        const reason = e.event.body.toString()
        if (reason === 'invalid username or password') return
        if (reason !== 'authentication service unavailable' || Date.now() >= deadline) throw e
        await delay(50)
        continue
      }
      throw new Error('Unexpected admission for an unregistered probe user')
    }
  }
  function command(c, session, type, fields = {}) {
    return c.request(1, 2, json({ token: session.token, type, ...fields }), { noResponse: type === 'typing' })
      .then(result => {
        if (result === null) return null
        const parsed = JSON.parse(result.body)
        assert.equal(parsed.ok, true, parsed.error)
        return parsed
      })
  }
  async function verifyPush(sender, senderSession, receiver, group, text) {
    let resolvePush, rejectPush
    const push = new Promise((resolve, reject) => { resolvePush = resolve; rejectPush = reject })
    const timer = setTimeout(() => rejectPush(new Error('PeerPushTimeout')), 8000)
    const onPush = m => {
      const data = JSON.parse(m.body)
      if (data.type === 'message' && data.message.text === text) resolvePush(data.message)
    }
    receiver.on('push', onPush)
    try {
      const [{ message }, delivered] = await Promise.all([
        command(sender, senderSession, 'send_message', { group_id: group.id, text }), push,
      ])
      assert.equal(delivered.id, message.id)
      return message.id
    } finally {
      clearTimeout(timer)
      receiver.off('push', onPush)
    }
  }
  try {
    // UDP sink accepts packets without handshaking. Only this deadline permits fallback.
    const sink = dgram.createSocket('udp4')
    await new Promise((resolve, reject) => { sink.once('error', reject); sink.bind(0, '127.0.0.1', resolve) })
    try {
      const fallback = await Client.connect({
        raw: { ...rawOptions, port: sink.address().port, timeoutMs: 150 }, wss: wssOptions,
      })
      clients.push(fallback)
      assert.equal(fallback.transport, 'wss')
      fallback.close()
    } finally { sink.close() }
    await assert.rejects(Client.connect({
      raw: { ...rawOptions, serverName: 'wrong-host.invalid' }, wss: wssOptions,
    }), { code: 'TlsHandshakeFailed' })
    if (process.env.SDK_UNTRUSTED_CA) {
      await assert.rejects(Client.connect({
        raw: { ...rawOptions, caFile: process.env.SDK_UNTRUSTED_CA }, wss: wssOptions,
      }), { code: 'TlsHandshakeFailed' })
    }
    const raw = await Client.connectRaw(rawOptions)
    clients.push(raw)
    const wss = await Client.connectWss(wssOptions)
    clients.push(wss)
    await waitForAuthRoute(raw)
    const name = 'sdk_raw_' + suffix
    const [a, b] = await Promise.all([auth(raw, name, 'register'), auth(wss, 'sdk_wss_' + suffix, 'register')])
    assert.notEqual(a.destId, b.destId)
    await Promise.all([exerciseStreams(raw), exerciseStreams(wss)])
    const login = await Client.connectWss(wssOptions)
    clients.push(login)
    assert.equal((await auth(login, name, 'login')).destId, a.destId)
    login.close()
    const bad = await Client.connectRaw(rawOptions)
    clients.push(bad)
    await assert.rejects(auth(bad, name, 'login', randomUUID()), e =>
      e instanceof GatewayError && e.event.routeKey === 0x12 && e.event.body.toString() === 'invalid username or password')
    bad.close()
    const controller = new AbortController()
    const abandoned = raw.request(1, 2, json({ type: 'list_groups', token: a.token }), { signal: controller.signal })
    controller.abort()
    await assert.rejects(abandoned, { name: 'AbortError' })
    const { group } = await command(raw, a, 'create_group', { name: 'SDK ' + suffix })
    await command(wss, b, 'join_group', { invite_code: group.invite_code })
    const ids = [
      await verifyPush(raw, a, wss, group, 'raw ' + suffix),
      await verifyPush(wss, b, raw, group, 'wss ' + suffix),
    ]
    assert.equal(await command(wss, b, 'typing', { group_id: group.id }), null)
    const [history, groups] = await Promise.all([
      command(raw, a, 'history', { group_id: group.id }), command(raw, a, 'list_groups'),
    ])
    for (const id of ids) assert.ok(history.messages.some(m => m.id === id))
    assert.ok(groups.groups.some(g => g.id === group.id))
    console.log(JSON.stringify({ runtime: process.versions.electron ?? process.version, process: process.type ?? 'node', group: group.id, ids, push: 'both directions', authFailure: true, fallback: true, invalidCertRejected: true }))
  } finally {
    for (const c of clients) c.close()
  }
}

if (process.versions.electron && process.type === 'browser') {
  const { app } = require('electron')
  app.whenReady().then(main).then(() => app.exit(0), e => { console.error(e); app.exit(1) })
} else {
  main().catch(e => { console.error(e); process.exitCode = 1 })
}
