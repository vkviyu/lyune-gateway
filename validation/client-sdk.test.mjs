// Exercise the packaged API, including real Zig frame processing and Node-API.
// A controlled socket lets the test order STOP, FIN and late replies precisely.
import assert from 'node:assert/strict'
import test from 'node:test'
import { Client, GatewayError, controls } from '../zig-out/lib/client.mjs'
import native from '../zig-out/lib/native.mjs'
import { dataFrame, encodeEnvelope, openBytesFrame } from './support/wss-codec.mjs'

const open = (payload, final = false) => openBytesFrame(1, 1, 2, 1, payload, final)
const empty = Buffer.alloc(0)

class Socket extends EventTarget {
  protocol = 'lyune.v2'
  bufferedAmount = 0
  sent = []
  send(data) { this.sent.push(data) }
  close() {}
  receive(id, payload, fin = true, kind = 1) {
    const data = Uint8Array.from(encodeEnvelope(id, payload, fin, kind)).buffer
    this.dispatchEvent(new MessageEvent('message', { data }))
  }
}

async function harness(t) {
  const ws = new Socket()
  const client = await Client.connectWss({
    url: 'wss://localhost/lyune/v2',
    createWebSocket() {
      queueMicrotask(() => ws.dispatchEvent(new Event('open')))
      return ws
    },
  })
  t.after(() => client.close())
  return { client, ws }
}

test('low-level events own their data and preserve full 64-bit IDs', () => {
  const h = native.wss()
  try {
    assert.equal(native.poll(h), true)
    assert.equal(native.next(h), undefined)
    assert.throws(() => native.control(h, native.controls.PONG, empty), /InvalidClientControl/)
    assert.throws(() => native.bindChannel(h, 1, -1n))
    assert.throws(() => native.bindChannel(h, 1, 1n << 64n))
    assert.throws(() => native.sendDatagram(h, 8, empty))
    const id = native.bindChannel(h, 7, 0xfffffffffffffff1n)
    const event = native.next(h)
    assert.equal(event.kind, native.events.WIRE)
    assert.equal(event.streamId, id)
    native.cancel(h, id)
    native.next(h)
    assert.equal(event.body.readBigUInt64BE(event.body.length - 8), 0xfffffffffffffff1n)
  } finally { native.close(h) }
  assert.throws(() => native.next(h), /ClientClosed/)
})

test('the response can finish before the final upload', async t => {
  const { client, ws } = await harness(t)
  const s = client.openStream(1, 2, 'start')
  const first = s.next()
  await assert.rejects(s.next(), /ConcurrentStreamRead/)
  ws.receive(s.id, open('ab'), false)
  assert.equal((await first).value.toString(), 'ab')
  ws.receive(s.id, dataFrame('cd', true))
  assert.equal((await s.collect()).toString(), 'cd')
  assert.equal(s.writable, true)
  assert.throws(() => s.write(Buffer.alloc(65536)), /FrameBodyTooLarge/)
  s.end('late')
  assert.equal(s.writable, false)
  assert.equal(ws.sent[1][2], 1)
  assert.throws(() => s.write('extra'), /UploadClosed/)
})

test('STOP, reset, gateway rejection and admission have independent outcomes', async t => {
  const { client, ws } = await harness(t)
  const s = client.openStream(1, 2, 'prompt')
  ws.receive(s.id, empty, false, 3)
  assert.equal(s.writable, false)
  ws.receive(s.id, open('ok', true))
  assert.equal((await s.collect()).toString(), 'ok')
  const reset = client.stream(1, 2, 'a')
  ws.receive(reset.id, empty, false, 2)
  await assert.rejects(reset.next(), /Stream reset/)
  const rejected = client.stream(1, 2, 'b')
  ws.receive(rejected.id, openBytesFrame(0, 0, 0xf0, 1, 'busy'))
  await assert.rejects(rejected.next(), err => err instanceof GatewayError && err.reason === 'busy')
  const sent = client.send(1, 2, 'typing')
  ws.receive(ws.sent.at(-1).readBigUInt64BE(4), empty)
  assert.equal(await sent, null)
})

test('break, timeout and AbortSignal retire the affected exchange', async t => {
  const { client, ws } = await harness(t)
  const a = client.openStream(1, 2)
  ws.receive(a.id, open('ab'), false)
  for await (const chunk of a) {
    assert.equal(chunk.toString(), 'ab')
    break
  }
  assert.deepEqual(ws.sent.slice(1).map(m => m[1]), [2, 3])
  ws.receive(a.id, dataFrame('late', true))
  const abort = new AbortController()
  const s = client.stream(1, 2, '', { signal: abort.signal })
  const pending = s.next()
  abort.abort()
  await assert.rejects(pending, { name: 'AbortError' })
  const issued = ws.sent.length
  assert.throws(() => client.openStream(1, 2, '', { signal: abort.signal }), { name: 'AbortError' })
  assert.equal(ws.sent.length, issued)
  await assert.rejects(client.stream(1, 2, '', { timeoutMs: 5 }).next(), /RequestTimeout/)
})

test('bounded readers and a full WSS writer leave siblings usable', async t => {
  const { client, ws } = await harness(t)
  const healthy = client.stream(1, 2, 'sibling')
  const overflow = client.stream(1, 2, 'slow')
  ws.receive(overflow.id, open('first'), false)
  for (let i = 0; i < 128; i++) ws.receive(overflow.id, dataFrame('x'), false)
  await assert.rejects(overflow.next(), /StreamBufferFull/)
  const large = client.stream(1, 2, '')
  ws.receive(large.id, open('too large'), false)
  await assert.rejects(large.collect(4), /MessageTooLarge/)
  ws.bufferedAmount = 8 << 20
  await assert.rejects(client.request(1, 2, ''), /WssSendQueueFull/)
  ws.bufferedAmount = 0
  ws.receive(healthy.id, open('ok', true))
  assert.equal((await healthy.collect()).toString(), 'ok')
})

test('closing rejects outstanding reads and requests exactly once', async t => {
  const { client } = await harness(t)
  const pending = [client.request(1, 2, 'a'), client.openStream(1, 2).next()]
  client.close()
  client.close()
  await Promise.all(pending.map(p => assert.rejects(p, /ClientClosed/)))
})

test('reader uploads split at the frame limit and fail only the incomplete exchange', async t => {
  const { client, ws } = await harness(t)
  const s = client.openStream(1, 2, 'metadata')
  const data = Buffer.alloc(130000, 97)
  await s.sendFrom([data])
  const [, a, b, end] = ws.sent
  assert.equal(a.readUInt16BE(22), 65535)
  assert.deepEqual(Buffer.concat([a.subarray(24), b.subarray(24)]), data)
  assert.equal(end[2], 1)
  assert.equal(end[21], 1)
  assert.equal(s.writable, false)
  ws.receive(s.id, open('stored', true))
  assert.equal((await s.collect()).toString(), 'stored')
  const partial = client.openStream(1, 2)
  async function *broken() { yield 'start'; throw new Error('source failed') }
  await assert.rejects(partial.sendFrom(broken()), /source failed/)
  await assert.rejects(partial.next(), /source failed/)
  assert.deepEqual(ws.sent.slice(-2).map(m => m[1]), [2, 3])
})

test('gateway notices remain separate from complete and streaming business messages', async t => {
  const { client, ws } = await harness(t)
  const notices = []
  client.on('control', e => notices.push(e.routeKey))
  client.on('push', () => assert.fail('misrouted control'))
  client.on('pushChunk', () => assert.fail('misrouted control chunk'))
  ws.receive(1n, openBytesFrame(0, 0, controls.REDIRECT, 1, 'hint'))
  client.streamPushes()
  ws.receive(5n, openBytesFrame(0, 0, controls.KICK_OFF, 1, 'notice'))
  assert.deepEqual(notices, [controls.REDIRECT, controls.KICK_OFF])
})
