// Run from the native interop test with an isolated gateway and test CA.
import assert from 'node:assert/strict'
import { once } from 'node:events'
import { setTimeout as delay } from 'node:timers/promises'
import { Client, GatewayError } from '../bindings/node/client.mjs'

const room = 124n
const signal = AbortSignal.timeout(10000)

async function bind(client, channel) {
  // Admission propagates asynchronously from the Go peer to each worker.
  for (;;) {
    try { return await client.bindChannel(channel, room, { signal }) }
    catch (error) {
      if (!(error instanceof GatewayError) || error.event.body.toString() !== 'not a member of that group') throw error
      await delay(5, undefined, { signal })
    }
  }
}

async function forward(from, to, channel, expected, text) {
  const incoming = once(to, 'datagram', { signal })
  from.sendDatagram(channel, text)
  const [packet] = await incoming
  assert.equal(packet.channel, expected)
  assert.equal(packet.body.toString(), text)
}

function receiveMulticast(client) {
  client.streamPushes()
  return new Promise((resolve, reject) => {
    const chunks = []
    client.on('pushError', reject)
    client.on('pushChunk', event => {
      chunks.push(event.body)
      if (event.final) resolve({ dest: event.dest, chunks })
    })
    signal.addEventListener('abort', () => reject(signal.reason), { once: true })
  })
}

const raw = await Client.connectRaw({ host: '127.0.0.1', port: Number(process.argv[2]),
  serverName: 'localhost', caFile: process.env.SDK_CA })
let wss
try {
  wss = await Client.connectWss({ url: process.env.SDK_WSS_URL, origin: 'http://localhost:5173' })
  await Promise.all([raw.authenticate([0, 0]), wss.authenticate([0, 1])])
  await raw.request(1, 0, 'authenticated')
  await Promise.all([bind(raw, 2), bind(wss, 6)])
  await forward(raw, wss, 2, 6, 'position')
  await forward(wss, raw, 6, 2, 'cursor')
  const [a, b] = await Promise.all([
    receiveMulticast(raw), receiveMulticast(wss), raw.request(1, 0, 'bound'),
  ])
  for (const { dest, chunks } of [a, b]) {
    assert.equal(dest, 3)
    assert.ok(chunks.length > 2)
    assert.deepEqual(Buffer.concat(chunks), Buffer.from('room-update'.repeat(9000)))
  }
  await Promise.all([raw.unbindChannel(2), wss.unbindChannel(6)])
  console.log(JSON.stringify({ datagrams: 'raw <-> wss', channels: [2, 6], multicastBytes: 99000 }))
} finally {
  raw.close()
  wss?.close()
}
