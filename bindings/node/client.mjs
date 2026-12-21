import { EventEmitter } from 'node:events'
import { lookup } from 'node:dns/promises'
import native from './native.mjs'
import { Exchanges } from './stream.mjs'

const { RESPONSE, PUSH, REJECTED, RESET, WIRE, ACCEPTED, EPHEMERAL,
  CHUNK, END, STOPPED, PUSH_CHUNK, PUSH_END, OVERFLOW } = native.events
export const controls = native.controls
const SUBPROTOCOL = 'lyune.v2'
const MAX_BUFFERED_BYTES = 8 * 1024 * 1024

export class GatewayError extends Error {
  constructor(message, event) {
    super(message)
    this.name = 'GatewayError'
    this.event = event
    if (event?.kind === REJECTED) this.reason = event.body.toString('utf8')
  }
}

function deadline(ms) {
  if (!Number.isInteger(ms) || ms < 1 || ms > 0x7fffffff) throw new RangeError('Invalid timeoutMs')
  return ms
}

export class Client extends EventEmitter {
  #handle
  #socket
  #timer
  #pending = new Exchanges(id => this.#cancel(id))
  #connecting
  #closed = false
  #draining = false

  /** IPv4 address or hostname, TLS serverName, PEM CA file. */
  static async connectRaw({ host, port, serverName = host, caFile, timeoutMs = 5000 }) {
    const ms = deadline(timeoutMs)
    const client = new Client()
    // The deadline includes DNS. A late lookup cannot create a UDP socket after timeout.
    await client.#handshake(ms, 'QuicConnectTimeout', async () => {
      const { address } = await lookup(host, { family: 4 })
      if (client.#closed) return
      client.#handle = native.raw(address, port, serverName, caFile)
      client.#timer = setInterval(() => client.#poll(), 5)
      client.#poll()
    })
    return client
  }

  /** The host WebSocket implementation owns TLS verification and the Upgrade request. */
  static async connectWss({ url, origin, createWebSocket, timeoutMs = 5000 }) {
    if (new URL(url).protocol !== 'wss:') throw new Error('Expected a wss:// URL')
    const client = new Client()
    await client.#handshake(deadline(timeoutMs), 'WssConnectTimeout', () => {
      const ws = createWebSocket ? createWebSocket(url, SUBPROTOCOL) : new WebSocket(url,
        origin ? { protocols: [SUBPROTOCOL], headers: { Origin: origin } } : SUBPROTOCOL)
      client.#attachWebSocket(ws)
    })
    return client
  }

  #attachWebSocket(ws) {
    this.#socket = ws
    ws.binaryType = 'arraybuffer'
    ws.addEventListener('open', () => {
      if (this.#closed) return
      try {
        if (ws.protocol !== SUBPROTOCOL) throw new Error('WssSubprotocolMismatch')
        this.#handle = native.wss()
        this.#poll()
      } catch (e) { this.close(e) }
    })
    ws.addEventListener('message', ({ data }) => {
      if (this.#closed) return
      try {
        if (!(data instanceof ArrayBuffer)) throw new Error('Expected binary WebSocket message')
        native.feed(this.#handle, Buffer.from(data))
        this.#drain()
      } catch (e) { this.close(e) }
    })
    ws.addEventListener('error', () => this.close(new Error('WssConnectionFailed')))
    ws.addEventListener('close', ({ code }) => this.close(new Error('WssClosed (' + code + ')')))
  }

  /** Fall back only before a session is established, on a Raw connection deadline. */
  static async connect({ raw, wss }) {
    if (!raw) return Client.connectWss(wss)
    try { return await Client.connectRaw(raw) }
    catch (e) {
      if (!wss || e.code !== 'QuicConnectTimeout') throw e
      return Client.connectWss(wss)
    }
  }

  #handshake(ms, timeoutCode, start) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const e = new Error(timeoutCode)
        e.code = timeoutCode
        this.close(e)
      }, ms)
      this.#connecting = { resolve, reject, timer }
      Promise.resolve().then(start).catch(e => this.close(e))
    })
  }

  #poll() {
    if (this.#closed) return
    try {
      let failure, ready
      try { ready = native.poll(this.#handle) } catch (e) { failure = e }
      // A final response may already be queued when the peer closes the connection.
      this.#drain()
      if (failure) throw failure
      if (ready && this.#connecting) {
        clearTimeout(this.#connecting.timer)
        this.#connecting.resolve()
        this.#connecting = undefined
      }
    } catch (e) { this.close(e) }
  }

  get transport() { return this.#socket ? 'wss' : 'raw' }

  authenticate(body, options) {
    return this.#control(controls.AUTH_REQUEST, controls.AUTH_SUCCESS, body, options)
  }

  request(group, routeKey, body, options) {
    const mode = options?.noResponse ? 1 : 0
    return this.#call(() => native.request(this.#handle, 1, group, routeKey, mode, Buffer.from(body)), options)
  }

  /** Submit a one-way request, waiting for gateway admission or rejection. */
  send(group, routeKey, body, options) {
    return this.request(group, routeKey, body, { ...options, noResponse: true })
  }

  async ping(body = Buffer.alloc(0), options) {
    const reply = await this.#control(controls.PING, controls.PONG, body, options)
    return reply.body
  }

  async heartbeat(options) {
    const reply = await this.#control(controls.HEARTBEAT, controls.HEARTBEAT_ACK, Buffer.alloc(0), options)
    if (reply.body.length) throw new GatewayError('Unexpected heartbeat payload', reply)
  }

  /** A complete request with an incremental response. */
  stream(group, routeKey, body, options) {
    return this.openStream(group, routeKey, body, { ...options, endSend: true, noResponse: false })
  }

  /** A duplex service stream. The caller may read before ending the upload. */
  openStream(group, routeKey, first = Buffer.alloc(0),
    { endSend = false, noResponse = false, timeoutMs = 60000, signal } = {}) {
    this.#ready()
    const ms = deadline(timeoutMs)
    signal?.throwIfAborted()
    const id = native.openStream(this.#handle, group, routeKey, noResponse ? 1 : 0, endSend, Buffer.from(first))
    const stream = this.#pending.open(id, ms, signal, endSend, (body, final) => {
      this.#ready()
      native.writeStream(this.#handle, id, final, body)
      this.#flush()
    })
    this.#flush()
    return stream
  }

  /** Switch future incoming pushes between push and pushChunk events. */
  streamPushes(enabled = true) {
    this.#ready()
    native.streamPushes(this.#handle, enabled)
  }

  async bindChannel(channel, groupId, options) {
    const m = await this.#call(() => native.bindChannel(this.#handle, channel, groupId), options)
    if (m.dest !== 0 || m.routeKey !== controls.BIND_CHANNEL || m.body.length !== 9 ||
        m.body[0] !== channel || m.body.readBigUInt64BE(1) !== groupId)
      throw new GatewayError('Unexpected channel binding', m)
  }

  async unbindChannel(channel, options) {
    const m = await this.#call(() => native.unbindChannel(this.#handle, channel), options)
    if (m.dest !== 0 || m.routeKey !== controls.UNBIND_CHANNEL || m.body.length !== 1 || m.body[0] !== channel)
      throw new GatewayError('Unexpected channel release', m)
  }

  sendDatagram(channel, body) {
    this.#ready()
    native.sendDatagram(this.#handle, channel, Buffer.from(body))
    this.#flush()
  }

  #ready() {
    if (this.#closed || !this.#handle || this.#connecting) throw new Error('NotConnected')
    // Leave room for one maximum frame and control records. Fail the caller
    // before allocating a stream or queuing more bytes in the native core.
    if (this.#socket?.bufferedAmount > MAX_BUFFERED_BYTES - 128 * 1024)
      throw new Error('WssSendQueueFull')
  }

  async #control(code, expected, body, options) {
    const reply = await this.#call(() => native.control(this.#handle, code, Buffer.from(body)), options)
    if (reply?.dest !== 0 || reply.group !== 0 || reply.routeKey !== expected)
      throw new GatewayError('Unexpected control reply', reply)
    return reply
  }

  async #call(start, { timeoutMs = 8000, signal } = {}) {
    this.#ready()
    const ms = deadline(timeoutMs)
    signal?.throwIfAborted()
    const result = this.#pending.wait(start(), ms, signal)
    this.#flush()
    return result
  }

  #flush() {
    try { this.#drain() } catch (e) { this.close(e) }
  }

  #cancel(id) {
    try {
      native.cancel(this.#handle, id)
      this.#drain()
    } catch (e) { this.close(e) }
  }

  #drain() {
    // A listener may send or cancel synchronously while another event is being
    // dispatched. The outer loop already owns the queue and will flush it.
    if (this.#draining) return
    this.#draining = true
    try { this.#dispatch() }
    finally { this.#draining = false }
  }

  #dispatch() {
    while (!this.#closed) {
      const m = native.next(this.#handle)
      if (!m) return
      switch (m.kind) {
        case WIRE:
          if (this.#socket.bufferedAmount + m.body.length > MAX_BUFFERED_BYTES) throw new Error('WssSendQueueFull')
          this.#socket.send(m.body)
          break
        case PUSH:
        case PUSH_CHUNK:
        case PUSH_END:
          if (m.dest === 0) this.emit('control', m)
          else if (m.kind === PUSH) this.emit('push', m)
          else this.emit('pushChunk', { ...m, final: m.kind === PUSH_END })
          break
        case EPHEMERAL:
          if (m.channel !== undefined) this.emit('datagram', { channel: m.channel, body: m.body.subarray(m.payloadOffset) })
          this.emit('ephemeral', m.body)
          break
        case CHUNK:
        case END: this.#pending.receive(m.streamId, m.body, m.kind === END); break
        case STOPPED: this.#pending.stopped(m.streamId); break
        case RESPONSE: this.#pending.receive(m.streamId, m); break
        case ACCEPTED: this.#pending.receive(m.streamId, null); break
        case REJECTED: this.#pending.reject(m.streamId, new GatewayError('Gateway rejected request', m)); break
        case OVERFLOW:
        case RESET: {
          const error = new GatewayError(m.kind === OVERFLOW ? 'StreamBufferFull' : 'Stream reset (' + m.errorCode + ')', m)
          if (m.streamId & 1n) this.emit('pushError', error)
          else this.#pending.reject(m.streamId, error)
          break
        }
      }
    }
  }

  close(reason = new Error('ClientClosed')) {
    if (this.#closed) return
    this.#closed = true
    clearInterval(this.#timer)
    if (this.#connecting) {
      clearTimeout(this.#connecting.timer)
      this.#connecting.reject(reason)
      this.#connecting = undefined
    }
    this.#pending.close(reason)
    if (this.#handle) native.close(this.#handle)
    this.#socket?.close()
    this.emit('closed', reason)
  }
}
