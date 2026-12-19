import { EventEmitter } from 'node:events'
import { createRequire } from 'node:module'
import { existsSync } from 'node:fs'
import { fileURLToPath } from 'node:url'
import { lookup } from 'node:dns/promises'

const packaged = fileURLToPath(new URL('./lyune_client.node', import.meta.url))
const native = createRequire(import.meta.url)(existsSync(packaged) ? packaged : '../../zig-out/lib/lyune_client.node')
const { RESPONSE, PUSH, REJECTED, RESET, WIRE, ACCEPTED, EPHEMERAL } = native.events
const SUBPROTOCOL = 'lyune.v2'
const MAX_BUFFERED_BYTES = 8 * 1024 * 1024

export class GatewayError extends Error {
  constructor(message, event) {
    super(message)
    this.name = 'GatewayError'
    this.event = event
  }
}

function deadline(ms) {
  if (!Number.isInteger(ms) || ms < 1 || ms > 0x7fffffff) throw new RangeError('Invalid timeoutMs')
  return ms
}

// Each promise owns a timer and an optional abort listener. Completion,
// cancellation and connection shutdown all release them through settle().
class PendingRequests {
  #entries = new Map()

  wait(id, ms, signal, cancelStream) {
    return new Promise((resolve, reject) => {
      const cancel = reason => {
        if (this.settle(id, null, reason)) cancelStream(id)
      }
      const onAbort = () => cancel(signal.reason)
      const timer = setTimeout(() => cancel(new Error('RequestTimeout')), ms)
      const cleanup = () => {
        clearTimeout(timer)
        signal?.removeEventListener('abort', onAbort)
      }
      this.#entries.set(id, { resolve, reject, cleanup })
      signal?.addEventListener('abort', onAbort, { once: true })
    })
  }

  settle(id, result, error) {
    const entry = this.#entries.get(id)
    if (!entry) return false
    this.#entries.delete(id)
    entry.cleanup()
    if (error !== undefined) entry.reject(error)
    else entry.resolve(result)
    return true
  }

  close(reason) {
    for (const id of this.#entries.keys()) this.settle(id, null, reason)
  }
}

export class Client extends EventEmitter {
  #handle
  #socket
  #timer
  #pending = new PendingRequests()
  #connecting
  #closed = false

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

  async authenticate(body, options) {
    const result = await this.#exchange(0, 0, 0x10, body, { ...options, noResponse: false })
    if (result?.dest !== 0 || result.group !== 0 || result.routeKey !== 0x11)
      throw new GatewayError('Unexpected authentication response', result)
    return result
  }

  request(group, routeKey, body, options) { return this.#exchange(1, group, routeKey, body, options) }

  async #exchange(dest, group, key, body, { noResponse = false, timeoutMs = 8000, signal } = {}) {
    if (this.#closed || !this.#handle || this.#connecting) throw new Error('NotConnected')
    const ms = deadline(timeoutMs)
    signal?.throwIfAborted()
    const id = native.request(this.#handle, dest, group, key, noResponse ? 1 : 0, Buffer.from(body))
    const result = this.#pending.wait(id, ms, signal, streamId => this.#cancel(streamId))
    try { this.#drain() } catch (e) { this.close(e) }
    return result
  }

  #cancel(id) {
    try {
      native.cancel(this.#handle, id)
      this.#drain()
    } catch (e) { this.close(e) }
  }

  #drain() {
    while (!this.#closed) {
      const m = native.next(this.#handle)
      if (!m) return
      switch (m.kind) {
        case WIRE:
          if (this.#socket.bufferedAmount + m.body.length > MAX_BUFFERED_BYTES) throw new Error('WssSendQueueFull')
          this.#socket.send(m.body)
          break
        case PUSH: this.emit('push', m); break
        case EPHEMERAL: this.emit('ephemeral', m.body); break
        case RESPONSE: this.#pending.settle(m.streamId, m); break
        case ACCEPTED: this.#pending.settle(m.streamId, null); break
        case REJECTED: this.#pending.settle(m.streamId, null, new GatewayError('Gateway rejected request', m)); break
        case RESET: this.#pending.settle(m.streamId, null, new GatewayError('Stream reset (' + m.errorCode + ')', m)); break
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
