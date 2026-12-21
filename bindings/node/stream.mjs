import { setImmediate as yieldToIO } from 'node:timers/promises'

// A single response reader and an independent uploader. The registry owns
// timers and the native handle. No promises are created until a reader waits.
const MAX_FRAME = 65535
const MAX_QUEUED_CHUNKS = 128
const MAX_QUEUED_BYTES = 1024 * 1024
const DONE = Object.freeze({ value: undefined, done: true })

function createStream(id, endSend, { transmit, cancel, release }) {
  let writable = !endSend
  let ended = false
  let failure
  let pending
  const queue = []
  let bytes = 0

  function releaseIfDone() {
    if (ended && !writable) release()
  }

  function fail(error) {
    writable = false
    ended = true
    failure = error
    queue.length = 0
    bytes = 0
    pending?.reject(error)
    pending = undefined
  }

  function receive(body, final) {
    if (ended) return
    if (body !== null) {
      if (pending) {
        pending.resolve({ value: body, done: false })
        pending = undefined
      } else {
        if (queue.length >= MAX_QUEUED_CHUNKS || bytes + body.length > MAX_QUEUED_BYTES) {
          cancel(new Error('StreamBufferFull'))
          return
        }
        queue.push(body)
        bytes += body.length
      }
    }
    if (final) {
      ended = true
      pending?.resolve(DONE)
      pending = undefined
      releaseIfDone()
    }
  }

  function send(input, final) {
    if (failure !== undefined) throw failure
    if (!writable) throw new Error('UploadClosed')
    const body = Buffer.isBuffer(input) ? input : Buffer.from(input)
    if (body.length > MAX_FRAME) throw new RangeError('FrameBodyTooLarge')
    try {
      transmit(body, final)
    } catch (error) {
      if (error.code === 'UploadStopped') stopped()
      else cancel(error)
      throw error
    }
    if (final) stopped()
  }

  function stopped() {
    writable = false
    releaseIfDone()
  }

  const stream = {
    id,
    get writable() { return writable },
    write(body) { send(body, false) },
    end(body = Buffer.alloc(0)) { send(body, true) },
    /** Consume a Node Readable or async iterable and half-close on success. */
    async sendFrom(source) {
      if (!writable) throw failure ?? new Error('UploadClosed')
      try {
        for await (const value of source) {
          const part = Buffer.isBuffer(value) ? value : Buffer.from(value)
          for (let offset = 0; offset < part.length; offset += MAX_FRAME) {
            send(part.subarray(offset, offset + MAX_FRAME), false)
            // Let the owner poll QUIC, process STOP and drain WebSocket writes.
            await yieldToIO()
          }
        }
        send(Buffer.alloc(0), true)
      } catch (error) {
        if (writable) cancel(error)
        throw error
      }
    },
    cancel(reason = new Error('StreamCanceled')) {
      // The registry releases completed streams immediately. Drop locally
      // buffered chunks even when no native exchange remains to cancel.
      if (ended && !writable) {
        queue.length = 0
        bytes = 0
      } else cancel(reason)
    },

    [Symbol.asyncIterator]() { return this },
    next() {
      if (failure !== undefined) return Promise.reject(failure)
      if (queue.length) {
        const value = queue.shift()
        bytes -= value.length
        return Promise.resolve({ value, done: false })
      }
      if (ended) return Promise.resolve(DONE)
      if (pending) return Promise.reject(new Error('ConcurrentStreamRead'))
      return new Promise((resolve, reject) => { pending = { resolve, reject } })
    },
    async return() {
      // A break from for-await must not leave an upload or a reply orphaned.
      if (!ended || writable) this.cancel()
      queue.length = 0
      bytes = 0
      return DONE
    },
    async collect(limit = 8 * 1024 * 1024) {
      if (!Number.isSafeInteger(limit) || limit < 0) throw new RangeError('Invalid byte limit')
      const parts = []
      let total = 0
      for await (const chunk of this) {
        total += chunk.length
        if (total > limit) throw new RangeError('MessageTooLarge')
        if (chunk.length) parts.push(chunk)
      }
      return Buffer.concat(parts, total)
    },
  }
  return { stream, receive, stopped, fail }
}

// One registry guards both Promise-based and incremental exchanges. It owns
// cleanup until both directions end, including early responses and STOP.
export class Exchanges {
  #entries = new Map()
  #cancelNative

  constructor(cancelNative) { this.#cancelNative = cancelNative }

  #remove(id) {
    const entry = this.#entries.get(id)
    if (!entry) return
    this.#entries.delete(id)
    entry.cleanup()
    return entry
  }

  #cancel(id, reason) {
    const entry = this.#remove(id)
    if (!entry) return
    entry.fail(reason ?? new Error('StreamCanceled'))
    this.#cancelNative(id)
  }

  #register(id, ms, signal, entry) {
    const onAbort = () => this.#cancel(id, signal.reason)
    const timer = setTimeout(() => this.#cancel(id, new Error('RequestTimeout')), ms)
    entry.cleanup = () => {
      clearTimeout(timer)
      signal?.removeEventListener('abort', onAbort)
    }
    this.#entries.set(id, entry)
    signal?.addEventListener('abort', onAbort, { once: true })
    if (signal?.aborted) onAbort()
  }

  wait(id, ms, signal) {
    return new Promise((resolve, reject) => {
      this.#register(id, ms, signal, {
        fail: reject,
        receive: result => { this.#remove(id); resolve(result) },
      })
    })
  }

  open(id, ms, signal, endSend, transmit) {
    const entry = createStream(id, endSend, {
      transmit,
      release: () => this.#remove(id),
      cancel: reason => this.#cancel(id, reason),
    })
    this.#register(id, ms, signal, entry)
    return entry.stream
  }

  receive(id, data, final = true) { this.#entries.get(id)?.receive(data, final) }
  stopped(id) { this.#entries.get(id)?.stopped?.() }
  reject(id, reason) { this.#remove(id)?.fail(reason) }
  close(reason) {
    for (const id of this.#entries.keys()) this.reject(id, reason)
  }
}
