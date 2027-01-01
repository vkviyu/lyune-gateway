// Local TLS + WebSocket probe. Upload and response can finish independently.
import crypto from "node:crypto";
import tls from "node:tls";
import {
  decodeEnvelope,
  decodeFrame,
  decodePeerPush,
  encodeEnvelope,
  maskedFrame,
  readServerFrame,
} from "./wss-codec.mjs";

const host = "127.0.0.1";
const port = 8444;
const serverName = "localhost";
const origin = "http://127.0.0.1:5173";

const textDecoder = new TextDecoder("utf-8", { fatal: true });

export class GatewayError extends Error {}
export class GatewayReset extends Error {}

function completeExchange(pending, bytes) {
  if (pending.noResponse && !bytes.length) return null;
  if (pending.rawResponse) return bytes;
  const frame = decodeFrame(bytes);
  if (frame.dest === 0 && frame.route === 0xf0)
    throw new GatewayError(textDecoder.decode(frame.body));
  if (pending.noResponse)
    throw new Error("response_mode=none returned application bytes");
  return frame;
}

export class WssValidationClient {
  constructor() {
    this.socket = null;
    this.input = Buffer.alloc(0);
    this.upgraded = false;
    this.key = crypto.randomBytes(16).toString("base64");
    this.nextStreamID = 0n;
    this.pending = new Map();
    this.uploads = new Map();
    this.pushes = new Map();
    this.stoppedPushUploads = new Set();
    this.events = [];
    this.eventWaiters = [];
    this.websocketCloseCode = null;
    this.connectionError = null;
  }

  connect() {
    return new Promise((resolve, reject) => {
      const socket = tls.connect({
        host,
        port,
        servername: serverName,
        rejectUnauthorized: false,
      });
      this.socket = socket.setNoDelay(true);
      const timer = setTimeout(() => {
        socket.destroy();
        reject(new Error("WSS connect timeout"));
      }, 5000);
      socket.once("error", reject);
      socket.on("error", (error) => this.failConnection(error));
      socket.once("secureConnect", () => {
        socket.write(
          `GET /lyune/v2 HTTP/1.1\r\n` +
            `Host: ${serverName}:${port}\r\n` +
            `Origin: ${origin}\r\n` +
            `Upgrade: websocket\r\n` +
            `Connection: Upgrade\r\n` +
            `Sec-WebSocket-Version: 13\r\n` +
            `Sec-WebSocket-Key: ${this.key}\r\n` +
            `Sec-WebSocket-Protocol: lyune.v2\r\n\r\n`,
        );
      });
      socket.on("data", (chunk) => {
        this.input = Buffer.concat([this.input, chunk]);
        if (!this.upgraded) {
          const end = this.input.indexOf("\r\n\r\n");
          if (end < 0) return;
          const head = this.input.subarray(0, end + 4).toString("ascii");
          this.input = this.input.subarray(end + 4);
          if (
            !head.startsWith("HTTP/1.1 101 ") ||
            !/Sec-WebSocket-Protocol:\s*lyune\.v2/i.test(head)
          ) {
            socket.destroy();
            reject(new Error(`Upgrade rejected: ${head.split("\r\n")[0]}`));
            return;
          }
          const expected = crypto
            .createHash("sha1")
            .update(this.key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
            .digest("base64");
          if (
            !head
              .toLowerCase()
              .includes(`sec-websocket-accept: ${expected}`.toLowerCase())
          ) {
            socket.destroy();
            reject(new Error("invalid Sec-WebSocket-Accept"));
            return;
          }
          clearTimeout(timer);
          this.upgraded = true;
          resolve();
        }
        try {
          this.drainWebSocket();
        } catch (error) {
          this.failConnection(error);
          socket.destroy();
        }
      });
      socket.on("close", () => {
        clearTimeout(timer);
        if (!this.upgraded) reject(new Error("WSS closed before Upgrade"));
        this.failConnection(this.connectionError ?? new Error("WSS closed"));
      });
    });
  }

  exchange(frame, noResponse = false) {
    const active = this.beginExchange({ noResponse });
    active.send(frame, true);
    return active.result;
  }

  beginExchange({
    noResponse = false,
    rawResponse = false,
    onChunk = null,
    timeoutMS = 8000,
  } = {}) {
    if (this.connectionError) throw this.connectionError;
    const streamID = this.nextStreamID;
    if (streamID >= (1n << 62n)) throw new Error("WSS stream IDs exhausted");
    this.nextStreamID += 4n;
    const upload = { stopped: false, finished: false };
    this.uploads.set(streamID, upload);
    const result = new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(streamID);
        upload.stopped = true;
        this.uploads.delete(streamID);
        reject(new Error(`stream ${streamID} timeout`));
      }, timeoutMS);
      this.pending.set(streamID, {
        chunks: [],
        upload,
        noResponse,
        rawResponse,
        onChunk,
        resolve,
        reject,
        timer,
      });
    });
    return {
      streamID,
      result,
      send: (payload, fin = false) => {
        if (upload.stopped || upload.finished) return false;
        this.sendStreamRecord(streamID, payload, fin);
        if (fin) {
          upload.finished = true;
          if (!this.pending.has(streamID)) this.uploads.delete(streamID);
        }
        return true;
      },
      reset: (appError = 0) => {
        upload.stopped = true;
        this.uploads.delete(streamID);
        this.sendControlRecord(2, streamID, appError);
      },
      stop: (appError = 0) => this.sendControlRecord(3, streamID, appError),
    };
  }

  sendStreamRecord(streamID, payload, fin = true) {
    this.socket.write(
      maskedFrame(encodeEnvelope(BigInt(streamID), Buffer.from(payload), fin)),
    );
  }

  sendControlRecord(recordType, streamID, appError = 0) {
    if (recordType !== 2 && recordType !== 3)
      throw new Error("control record must be RESET(2) or STOP(3)");
    this.socket.write(
      maskedFrame(
        encodeEnvelope(
          BigInt(streamID),
          Buffer.alloc(0),
          false,
          recordType,
          appError,
        ),
      ),
    );
  }

  failConnection(error) {
    this.connectionError ??= error;
    for (const upload of this.uploads.values()) upload.stopped = true;
    this.uploads.clear();
    for (const pending of this.pending.values()) {
      clearTimeout(pending.timer);
      pending.upload.stopped = true;
      pending.reject(this.connectionError);
    }
    this.pending.clear();
    this.pushes.clear();
    this.stoppedPushUploads.clear();
    for (const waiter of this.eventWaiters) {
      clearTimeout(waiter.timer);
      waiter.reject(this.connectionError);
    }
    this.eventWaiters = [];
  }

  sendRawWebSocketBytes(bytes) {
    this.socket.write(bytes);
  }

  waitForClose(timeoutMS = 3000) {
    if (this.socket.destroyed) return Promise.resolve(this.websocketCloseCode);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error("WSS close timeout")),
        timeoutMS,
      );
      this.socket.once("close", () => {
        clearTimeout(timer);
        resolve(this.websocketCloseCode);
      });
    });
  }

  waitForPush(predicate, timeoutMS = 8000) {
    const existing = this.events.find(predicate);
    if (existing) return Promise.resolve(existing);
    if (this.connectionError) return Promise.reject(this.connectionError);
    return new Promise((resolve, reject) => {
      const waiter = { predicate, resolve, reject, timer: null };
      waiter.timer = setTimeout(() => {
        this.eventWaiters = this.eventWaiters.filter(
          (candidate) => candidate !== waiter,
        );
        reject(new Error("push timeout"));
      }, timeoutMS);
      this.eventWaiters.push(waiter);
    });
  }

  drainWebSocket() {
    while (this.upgraded) {
      const frame = readServerFrame(this.input);
      if (!frame) return;
      const { opcode, payload, rest } = frame;
      this.input = rest;
      if (opcode === 0x8) {
        this.websocketCloseCode =
          payload.length >= 2 ? payload.readUInt16BE(0) : 1005;
        this.failConnection(
          new Error(
            `WSS closed (${this.websocketCloseCode})${payload.length > 2 ? `: ${payload.subarray(2).toString()}` : ""}`,
          ),
        );
        this.socket.end();
        continue;
      }
      if (opcode === 0x9 || opcode === 0xa) continue;
      if (opcode !== 0x2)
        throw new Error("unexpected server WebSocket frame");
      this.handleEnvelope(payload);
    }
  }

  handleEnvelope(bytes) {
    const { type, streamID, fin, appError, payload } = decodeEnvelope(bytes);
    const pending = this.pending.get(streamID);
    if (type === 3) {
      // Stop only the client→Gateway half, leaving the response and deadline.
      // The response can finish/reset before STOP arrives, so upload state
      // outlives the pending response until its own direction terminates.
      const upload = this.uploads.get(streamID) ?? pending?.upload;
      const alreadyStopped =
        upload?.stopped ?? this.stoppedPushUploads.has(streamID);
      if (upload) upload.stopped = true;
      this.uploads.delete(streamID);
      if (this.pushes.has(streamID)) this.stoppedPushUploads.add(streamID);
      if (!alreadyStopped)
        this.sendControlRecord(2, streamID, appError);
      return;
    }
    if (type === 2) {
      this.pushes.delete(streamID);
      this.stoppedPushUploads.delete(streamID);
      if (pending) {
        this.finishResponse(streamID, pending);
        pending.reject(
          new GatewayReset(
            `stream ${streamID} canceled by Gateway RESET (${appError})`,
          ),
        );
      }
      return;
    }
    if (!pending) {
      if ((streamID & 3n) === 1n && type === 1)
        this.handlePush(streamID, payload, fin);
      return;
    }
    if (type !== 1) return;
    if (payload.length > 0) {
      const owned = Buffer.from(payload);
      pending.chunks.push(owned);
      pending.onChunk?.(owned, fin);
    }
    if (!fin) return;
    this.finishResponse(streamID, pending);
    try {
      pending.resolve(completeExchange(pending, Buffer.concat(pending.chunks)));
    } catch (error) {
      pending.reject(error);
    }
  }

  finishResponse(streamID, pending) {
    clearTimeout(pending.timer);
    this.pending.delete(streamID);
    if (pending.upload.finished) this.uploads.delete(streamID);
  }

  handlePush(streamID, payload, fin) {
    const chunks = this.pushes.get(streamID) ?? [];
    if (payload.length > 0) chunks.push(Buffer.from(payload));
    if (!fin) {
      this.pushes.set(streamID, chunks);
      return;
    }
    this.pushes.delete(streamID);
    const { targets, body } = decodePeerPush(Buffer.concat(chunks));
    const event = { targets, payload: JSON.parse(textDecoder.decode(body)) };
    this.events.push(event);
    for (const waiter of [...this.eventWaiters]) {
      if (!waiter.predicate(event)) continue;
      clearTimeout(waiter.timer);
      this.eventWaiters = this.eventWaiters.filter(
        (candidate) => candidate !== waiter,
      );
      waiter.resolve(event);
    }

    // 收敛 server-initiated bidi logical stream 的客户端发送方向。
    if (!this.stoppedPushUploads.delete(streamID)) {
      this.sendStreamRecord(streamID, Buffer.alloc(0));
    }
  }

  closeAndWait() {
    const closed = this.waitForClose();
    this.close();
    return closed;
  }

  close() {
    this.socket?.end();
  }
}
