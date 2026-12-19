import {
  decodeEnvelope,
  encodeEnvelope,
  recordEphemeral,
  recordReset,
  recordStop,
  recordStream,
  type Envelope,
} from "./envelope.ts";
import { FrameBuffer, destGateway, type Frame } from "./frame.ts";

// Bound unsolicited partial frames independently of UI-initiated commands.
const maxPartialPushes = 64;

type Stream = {
  input: FrameBuffer;
  uploadStopped: boolean;
};

type PendingStream = Stream & {
  noResponse: boolean;
  resolve: (frame: Frame | null) => void;
  reject: (error: Error) => void;
  timer: number;
};

function newStream(): Stream {
  return { input: new FrameBuffer(), uploadStopped: false };
}

function asError(error: unknown) {
  return error instanceof Error ? error : new Error(String(error));
}

// A complete application frame may arrive in several STREAM records. Each
// direction has a separate lifetime. STOP never discards the peer's response.
export class WssConnection {
  private readonly socket: WebSocket;
  private closed = false;
  private nextClientStreamID = 0n;
  private pending = new Map<bigint, PendingStream>();
  private pushes = new Map<bigint, Stream>();
  onPush: ((frame: Frame) => void) | null = null;
  onClose: ((reason: string) => void) | null = null;

  constructor(socket: WebSocket) {
    this.socket = socket;
    socket.addEventListener("message", (event) => this.receive(event.data));
    // The close event after error carries the actual peer code and reason.
    socket.addEventListener("close", (event) =>
      this.finish(
        `WSS ${event.code}${event.reason ? `: ${event.reason}` : ""}`,
      ),
    );
  }

  close() {
    if (this.closed) return;
    this.finish("用户退出");
    this.socket.close(1000, "user logged out");
  }

  exchange(payload: Uint8Array, noResponse = false): Promise<Frame | null> {
    if (this.closed || this.socket.readyState !== WebSocket.OPEN)
      return Promise.reject(new Error("WSS 会话已关闭"));
    const streamID = this.nextClientStreamID;
    this.nextClientStreamID += 4n;
    return new Promise((resolve, reject) => {
      const timer = window.setTimeout(() => {
        if (!this.take(streamID)) return;
        reject(new Error("Lyune exchange 超时"));
        if (this.socket.readyState === WebSocket.OPEN) {
          try {
            this.send(recordStop, streamID);
          } catch (error) {
            this.fail(error);
          }
        }
      }, 12000);
      this.pending.set(streamID, {
        ...newStream(),
        noResponse,
        resolve,
        reject,
        timer,
      });
      try {
        this.send(recordStream, streamID, 0, payload);
      } catch (error) {
        this.take(streamID);
        reject(asError(error));
      }
    });
  }

  private send(
    type: number,
    streamID: bigint,
    appError = 0,
    payload: Uint8Array = new Uint8Array(),
  ) {
    this.socket.send(
      encodeEnvelope({
        type,
        streamID,
        appError,
        payload,
        fin: type === recordStream,
      }),
    );
  }

  private take(id: bigint) {
    const pending = this.pending.get(id);
    if (pending) {
      window.clearTimeout(pending.timer);
      this.pending.delete(id);
    }
    return pending;
  }

  private receive(data: unknown) {
    if (this.closed) return;
    try {
      if (!(data instanceof ArrayBuffer))
        throw new Error("网关发送了非二进制消息");
      const record = decodeEnvelope(data);
      const { type, streamID, appError } = record;
      const push = (streamID & 1n) === 1n;
      switch (type) {
        case recordEphemeral:
          return;
        case recordReset:
          if (push) this.pushes.delete(streamID);
          else
            this.take(streamID)?.reject(
              new Error(`logical stream 被网关重置 (${appError})`),
            );
          return;
        case recordStop: {
          const stream = push
            ? this.pushes.get(streamID)
            : this.pending.get(streamID);
          if (!stream || stream.uploadStopped) return;
          stream.uploadStopped = true;
          this.send(recordReset, streamID, appError);
          return;
        }
        case recordStream:
          if (push) this.handlePush(record);
          else this.handleResponse(record);
      }
    } catch (error) {
      this.fail(error);
    }
  }

  private handleResponse({ streamID, payload, fin }: Envelope) {
    const pending = this.pending.get(streamID);
    if (!pending) return;
    try {
      pending.input.append(payload);
      if (!fin) return;
      const frame = pending.input.finish();
      if (!frame && !pending.noResponse)
        throw new Error("一次性 exchange 的响应为空");
      // Gateway errors are valid even when acceptance normally returns empty FIN.
      if (
        pending.noResponse &&
        frame &&
        !(frame.dest === destGateway && frame.route === 0xf0)
      )
        throw new Error("response_mode=none 意外返回应用数据");
      this.take(streamID);
      pending.resolve(frame);
    } catch (error) {
      // A malformed application response fails this exchange, not its siblings.
      this.take(streamID);
      pending.reject(asError(error));
    }
  }

  private handlePush({ streamID, payload, fin }: Envelope) {
    const active = this.pushes.get(streamID);
    if (!active && !fin && this.pushes.size >= maxPartialPushes)
      throw new Error("WSS 未完成推送过多");
    const stream = active ?? newStream();
    stream.input.append(payload);
    if (!fin) {
      this.pushes.set(streamID, stream);
      return;
    }
    this.pushes.delete(streamID);
    const frame = stream.input.finish();
    if (!frame) throw new Error("推送帧为空");
    this.onPush?.(frame);
    if (!stream.uploadStopped && !this.closed)
      this.send(recordStream, streamID);
  }

  private fail(error: unknown) {
    this.finish(asError(error).message);
    // Browser script can use 1000 or application codes in the 3000–4999 range.
    this.socket.close(4001, "protocol error");
  }

  private finish(reason: string) {
    if (this.closed) return;
    this.closed = true;
    for (const pending of this.pending.values()) {
      window.clearTimeout(pending.timer);
      pending.reject(new Error(reason));
    }
    this.pending.clear();
    this.pushes.clear();
    this.onClose?.(reason);
  }
}
