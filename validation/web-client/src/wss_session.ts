import type {
  Command,
  CommandResponse,
  ImSession,
  Listener,
  SessionStatus,
  User,
} from "./im/model.ts";
import { WssConnection } from "./wss/connection.ts";
import { openSocket } from "./wss/connect.ts";
import {
  type Frame,
  destGateway,
  destPeer,
  destService,
  encodeOpen,
  responseNone,
  responseRequired,
} from "./wss/frame.ts";

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8", { fatal: true });

function encodeJSON(body: unknown) {
  return textEncoder.encode(JSON.stringify(body));
}

function checkGatewayError(frame: Frame | null) {
  if (frame?.dest === destGateway && frame.route === 0xf0)
    throw new Error("网关拒绝请求 " + textDecoder.decode(frame.body));
}

function safeU64(value: bigint, field: string) {
  if (value > BigInt(Number.MAX_SAFE_INTEGER))
    throw new Error(`${field} 超出浏览器安全整数范围`);
  return Number(value);
}

function jsonBody<T>(frame: Frame): T {
  return JSON.parse(textDecoder.decode(frame.body)) as T;
}

// IM semantics live here. Socket framing and stream lifetimes belong to WssConnection.
export class WssImSession implements ImSession {
  readonly status: SessionStatus;
  readonly mode = "wss";
  private readonly connection: WssConnection;
  private listener?: Listener;
  private token = "";
  private pushSequence = 0;

  private constructor(socket: WebSocket, target: string) {
    this.status = {
      session_id: crypto.randomUUID(),
      connected: true,
      authenticated: false,
      target,
      alpn: "lyune.v2 / WSS",
      connected_at: new Date().toISOString(),
    };
    this.connection = new WssConnection(socket);
    this.connection.onPush = (frame) => this.handlePush(frame);
    this.connection.onClose = (reason) => {
      this.status.connected = false;
      this.status.connection_closed_by = reason;
      this.token = "";
      this.listener?.state("closed", reason);
    };
  }

  static async connect(target: string, timeoutMS = 8000) {
    return new WssImSession(await openSocket(target, timeoutMS), target);
  }

  async authenticate(
    action: "login" | "register",
    username: string,
    password: string,
  ) {
    const response = await this.connection.exchange(
      encodeOpen(
        destGateway,
        0,
        0x10,
        responseRequired,
        encodeJSON({
          action,
          username,
          password,
        }),
      ),
    );
    checkGatewayError(response);
    if (!response || response.dest !== destGateway)
      throw new Error("网关返回了非法认证响应");
    if (response.route === 0x12)
      throw new Error(`认证失败：${textDecoder.decode(response.body)}`);
    if (response.route !== 0x11 || response.body.byteLength < 12)
      throw new Error("认证授权前缀非法");
    const grant = new DataView(
      response.body.buffer,
      response.body.byteOffset,
      response.body.byteLength,
    );
    const destID = safeU64(grant.getBigUint64(0), "dest_id");
    const ttl = grant.getUint32(8);
    const payload = JSON.parse(textDecoder.decode(response.body.slice(12))) as {
      ok: boolean;
      token: string;
      user: User;
    };
    if (!payload.ok || !payload.token || !payload.user)
      throw new Error("认证服务返回了非法会话");
    this.token = payload.token;
    Object.assign(this.status, {
      authenticated: true,
      dest_id: destID,
      admission_ttl_seconds: ttl,
      user: payload.user,
    });
    return this.status;
  }

  async command(request: Command): Promise<CommandResponse> {
    if (!this.token) throw new Error("当前没有已认证会话");
    const noResponse = request.type === "typing";
    const frame = encodeOpen(
      destService,
      1,
      2,
      noResponse ? responseNone : responseRequired,
      encodeJSON({ ...request, token: this.token }),
    );
    const response = await this.connection.exchange(frame, noResponse);
    checkGatewayError(response);
    if (noResponse) return { ok: true, type: "accepted" };
    if (
      response?.dest !== destService ||
      response.group !== 1 ||
      response.route !== 2
    )
      throw new Error("网关返回了非法 IM 响应");
    const result = jsonBody<CommandResponse>(response);
    if (!result.ok) throw new Error(result.error ?? "后端拒绝了请求");
    return result;
  }

  subscribe(listener: Listener) {
    this.listener = listener;
    if (this.status.connected) listener.state("listening");
    else listener.state("closed", this.status.connection_closed_by);
    return () => {
      if (this.listener === listener) this.listener = undefined;
    };
  }

  close() {
    this.connection.close();
  }

  private handlePush(frame: Frame) {
    if (frame.dest !== destPeer) throw new Error("网关推送目标非法");
    const { body } = frame;
    if (body.byteLength < 2) throw new Error("推送目标列表被截断");
    const view = new DataView(body.buffer, body.byteOffset, body.byteLength);
    const count = view.getUint16(0);
    const prefix = 2 + count * 8;
    if (body.byteLength < prefix) throw new Error("推送目标列表被截断");
    const targets: number[] = [];
    for (let index = 0; index < count; index += 1)
      targets.push(safeU64(view.getBigUint64(2 + index * 8), "push target"));
    const payload = JSON.parse(
      textDecoder.decode(body.slice(prefix)),
    ) as CommandResponse;
    this.pushSequence += 1;
    this.listener?.event({
      seq: this.pushSequence,
      received_at: new Date().toISOString(),
      targets,
      payload,
    });
  }
}
