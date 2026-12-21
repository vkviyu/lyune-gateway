import { EventEmitter } from 'node:events'
import type { Buffer } from 'node:buffer'
import type { NativeEvent } from './native.mjs'

export const controls: typeof import('./native.mjs').default.controls

export type Body = string | Uint8Array | ArrayBuffer | readonly number[]
export type Message = NativeEvent
export interface PushChunk extends Message { final: boolean }
export interface Datagram { channel: number; body: Buffer }
export interface RawOptions {
  host: string
  port: number
  serverName?: string
  caFile: string
  timeoutMs?: number
}
export interface WssOptions {
  url: string
  origin?: string
  timeoutMs?: number
  createWebSocket?: (url: string, protocol: string) => WebSocket
}
export type ConnectOptions = { raw: RawOptions; wss?: WssOptions } | { raw?: never; wss: WssOptions }
export interface CallOptions { timeoutMs?: number; signal?: AbortSignal }
export interface RequestOptions extends CallOptions { noResponse?: boolean }
export interface StreamOptions extends RequestOptions { endSend?: boolean }

export interface ServiceStream extends AsyncIterableIterator<Buffer> {
  readonly id: bigint
  readonly writable: boolean
  write(body: Body): void
  end(body?: Body): void
  sendFrom(source: Iterable<Body> | AsyncIterable<Body>): Promise<void>
  cancel(reason?: unknown): void
  collect(limit?: number): Promise<Buffer>
}

export class GatewayError extends Error {
  constructor(message: string, event: Message)
  readonly event: Message
  readonly reason?: string
}

export interface ClientEvents {
  control: [message: Message]
  push: [message: Message]
  pushChunk: [message: PushChunk]
  pushError: [error: GatewayError]
  datagram: [data: Datagram]
  ephemeral: [packet: Buffer]
  closed: [reason: unknown]
}

export class Client extends EventEmitter<ClientEvents> {
  private constructor()
  static connectRaw(options: RawOptions): Promise<Client>
  static connectWss(options: WssOptions): Promise<Client>
  static connect(options: ConnectOptions): Promise<Client>
  readonly transport: 'raw' | 'wss'
  authenticate(body: Body, options?: CallOptions): Promise<Message>
  heartbeat(options?: CallOptions): Promise<void>
  ping(body?: Body, options?: CallOptions): Promise<Buffer>
  request(group: number, key: number, body: Body, options?: CallOptions & { noResponse?: false }): Promise<Message>
  request(group: number, key: number, body: Body, options: CallOptions & { noResponse: true }): Promise<null>
  request(group: number, key: number, body: Body, options: RequestOptions): Promise<Message | null>
  send(group: number, key: number, body: Body, options?: CallOptions): Promise<null>
  stream(group: number, key: number, body: Body, options?: CallOptions): ServiceStream
  openStream(group: number, key: number, first?: Body, options?: StreamOptions): ServiceStream
  streamPushes(enabled?: boolean): void
  bindChannel(channel: number, groupId: bigint, options?: CallOptions): Promise<void>
  unbindChannel(channel: number, options?: CallOptions): Promise<void>
  sendDatagram(channel: number, body: Body): void
  close(reason?: unknown): void
}
