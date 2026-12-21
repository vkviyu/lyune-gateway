import type { Buffer } from 'node:buffer'

declare const handleBrand: unique symbol
/** Opaque, thread-affine ownership. Do not share handles between workers. */
export interface Handle { readonly [handleBrand]: never }

export interface NativeEvent {
  kind: number
  streamId: bigint
  destId: bigint
  errorCode: bigint
  ttlSeconds: number
  dest: 0 | 1 | 2 | 3
  group: number
  routeKey: number
  body: Buffer
  channel?: number
  payloadOffset?: number
}

type Kind = 'RESPONSE' | 'PUSH' | 'REJECTED' | 'RESET' | 'WIRE' | 'ACCEPTED' |
  'EPHEMERAL' | 'CHUNK' | 'END' | 'STOPPED' | 'PUSH_CHUNK' | 'PUSH_END' | 'OVERFLOW'

/** The caller owns polling, event dispatch, WSS I/O, deadlines and disposal. */
declare const native: {
  readonly controls: Readonly<Record<
    'HEARTBEAT' | 'HEARTBEAT_ACK' | 'PING' | 'PONG' | 'AUTH_REQUEST' | 'AUTH_SUCCESS' |
    'AUTH_FAILURE' | 'KICK_OFF' | 'DISCONNECT' | 'FORCE_CLOSE' | 'REDIRECT' |
    'BIND_CHANNEL' | 'UNBIND_CHANNEL' | 'GATEWAY_ERROR', number>>
  readonly events: Readonly<Record<Kind, number>>
  raw(ipv4: string, port: number, serverName: string, caFile: string): Handle
  wss(): Handle
  poll(handle: Handle): boolean
  next(handle: Handle): NativeEvent | undefined
  feed(handle: Handle, data: Buffer): void
  control(handle: Handle, code: number, body: Buffer): bigint
  request(handle: Handle, dest: 0 | 1, group: number, key: number,
    mode: 0 | 1, body: Buffer): bigint
  openStream(handle: Handle, group: number, key: number, mode: 0 | 1,
    final: boolean, first: Buffer): bigint
  writeStream(handle: Handle, id: bigint, final: boolean, data: Buffer): void
  streamPushes(handle: Handle, enabled: boolean): void
  bindChannel(handle: Handle, channel: number, groupId: bigint): bigint
  unbindChannel(handle: Handle, channel: number): bigint
  sendDatagram(handle: Handle, channel: number, data: Buffer): void
  cancel(handle: Handle, id: bigint): void
  close(handle: Handle): void
}
export default native
