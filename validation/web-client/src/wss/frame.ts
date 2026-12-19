// The IM demo uses a single OPEN + EOF in each direction. This remains
// independent of how many WebSocket records carry the frame.
const headerSize = 8;
export const maxFrameSize = headerSize + 0xffff;
const frameOpen = 0;
const frameEOF = 1;
const knownFlags = 0b111; // EOF, report, unreliable
export const destGateway = 0x00;
export const destService = 0x01;
export const destPeer = 0x02;
export const responseRequired = 0x00;
export const responseNone = 0x01;

export type Frame = {
  dest: number;
  response: number;
  group: number;
  route: number;
  body: Uint8Array;
};

export function encodeOpen(
  dest: number,
  group: number,
  route: number,
  response: number,
  payload: Uint8Array,
) {
  if (payload.byteLength > 0xffff) throw new Error("IM 请求超过单帧上限");
  const bytes = new Uint8Array(headerSize + payload.byteLength);
  const view = new DataView(bytes.buffer);
  bytes[0] = frameOpen;
  bytes[1] = frameEOF;
  view.setUint16(2, payload.byteLength);
  bytes[4] = dest;
  bytes[5] = response;
  bytes[6] = group;
  bytes[7] = route;
  bytes.set(payload, headerSize);
  return bytes;
}

export function decodeOpen(bytes: Uint8Array): Frame {
  if (bytes.length < headerSize) throw new Error("Lyune OPEN 头被截断");
  const header = new DataView(bytes.buffer, bytes.byteOffset, headerSize);
  if (bytes[0] !== frameOpen || !(bytes[1] & frameEOF))
    throw new Error("一次性 exchange 必须包含一帧 OPEN + EOF");
  if ((bytes[1] & ~knownFlags) !== 0 || bytes[4] > 3 || bytes[5] > responseNone)
    throw new Error("Lyune OPEN 头字段非法");
  if (bytes.length !== headerSize + header.getUint16(2))
    throw new Error("Lyune OPEN 长度不一致");
  return {
    dest: bytes[4],
    response: bytes[5],
    group: bytes[6],
    route: bytes[7],
    body: bytes.subarray(headerSize),
  };
}

// Bound fragmented input by the maximum encoded OPEN, including its header.
export class FrameBuffer {
  private storage = new Uint8Array(0);
  private size = 0;

  append(bytes: Uint8Array) {
    if (!bytes.length) return;
    const required = this.size + bytes.length;
    if (required > maxFrameSize)
      throw new Error("一次性 exchange 超过单帧上限");
    if (required > this.storage.length) {
      const capacity = Math.max(required, 2 * this.storage.length);
      const next = new Uint8Array(Math.min(maxFrameSize, capacity));
      next.set(this.storage.subarray(0, this.size));
      this.storage = next;
    }
    this.storage.set(bytes, this.size);
    this.size = required;
  }

  finish(): Frame | null {
    return this.size ? decodeOpen(this.storage.subarray(0, this.size)) : null;
  }
}
