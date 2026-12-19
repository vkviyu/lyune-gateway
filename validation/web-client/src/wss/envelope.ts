// One binary WebSocket message carries exactly one WSS transport record.
import { maxFrameSize } from "./frame.ts";

const envelopeVersion = 1;
const envelopeHeaderSize = 20;
export const recordStream = 0x01;
export const recordReset = 0x02;
export const recordStop = 0x03;
export const recordEphemeral = 0x04;
const flagFin = 0x01;

export type Envelope = {
  type: number;
  fin: boolean;
  streamID: bigint;
  appError: number;
  payload: Uint8Array;
};

function validate({ type, streamID, fin, payload, appError }: Envelope) {
  if (payload.byteLength > maxFrameSize) throw new Error("WSS 单条记录过长");
  if (streamID < 0n || streamID >= 1n << 62n || (streamID & 2n) !== 0n)
    throw new Error("WSS 双向流编号非法");
  switch (type) {
    case recordStream:
      if (appError !== 0) throw new Error("WSS 数据携带错误码");
      break;
    case recordReset:
    case recordStop:
      if (fin || payload.byteLength)
        throw new Error("WSS 控制记录携带数据或 FIN");
      break;
    case recordEphemeral:
      if (fin || streamID !== 0n || appError !== 0)
        throw new Error("WSS 临时消息字段非法");
      break;
    default:
      throw new Error("未知 WSS record");
  }
}

export function encodeEnvelope(record: Envelope) {
  validate(record);
  const bytes = new Uint8Array(envelopeHeaderSize + record.payload.byteLength);
  const view = new DataView(bytes.buffer);
  bytes[0] = envelopeVersion;
  bytes[1] = record.type;
  bytes[2] = record.fin ? flagFin : 0;
  view.setBigUint64(4, record.streamID);
  view.setUint32(12, record.appError);
  view.setUint32(16, record.payload.byteLength);
  bytes.set(record.payload, envelopeHeaderSize);
  return bytes;
}

export function decodeEnvelope(buffer: ArrayBuffer): Envelope {
  const bytes = new Uint8Array(buffer);
  if (bytes.byteLength < envelopeHeaderSize)
    throw new Error("WSS envelope 被截断");
  const view = new DataView(buffer);
  if (
    bytes[0] !== envelopeVersion ||
    bytes[3] !== 0 ||
    (bytes[2] & ~flagFin) !== 0
  ) {
    throw new Error("WSS envelope 版本或保留位非法");
  }
  const payloadLength = view.getUint32(16);
  if (bytes.byteLength !== envelopeHeaderSize + payloadLength)
    throw new Error("WSS envelope 长度不一致");
  const record = {
    type: bytes[1],
    fin: (bytes[2] & flagFin) !== 0,
    streamID: view.getBigUint64(4),
    appError: view.getUint32(12),
    payload: bytes.subarray(envelopeHeaderSize),
  };
  validate(record);
  return record;
}
