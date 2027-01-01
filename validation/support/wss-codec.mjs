// Independent wire fixtures for the Node probes. Keep the encoders permissive
// so protocol rejection tests can deliberately send invalid records.
import crypto from "node:crypto";

const envelopeHeaderSize = 20;

export function openBytesFrame(
  dest,
  group,
  route,
  responseMode,
  body,
  eof = true,
) {
  const payload = Buffer.from(body);
  const result = Buffer.alloc(8 + payload.length);
  result[0] = 0;
  result[1] = eof ? 1 : 0; // application eof
  result.writeUInt16BE(payload.length, 2);
  result[4] = dest;
  result[5] = responseMode;
  result[6] = group;
  result[7] = route;
  payload.copy(result, 8);
  return result;
}

export function openFrame(dest, group, route, responseMode, body, eof = true) {
  return openBytesFrame(
    dest,
    group,
    route,
    responseMode,
    Buffer.from(JSON.stringify(body)),
    eof,
  );
}

export function dataFrame(body, eof = false) {
  const payload = Buffer.from(body);
  const result = Buffer.alloc(4 + payload.length);
  result[0] = 1;
  result[1] = eof ? 1 : 0;
  result.writeUInt16BE(payload.length, 2);
  payload.copy(result, 4);
  return result;
}

export function encodeEnvelope(
  streamID,
  payload,
  fin = true,
  recordType = 1,
  appError = 0,
) {
  const result = Buffer.alloc(envelopeHeaderSize + payload.length);
  result[0] = 1;
  result[1] = recordType;
  result[2] = fin ? 1 : 0;
  result.writeBigUInt64BE(streamID, 4);
  result.writeUInt32BE(appError, 12);
  result.writeUInt32BE(payload.length, 16);
  payload.copy(result, envelopeHeaderSize);
  return result;
}

export function maskedFrame(payload, opcode = 0x02, fin = true) {
  const mask = crypto.randomBytes(4);
  let header;
  if (payload.length <= 125) {
    header = Buffer.from([(fin ? 0x80 : 0) | opcode, 0x80 | payload.length]);
  } else if (payload.length <= 0xffff) {
    header = Buffer.alloc(4);
    header[0] = (fin ? 0x80 : 0) | opcode;
    header[1] = 0x80 | 126;
    header.writeUInt16BE(payload.length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = (fin ? 0x80 : 0) | opcode;
    header[1] = 0x80 | 127;
    header.writeBigUInt64BE(BigInt(payload.length), 2);
  }
  const body = Buffer.alloc(payload.length);
  for (let index = 0; index < payload.length; index += 1)
    body[index] = payload[index] ^ mask[index & 3];
  return Buffer.concat([header, mask, body]);
}

export function decodeFrames(bytes) {
  const frames = [];
  let offset = 0;
  while (offset < bytes.length) {
    if (bytes.length - offset < 4)
      throw new Error("Lyune response frame truncated");
    const type = bytes[offset];
    const headerLength = type === 0 ? 8 : type === 1 ? 4 : 0;
    if (headerLength === 0 || bytes.length - offset < headerLength)
      throw new Error("unknown Lyune response frame");
    const bodyLength = bytes.readUInt16BE(offset + 2);
    const end = offset + headerLength + bodyLength;
    if (end > bytes.length)
      throw new Error("Lyune response frame length mismatch");
    frames.push({
      type,
      flags: bytes[offset + 1],
      dest: type === 0 ? bytes[offset + 4] : 0,
      response: type === 0 ? bytes[offset + 5] : 0,
      group: type === 0 ? bytes[offset + 6] : 0,
      route: type === 0 ? bytes[offset + 7] : 0,
      body: bytes.subarray(offset + headerLength, end),
    });
    offset = end;
  }
  return frames;
}

export function decodeFrame(bytes) {
  if (bytes.length < 8) throw new Error("Lyune response frame truncated");
  const frames = decodeFrames(bytes);
  if (frames.length !== 1 || frames[0].type !== 0)
    throw new Error("expected exactly one Lyune OPEN response");
  if (!(frames[0].flags & 1)) throw new Error("Lyune response missing EOF");
  return frames[0];
}

export function decodeEnvelope(bytes) {
  if (bytes.length < envelopeHeaderSize || bytes[0] !== 1)
    throw new Error("invalid WSS envelope");
  const type = bytes[1];
  const fin = bytes[2] === 1;
  const streamID = bytes.readBigUInt64BE(4);
  const appError = bytes.readUInt32BE(12);
  const payload = bytes.subarray(envelopeHeaderSize);
  if (bytes[2] > 1 || bytes[3] || type < 1 || type > 4)
    throw new Error("invalid WSS record type or flags");
  if (payload.length !== bytes.readUInt32BE(16) || payload.length > 8 + 0xffff)
    throw new Error("WSS envelope length mismatch");
  if (streamID >= (1n << 62n) || (streamID & 2n) !== 0n)
    throw new Error("invalid WSS stream ID");
  if (type === 1 && appError) throw new Error("invalid WSS stream data");
  if ((type === 2 || type === 3) && (fin || payload.length))
    throw new Error("invalid WSS direction control");
  if (type === 4 && (fin || streamID || appError))
    throw new Error("invalid WSS ephemeral record");
  return { type, fin, streamID, appError, payload };
}

// A partial WebSocket header or payload stays in the caller's buffer.
export function readServerFrame(bytes) {
  if (bytes.length < 2) return null;
  if (bytes[1] & 0x80) throw new Error("server WebSocket frame must not be masked");
  let length = bytes[1] & 0x7f;
  let offset = 2;
  if (length === 126) {
    if (bytes.length < 4) return null;
    length = bytes.readUInt16BE(2);
    offset = 4;
  } else if (length === 127) {
    if (bytes.length < 10) return null;
    length = Number(bytes.readBigUInt64BE(2));
    offset = 10;
  }
  if (bytes.length < offset + length) return null;
  if ((bytes[0] & 0xf0) !== 0x80) throw new Error("unexpected WebSocket flags");
  return {
    opcode: bytes[0] & 0x0f,
    payload: bytes.subarray(offset, offset + length),
    rest: bytes.subarray(offset + length),
  };
}

export function decodePeerPush(bytes) {
  const frame = decodeFrame(bytes);
  if (frame.dest !== 2 || frame.body.length < 2)
    throw new Error("invalid Gateway-initiated .peer push");
  const count = frame.body.readUInt16BE(0);
  const prefix = 2 + count * 8;
  if (frame.body.length < prefix) throw new Error("push target list truncated");
  const targets = [];
  for (let index = 0; index < count; index += 1)
    targets.push(frame.body.readBigUInt64BE(2 + index * 8));
  return { targets, body: frame.body.subarray(prefix) };
}
