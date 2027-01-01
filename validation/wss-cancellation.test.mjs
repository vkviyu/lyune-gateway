import assert from "node:assert/strict";
import test from "node:test";
import { WssConnection } from "./web-client/src/wss/connection.ts";
import { WssValidationClient, GatewayError } from "./support/wss-client.mjs";
import { sendAndExpectPush } from "./support/im-fixture.mjs";
import { decodeEnvelope, encodeEnvelope, openBytesFrame, dataFrame, readServerFrame } from "./support/wss-codec.mjs";

function unmask(bytes) {
  let offset = 2;
  let size = bytes[1] & 127;
  if (size === 126) {
    size = bytes.readUInt16BE(2);
    offset = 4;
  }
  const mask = bytes.subarray(offset, offset + 4);
  return Buffer.from(
    bytes
      .subarray(offset + 4, offset + 4 + size)
      .map((byte, i) => byte ^ mask[i & 3]),
  );
}

function harness(t, kind) {
  const sent = [];
  let client;
  let timers;
  if (kind === "browser") {
    timers = new Map();
    let nextTimer = 0;
    const oldWindow = globalThis.window;
    const oldSocket = globalThis.WebSocket;
    globalThis.window = {
      setTimeout(callback) {
        const id = ++nextTimer;
        timers.set(id, callback);
        return id;
      },
      clearTimeout(id) {
        timers.delete(id);
      },
    };
    globalThis.WebSocket = { OPEN: 1 };
    const listeners = new Map();
    const socket = {
      readyState: 1,
      addEventListener(name, fn) {
        listeners.set(name, fn);
      },
      send(bytes) {
        sent.push(Buffer.from(bytes));
      },
      close(code) {
        assert.ok(!code || code === 1000 || (code >= 3000 && code <= 4999));
        this.readyState = 3;
      },
    };
    client = new WssConnection(socket);
    t.after(() => {
      client.close();
      globalThis.window = oldWindow;
      globalThis.WebSocket = oldSocket;
    });
    return {
      client,
      sent,
      timers,
      socket,
      begin: (none = false) => ({
        streamID: client.nextClientStreamID,
        result: client.exchange(
          openBytesFrame(1, 1, 2, none ? 1 : 0, "request"),
          none,
        ),
      }),
      receive(bytes) {
        const data = Uint8Array.from(bytes).buffer;
        listeners.get("message")({ data });
      },
      close() {
        socket.readyState = 3;
        listeners.get("error")?.({});
        listeners.get("close")({ code: 4002, reason: "kicked by peer" });
      },
    };
  }
  client = new WssValidationClient();
  client.socket = {
    write(bytes) {
      sent.push(unmask(bytes));
    },
    end() {},
  };
  t.after(() => client.failConnection(new Error("test cleanup")));
  return {
    client,
    sent,
    begin: (none = false, timeoutMS = 1000) => {
      const active = client.beginExchange({ noResponse: none, timeoutMS });
      active.send(
        openBytesFrame(1, 1, 2, none ? 1 : 0, "request", false),
        false,
      );
      return active;
    },
    receive: (bytes) => client.handleEnvelope(bytes),
    close() {
      client.failConnection(new Error("WSS closed (4002): kicked by peer"));
    },
  };
}

const control = (id, type, code) =>
  encodeEnvelope(id, Buffer.alloc(0), false, type, code);

for (const kind of ["browser", "smoke"]) {
  test(`${kind}: STOP keeps partial response, timer, and sibling; reciprocal RESET only stops upload`, async (t) => {
    const h = harness(t, kind);
    const active = h.begin();
    const sibling = h.begin();
    const pending = h.client.pending.get(active.streamID);
    const timer = pending.timer;
    const response = openBytesFrame(1, 1, 2, 0, "response after STOP");
    h.receive(encodeEnvelope(active.streamID, response.subarray(0, 5), false));
    h.receive(control(active.streamID, 3, 321));
    h.receive(control(active.streamID, 3, 321));
    assert.equal(h.client.pending.get(active.streamID), pending);
    assert.equal(pending.timer, timer);
    assert.equal(
      h.sent.length,
      3,
      "duplicate STOP must not send another RESET",
    );
    const reset = h.sent[2];
    assert.equal(reset[1], 2);
    assert.equal(reset[2], 0);
    assert.equal(reset.readBigUInt64BE(4), active.streamID);
    assert.equal(reset.readUInt32BE(12), 321);
    assert.equal(reset.readUInt32BE(16), 0);
    if (kind === "smoke") {
      assert.equal(
        active.send(dataFrame("must not upload", true), true),
        false,
      );
      assert.equal(h.sent.length, 3);
    }
    h.receive(
      encodeEnvelope(
        sibling.streamID,
        openBytesFrame(1, 1, 2, 0, "sibling"),
        true,
      ),
    );
    assert.equal(
      Buffer.from((await sibling.result).body).toString(),
      "sibling",
    );
    h.receive(encodeEnvelope(active.streamID, response.subarray(5), true));
    assert.equal(
      Buffer.from((await active.result).body).toString(),
      "response after STOP",
    );
    assert.equal(h.client.pending.size, 0);
    if (kind === "smoke")
      assert.equal(active.send(dataFrame("late"), false), false);
  });

  test(`${kind}: STOP followed by empty FIN completes no-response exchange`, async (t) => {
    const h = harness(t, kind);
    const active = h.begin(true);
    h.receive(control(active.streamID, 3, 55));
    h.receive(encodeEnvelope(active.streamID, Buffer.alloc(0), true));
    assert.equal(await active.result, null);
  });

  test(`${kind}: incoming RESET after STOP preserves actual response error`, async (t) => {
    const h = harness(t, kind);
    const active = h.begin();
    const rejection = assert.rejects(active.result, /987/);
    h.receive(control(active.streamID, 3, 123));
    h.receive(control(active.streamID, 2, 987));
    await rejection;
    assert.equal(h.client.pending.size, 0);
  });

  test(`${kind}: connection close after STOP preserves connection reason`, async (t) => {
    const h = harness(t, kind);
    const active = h.begin();
    const rejection = assert.rejects(active.result, /4002.*kicked by peer/);
    h.receive(control(active.streamID, 3, 123));
    h.close();
    await rejection;
    assert.equal(h.client.pending.size, 0);
  });

  test(`${kind}: STOP leaves original response deadline active`, async (t) => {
    const h = harness(t, kind);
    const active = h.begin(false, 20);
    const rejection = assert.rejects(active.result, /timeout|超时/);
    const timer = h.client.pending.get(active.streamID).timer;
    h.receive(control(active.streamID, 3, 123));
    if (kind === "browser") {
      assert.ok(h.timers.has(timer));
      h.timers.get(timer)();
    }
    await rejection;
    assert.equal(h.client.pending.size, 0);
  });

  test(`${kind}: STOP on a push preserves inbound bytes and suppresses reverse FIN`, async (t) => {
    const h = harness(t, kind);
    const body = Buffer.concat([
      Buffer.from([0, 0]),
      Buffer.from('{"ok":true,"type":"push"}'),
    ]);
    const frame = openBytesFrame(2, 1, 2, 1, body);
    const events = [];
    if (kind === "browser") h.client.onPush = (event) => events.push(event);
    h.receive(encodeEnvelope(1n, frame.subarray(0, 7), false));
    h.receive(control(1n, 3, 44));
    h.receive(encodeEnvelope(1n, frame.subarray(7), true));
    assert.equal((kind === "browser" ? events : h.client.events).length, 1);
    assert.equal(h.sent.length, 1);
    assert.equal(h.sent[0][1], 2);
    assert.equal(h.client.pushes.size, 0);
    if (kind === "smoke") assert.equal(h.client.stoppedPushUploads.size, 0);
  });

  test(`${kind}: RESET discards partial push state`, (t) => {
    const h = harness(t, kind);
    h.receive(encodeEnvelope(1n, Buffer.from([0, 1]), false));
    h.receive(control(1n, 3, 44));
    h.receive(control(1n, 2, 45));
    assert.equal(h.client.pushes.size, 0);
    if (kind === "smoke") assert.equal(h.client.stoppedPushUploads.size, 0);
  });
}

test("smoke: local STOP still allows request upload and peer RESET rejects response", async (t) => {
  const h = harness(t, "smoke");
  const active = h.begin();
  const rejection = assert.rejects(active.result, /RESET \(258\)/);
  active.stop(0x102);
  assert.equal(active.send(dataFrame("tail", true), true), true);
  h.receive(control(active.streamID, 2, 0x102));
  await rejection;
});

test("smoke: local RESET stops upload while retaining a committed response", async (t) => {
  const h = harness(t, "smoke");
  const active = h.begin();
  active.reset(77);
  assert.equal(active.send(dataFrame("tail"), false), false);
  h.receive(
    encodeEnvelope(
      active.streamID,
      openBytesFrame(1, 1, 2, 0, "committed"),
      true,
    ),
  );
  assert.equal((await active.result).body.toString(), "committed");
});

test("smoke: socket error is preserved through subsequent close", async (t) => {
  const h = harness(t, "smoke");
  const active = h.begin();
  const failure = new Error("ECONNRESET from TLS");
  const rejection = assert.rejects(active.result, (error) => error === failure);
  h.receive(control(active.streamID, 3, 5));
  h.client.failConnection(failure);
  h.close();
  await rejection;
});

for (const terminal of ["FIN", "RESET"]) {
  test(`smoke: response ${terminal} before STOP still stops an unfinished upload`, async (t) => {
    const h = harness(t, "smoke");
    const active = h.begin();
    const outcome =
      terminal === "RESET"
        ? assert.rejects(active.result, /RESET \(987\)/)
        : active.result;
    h.receive(
      terminal === "RESET"
        ? control(active.streamID, 2, 987)
        : encodeEnvelope(
            active.streamID,
            openBytesFrame(1, 1, 2, 0, "early response"),
            true,
          ),
    );
    await outcome;
    assert.equal(h.client.pending.size, 0);
    h.receive(control(active.streamID, 3, 123));
    assert.equal(active.send(dataFrame("must not upload", true), true), false);
    assert.equal(h.sent.at(-1)[1], 2);
    assert.equal(h.sent.at(-1).readUInt32BE(12), 123);
    assert.equal(h.client.uploads.size, 0);
  });
}

test("smoke: WebSocket close frame retains its code and reason after STOP", async (t) => {
  const h = harness(t, "smoke");
  const active = h.begin();
  const rejection = assert.rejects(active.result, /4003.*redirect/);
  h.receive(control(active.streamID, 3, 9));
  const payload = Buffer.alloc(2 + Buffer.byteLength("redirect"));
  payload.writeUInt16BE(4003);
  payload.write("redirect", 2);
  h.client.upgraded = true;
  h.client.input = Buffer.concat([
    Buffer.from([0x88, payload.length]),
    payload,
  ]);
  h.client.drainWebSocket();
  await rejection;
  assert.equal(h.client.websocketCloseCode, 4003);
  assert.equal(h.client.uploads.size, 0);
});

test("browser: truncated OPEN rejects just its request and clears the timer", async (t) => {
  const h = harness(t, "browser");
  const bad = h.begin();
  const sibling = h.begin();
  const rejected = assert.rejects(bad.result, /OPEN/);
  h.receive(encodeEnvelope(bad.streamID, Buffer.from([0, 1]), true));
  await rejected;
  assert.equal(h.timers.size, 1);
  const frame = openBytesFrame(1, 1, 2, 0, "sibling");
  h.receive(encodeEnvelope(sibling.streamID, frame, true));
  assert.equal(Buffer.from((await sibling.result).body).toString(), "sibling");
  assert.equal(h.timers.size, 0);
});

test("browser: failed send leaves no exchange or timeout behind", async (t) => {
  const h = harness(t, "browser");
  h.socket.send = () => {
    throw new Error("write failed");
  };
  await assert.rejects(h.begin().result, /write failed/);
  assert.equal(h.client.pending.size, 0);
  assert.equal(h.timers.size, 0);
});

test("browser: a no-response command can still receive a Gateway error", async (t) => {
  const h = harness(t, "browser");
  const active = h.begin(true);
  const frame = openBytesFrame(0, 0, 0xf0, 0, "not admitted");
  h.receive(encodeEnvelope(active.streamID, frame, true));
  assert.equal((await active.result).route, 0xf0);
});

test("browser: timeout stops the response direction and a late FIN is ignored", async (t) => {
  const h = harness(t, "browser");
  const active = h.begin();
  const rejection = assert.rejects(active.result, /超时/);
  const timer = h.client.pending.get(active.streamID).timer;
  h.timers.get(timer)();
  await rejection;
  assert.equal(h.sent.at(-1)[1], 3);
  assert.equal(h.sent.at(-1).readBigUInt64BE(4), active.streamID);
  h.receive(encodeEnvelope(active.streamID, Buffer.alloc(0), true));
  assert.equal(h.client.pending.size, 0);
  assert.equal(h.timers.size, 0);
});

test("browser: invalid transport records close cleanly and reject all streams", async (t) => {
  for (const record of [
    encodeEnvelope(1n << 62n, Buffer.alloc(0), true),
    encodeEnvelope(2n, Buffer.alloc(0), false),
    encodeEnvelope(0n, Buffer.alloc(0), false, 1, 1),
    encodeEnvelope(0n, Buffer.alloc(1), false, 2),
    encodeEnvelope(0n, Buffer.alloc(0), true, 3),
    encodeEnvelope(1n, Buffer.alloc(0), false, 4),
  ]) {
    await t.test(record.toString("hex"), async (t) => {
      const h = harness(t, "browser");
      const a = assert.rejects(h.begin().result, /WSS/);
      const b = assert.rejects(h.begin().result, /WSS/);
      h.receive(record);
      await Promise.all([a, b]);
      assert.equal(h.socket.readyState, 3);
      assert.equal(h.client.pending.size, 0);
      assert.equal(h.timers.size, 0);
    });
  }
});

test("smoke: Gateway rejection is distinct from a malformed response", async (t) => {
  const h = harness(t, "smoke");
  const malformed = h.begin();
  const denied = h.begin(true);
  const first = assert.rejects(malformed.result, /truncated/);
  const second = assert.rejects(denied.result, GatewayError);
  h.receive(encodeEnvelope(malformed.streamID, Buffer.from([0, 1]), true));
  const frame = openBytesFrame(0, 0, 0xf0, 0, "backend unavailable");
  h.receive(encodeEnvelope(denied.streamID, frame, true));
  await Promise.all([first, second]);
  assert.equal(h.client.pending.size, 0);
});

test("browser: fragmented pushes are bounded and reset releases a slot", (t) => {
  const h = harness(t, "browser");
  const fragment = (id) => encodeEnvelope(id, Buffer.from([0, 1]), false);
  for (let i = 0n; i < 64n; i++) h.receive(fragment(4n * i + 1n));
  h.receive(control(1n, 2, 0));
  h.receive(fragment(257n));
  assert.equal(h.client.pushes.size, 64);
  assert.equal(h.socket.readyState, 1);
  h.receive(fragment(261n));
  assert.equal(h.client.pushes.size, 0);
  assert.equal(h.socket.readyState, 3);
});

test("probe: server frames split across reads retain the next frame", () => {
  const next = Buffer.from([0x8a, 0]);
  for (const size of [125, 126, 65535, 65536]) {
    const header = Buffer.alloc(size < 126 ? 2 : size < 65536 ? 4 : 10);
    header[0] = 0x82;
    header[1] = size < 126 ? size : size < 65536 ? 126 : 127;
    if (header.length === 4) header.writeUInt16BE(size, 2);
    if (header.length === 10) header.writeBigUInt64BE(BigInt(size), 2);
    const payload = Buffer.alloc(size, 42);
    const wire = Buffer.concat([header, payload, next]);
    for (let n = 0; n <= header.length; n++)
      assert.equal(readServerFrame(wire.subarray(0, n)), null);
    assert.equal(readServerFrame(wire.subarray(0, header.length + size - 1)), null);
    const frame = readServerFrame(wire);
    assert.equal(frame.opcode, 2);
    assert.deepEqual(frame.payload, payload);
    assert.deepEqual(frame.rest, next);
  }
});

test("probe: invalid records and incomplete rejections remain protocol errors", async (t) => {
  const empty = Buffer.alloc(0);
  for (const wire of [
    encodeEnvelope(1n << 62n, empty),
    encodeEnvelope(2n, empty),
    encodeEnvelope(0n, empty, false, 1, 1),
    encodeEnvelope(0n, Buffer.from([1]), false, 2),
    encodeEnvelope(0n, empty, true, 3),
    encodeEnvelope(1n, empty, false, 4),
    encodeEnvelope(0n, empty, false, 5),
    encodeEnvelope(0n, empty).subarray(0, 19),
    Buffer.concat([encodeEnvelope(0n, empty), Buffer.from([1])]),
  ]) assert.throws(() => decodeEnvelope(wire), /WSS/);

  const h = harness(t, "smoke");
  const active = h.begin(true);
  const rejected = assert.rejects(active.result, /missing EOF/);
  const invalid = openBytesFrame(0, 0, 0xf0, 0, "not admitted", false);
  h.receive(encodeEnvelope(active.streamID, invalid));
  await rejected;
  assert.equal(h.client.pending.size, 0);
});

test("probe: final upload cannot be sent twice and exhausted IDs never register", async (t) => {
  const h = harness(t, "smoke");
  h.client.nextStreamID = (1n << 62n) - 4n;
  const active = h.begin(true);
  assert.equal(active.send(dataFrame("last", true), true), true);
  assert.equal(active.send(dataFrame("extra", true), true), false);
  h.receive(encodeEnvelope(active.streamID, Buffer.alloc(0)));
  await active.result;
  assert.throws(() => h.begin(), /exhausted/);
  assert.equal(h.client.pending.size, 0);
  assert.equal(h.client.uploads.size, 0);
});

test("probe: subscribe before sending and match every push to the reply", async () => {
  const listeners = [];
  const receiver = (id) => ({
    waitForPush(matches) {
      const message = { id, text: "hello" };
      assert.ok(!matches({ payload: { type: "typing", message } }));
      assert.ok(!matches({ payload: { type: "message", message: { id, text: "older" } } }));
      const event = { payload: { type: "message", message } };
      assert.ok(matches(event));
      return new Promise((resolve) => listeners.push(() => resolve(event)));
    },
  });
  const sender = {
    command(request) {
      assert.deepEqual(request, { type: "send_message", group_id: 7, text: "hello" });
      assert.equal(listeners.length, 2);
      for (const deliver of listeners.splice(0)) deliver();
      return { message: { id: 42 } };
    },
  };
  const send = (...ids) => sendAndExpectPush(sender, 7, "hello", ...ids.map(receiver));
  assert.equal(await send(42, 42), 42);
  await assert.rejects(send(42, 43), /disagree/);
  await assert.rejects(send(), /at least one/);
});
