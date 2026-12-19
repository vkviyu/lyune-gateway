import test from "node:test";
import assert from "node:assert/strict";
import { AgentSession } from "./src/im/agent.ts";
import { updateRoom } from "./src/im/room.ts";
import { openSocket } from "./src/wss/connect.ts";

const select = (id) => ({ type: "select", group: { id } });
const deliver = (...ids) => ({
  type: "messages",
  messages: ids.map((id) => ({ id, group_id: 7 })),
});

test("history, pushes and the send reply merge once regardless of order", () => {
  const empty = updateRoom(null, select(7));
  for (const events of [
    [deliver(2), deliver(1, 2), deliver(2, 3)],
    [deliver(1, 2), deliver(3), deliver(2)],
  ]) {
    const room = events.reduce(updateRoom, empty);
    assert.deepEqual(
      room.messages.map((message) => message.id),
      [1, 2, 3],
    );
  }
});

test("late deliveries never enter a different group", () => {
  const previous = updateRoom(updateRoom(null, select(7)), deliver(1));
  const current = updateRoom(previous, select(8));
  assert.deepEqual(current.messages, []);
  assert.equal(updateRoom(current, deliver(3)), current);
  assert.equal(
    updateRoom(current, { type: "presence", groupID: 7, presence: [{}] }),
    current,
  );
  assert.equal(
    updateRoom(current, { type: "typing", groupID: 7, user: { id: 2 } }),
    current,
  );
});

test("renewing typing keeps the newer deadline and switching groups clears it", () => {
  const typing = { type: "typing", groupID: 7, user: { id: 2 } };
  let room = updateRoom(null, select(7));
  room = updateRoom(room, { ...typing, expires: 100 });
  room = updateRoom(room, { ...typing, expires: 200 });
  assert.equal(updateRoom(room, { type: "expire", now: 100 }).typing.length, 1);
  assert.equal(updateRoom(room, { type: "expire", now: 200 }).typing.length, 0);
  assert.equal(updateRoom(room, select(8)).typing.length, 0);
});

test("an empty poll on a dead QUIC connection stops instead of spinning", async (t) => {
  const requests = [];
  const replies = [
    { session_id: "s", connected: true, authenticated: true },
    { events: [{ seq: 1 }, { seq: 1 }] },
    { events: [] },
    { connected: false, connection_closed_by: "peer closed" },
  ];
  t.mock.method(globalThis, "fetch", async (url) => {
    requests.push(url);
    if (!replies.length) throw new Error("unexpected extra request");
    return Response.json(replies.shift());
  });
  const oldWindow = globalThis.window;
  globalThis.window = globalThis;
  t.after(() => {
    globalThis.window = oldWindow;
  });
  const client = await AgentSession.restore(
    "",
    "s",
    new AbortController().signal,
  );
  const events = [];
  const closed = Promise.withResolvers();
  const unsubscribe = client.subscribe({
    event(event) {
      events.push(event.seq);
    },
    state(state, reason) {
      if (state === "closed") closed.resolve(reason);
    },
  });
  assert.equal(await closed.promise, "peer closed");
  assert.deepEqual(events, [1]);
  assert.match(requests[2], /after=1/);
  assert.equal(requests.length, 4);
  unsubscribe();
});

test("a subprotocol mismatch rejects before opening a session", async (t) => {
  const oldSocket = globalThis.WebSocket;
  const oldWindow = globalThis.window;
  globalThis.window = globalThis;
  let closed;
  globalThis.WebSocket = class extends EventTarget {
    constructor() {
      super();
      this.protocol = "other";
      queueMicrotask(() => this.dispatchEvent(new Event("open")));
    }
    close(code) {
      closed = code;
    }
  };
  t.after(() => {
    globalThis.WebSocket = oldSocket;
    globalThis.window = oldWindow;
  });
  await assert.rejects(openSocket("wss://test", 1000), /lyune\.v2/);
  assert.equal(closed, 4001);
});
