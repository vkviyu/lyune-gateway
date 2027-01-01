// IM commands always use the client and token that authenticated together.
import { openFrame } from "./wss-codec.mjs";

const textDecoder = new TextDecoder("utf-8", { fatal: true });

export async function authenticate(client, username, password, action = "login") {
  const auth = await client.exchange(
    openFrame(0, 0, 0x10, 0, { action, username, password }),
  );
  if (
    auth.type !== 0 ||
    auth.dest !== 0 ||
    auth.route !== 0x11 ||
    auth.body.length < 12
  ) {
    throw new Error(
      `authentication rejected: route=0x${auth.route.toString(16)} body=${auth.body.toString()}`,
    );
  }
  const destID = auth.body.readBigUInt64BE(0);
  const ttl = auth.body.readUInt32BE(8);
  const session = JSON.parse(textDecoder.decode(auth.body.subarray(12)));
  if (!session.ok || !session.token)
    throw new Error("authentication service returned invalid session");

  async function command(request) {
    const noResponse = request.type === "typing";
    const response = await client.exchange(
      openFrame(1, 1, 2, noResponse ? 1 : 0, { ...request, token: session.token }),
      noResponse,
    );
    if (noResponse) return { ok: true, type: "accepted" };
    if (response.type !== 0 || response.dest !== 1)
      throw new Error("invalid service response");
    const result = JSON.parse(textDecoder.decode(response.body));
    if (!result.ok) throw new Error(result.error ?? "service rejected request");
    return result;
  }

  async function createGroup(name) {
    const { group } = await command({ type: "create_group", name });
    if (!group?.id || !group.invite_code) throw new Error("create_group returned no group");
    return group;
  }

  async function joinGroup(group) {
    const joined = await command({ type: "join_group", invite_code: group.invite_code });
    if (joined.group?.id !== group.id) throw new Error("joined group ID mismatch");
    return joined;
  }

  return { ...session, destID, ttl, command, createGroup, joinGroup };
}

// Subscribe before sending. A fast push can arrive before the command reply.
export async function sendAndExpectPush(sender, groupID, text, ...receivers) {
  if (!receivers.length) throw new Error("expected at least one push receiver");
  const matches = (event) =>
    event.payload?.type === "message" && event.payload.message?.text === text;
  const [pushes, reply] = await Promise.all([
    Promise.all(receivers.map((receiver) => receiver.waitForPush(matches))),
    sender.command({ type: "send_message", group_id: groupID, text }),
  ]);
  const id = reply.message?.id;
  if (!id || pushes.some((event) => event.payload.message.id !== id)) {
    throw new Error('send_message response and pushes disagree for ' + text);
  }
  return id;
}
