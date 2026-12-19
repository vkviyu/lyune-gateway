import type { Group, Message, Presence, User } from "./model.ts";

export type Room = {
  group: Group;
  messages: Message[];
  presence: Presence[];
  typing: { user: User; expires: number }[];
};

type Update =
  | { type: "select"; group: Group }
  | { type: "messages"; messages: Message[] }
  | { type: "presence"; groupID: number; presence: Presence[] }
  | { type: "typing"; groupID: number; user: User; expires: number }
  | { type: "expire"; now: number };

// History, a send reply and a push can arrive in any order for the same ID.
function mergeMessages(current: Message[], incoming: Message[]) {
  const byID = new Map(current.map((message) => [message.id, message]));
  for (const message of incoming) byID.set(message.id, message);
  return [...byID.values()].sort((left, right) => left.id - right.id);
}

export function updateRoom(room: Room | null, update: Update): Room | null {
  if (update.type === "select") {
    if (room?.group.id === update.group.id) return room;
    return { group: update.group, messages: [], presence: [], typing: [] };
  }
  if (!room) return null;
  if ("groupID" in update && update.groupID !== room.group.id) return room;
  switch (update.type) {
    case "messages": {
      const incoming = update.messages.filter(
        (item) => item.group_id === room.group.id,
      );
      if (!incoming.length) return room;
      return { ...room, messages: mergeMessages(room.messages, incoming) };
    }
    case "presence":
      return { ...room, presence: update.presence };
    case "typing":
      return {
        ...room,
        typing: [
          ...room.typing.filter((entry) => entry.user.id !== update.user.id),
          { user: update.user, expires: update.expires },
        ],
      };
    case "expire":
      return {
        ...room,
        typing: room.typing.filter((entry) => entry.expires > update.now),
      };
  }
}
