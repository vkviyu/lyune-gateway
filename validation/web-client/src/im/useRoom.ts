import { useEffect, useReducer, useState } from "react";
import { updateRoom } from "./room";
import {
  errorNotice,
  type ImSession,
  type Notice,
  type PushState,
} from "./model";

export function useRoom(
  client: ImSession,
  setNotice: (notice: Notice) => void,
) {
  const [room, dispatch] = useReducer(updateRoom, null);
  const [pushState, setPushState] = useState<PushState>("listening");
  const closed = pushState === "closed";
  const groupID = room?.group.id;
  const expires = room?.typing[0]?.expires;

  // Keep one subscription for the full session, including group switches.
  useEffect(
    () =>
      client.subscribe({
        state(state, reason) {
          setPushState(state);
          if (reason) setNotice({ tone: "error", text: reason });
        },
        event({ payload }) {
          const { type, message, user, group_id } = payload;
          const self = client.status.user?.id;
          if (type === "message" && message) {
            dispatch({ type: "messages", messages: [message] });
            if (message.sender.id !== self)
              setNotice({
                tone: "info",
                text: message.sender.username + " 发来一条新消息",
              });
          } else if (
            type === "typing" &&
            user &&
            user.id !== self &&
            group_id !== undefined
          ) {
            dispatch({
              type: "typing",
              groupID: group_id,
              user,
              expires: Date.now() + 2200,
            });
          }
        },
      }),
    [client, setNotice],
  );

  useEffect(() => {
    if (groupID === undefined || closed) return;
    let stopped = false;
    let timer: number | undefined;

    void client
      .command({ type: "history", group_id: groupID })
      .then((result) => {
        if (!stopped)
          dispatch({ type: "messages", messages: result.messages ?? [] });
      })
      .catch((error) => {
        if (!stopped) setNotice(errorNotice(error));
      });

    async function refreshPresence(id: number) {
      try {
        const result = await client.command({ type: "presence", group_id: id });
        if (!stopped)
          dispatch({
            type: "presence",
            groupID: id,
            presence: result.presence ?? [],
          });
      } catch {
        // A transient presence failure does not stop history or message delivery.
      }
      if (!stopped)
        timer = window.setTimeout(() => void refreshPresence(id), 5000);
    }

    void refreshPresence(groupID);
    return () => {
      stopped = true;
      window.clearTimeout(timer);
    };
  }, [client, groupID, closed, setNotice]);

  useEffect(() => {
    if (expires === undefined) return;
    const timer = window.setTimeout(
      () => {
        dispatch({ type: "expire", now: Math.max(Date.now(), expires) });
      },
      Math.max(0, expires - Date.now()),
    );
    return () => window.clearTimeout(timer);
  }, [expires]);

  return { room, dispatch, pushState };
}
