import { type FormEvent, useEffect, useRef, useState } from "react";
import type { Group, ImSession, Message } from "./im/model";

type Props = {
  activeGroup: Group;
  client: ImSession;
  delivered: (message: Message) => void;
  onError: (error: unknown) => void;
};

export function Composer({ activeGroup, client, delivered, onError }: Props) {
  const [draft, setDraft] = useState("");
  const [sending, setSending] = useState(false);
  const lastTypingSentAt = useRef(0);
  const groupID = activeGroup.id;

  useEffect(() => {
    if (!draft.trim()) return;
    const timer = window.setTimeout(() => {
      const now = Date.now();
      if (now - lastTypingSentAt.current < 1200) return;
      lastTypingSentAt.current = now;
      void client
        .command({ type: "typing", group_id: groupID })
        .catch(() => undefined);
    }, 220);
    return () => window.clearTimeout(timer);
  }, [draft, groupID, client]);

  async function sendMessage(event: FormEvent) {
    event.preventDefault();
    const text = draft.trim();
    if (!text || sending) return;
    setDraft("");
    setSending(true);
    try {
      const result = await client.command({
        type: "send_message",
        group_id: groupID,
        text,
      });
      if (result.message) delivered(result.message);
    } catch (error) {
      setDraft((current) => current || text);
      onError(error);
    } finally {
      setSending(false);
    }
  }

  return (
    <form className="composer" onSubmit={sendMessage}>
      <textarea
        rows={2}
        value={draft}
        onChange={(event) => setDraft(event.target.value)}
        onKeyDown={(event) => {
          if (
            event.key === "Enter" &&
            !event.shiftKey &&
            !event.nativeEvent.isComposing
          ) {
            event.preventDefault();
            event.currentTarget.form?.requestSubmit();
          }
        }}
        placeholder={`发消息到 #${activeGroup.name}，Enter 发送，Shift+Enter 换行`}
      />
      <button disabled={!draft.trim() || sending}>
        {sending ? "发送中" : "发送"}
      </button>
    </form>
  );
}
