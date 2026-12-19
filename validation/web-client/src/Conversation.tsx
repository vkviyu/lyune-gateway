import { useEffect, useRef } from "react";
import type { Room } from "./im/room";
import type { ImSession, Message } from "./im/model";
import { Composer } from "./Composer";

type Props = {
  client: ImSession;
  room: Room;
  delivered: (message: Message) => void;
  onError: (error: unknown) => void;
};

function timeLabel(value: string) {
  return new Date(value).toLocaleTimeString("zh-CN", {
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  });
}

export function Conversation({ client, room, delivered, onError }: Props) {
  const { group: activeGroup, presence, messages, typing } = room;
  const chatEnd = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    chatEnd.current?.scrollIntoView({ behavior: "smooth" });
  }, [messages]);

  return (
    <>
      <div className="invite-strip">
        <span>邀请码</span>
        <code>{activeGroup.invite_code}</code>
        <button
          onClick={() =>
            void navigator.clipboard
              .writeText(activeGroup.invite_code)
              .catch(onError)
          }
        >
          复制
        </button>
        <span className="presence-summary">
          {presence.filter((item) => item.online).length}/{presence.length}{" "}
          位用户在线 ·{" "}
          {presence.reduce((total, item) => total + item.online_sessions, 0)}{" "}
          条连接
        </span>
      </div>
      <div className="message-list">
        {messages.length === 0 && (
          <div className="day-divider">
            <span>还没有消息</span>
          </div>
        )}
        {messages.map((message) => {
          const own = message.sender.id === client.status.user?.id;
          return (
            <article className={`message ${own ? "own" : ""}`} key={message.id}>
              <div className="message-avatar">
                {message.sender.username.slice(0, 1).toUpperCase()}
              </div>
              <div className="message-content">
                <div className="message-meta">
                  <strong>{message.sender.username}</strong>
                  <time>{timeLabel(message.created_at)}</time>
                  <small>#{message.id}</small>
                </div>
                <p>{message.text}</p>
              </div>
            </article>
          );
        })}
        <div ref={chatEnd} />
      </div>
      <div className="typing-state">
        {typing.length > 0
          ? `${typing.map(({ user }) => user.username).join("、")} 正在输入…`
          : " "}
      </div>
      <Composer
        activeGroup={activeGroup}
        client={client}
        delivered={delivered}
        onError={onError}
      />
    </>
  );
}
