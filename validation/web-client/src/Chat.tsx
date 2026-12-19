import { useState } from "react";
import { Conversation } from "./Conversation";
import { Sidebar } from "./Sidebar";
import { errorNotice, type ImSession, type Notice } from "./im/model";
import { useRoom } from "./im/useRoom";

type Props = {
  session: ImSession;
  welcome: Notice | null;
  logout: () => void;
};

export function Chat({ session: client, welcome, logout }: Props) {
  const { status: session, mode: transportMode } = client;
  const [notice, setNotice] = useState(welcome);
  const { room, dispatch, pushState } = useRoom(client, setNotice);
  const activeGroup = room?.group;

  return (
    <main className="app-shell">
      <Sidebar
        client={client}
        activeGroupID={activeGroup?.id}
        openGroup={(group) => {
          setNotice(null);
          dispatch({ type: "select", group });
        }}
        setNotice={setNotice}
        logout={logout}
      />
      <section className="chat-pane">
        <header className="chat-header">
          <div>
            <p className="eyebrow">SERVICE 1/2 · SQLITE AUTHORIZATION</p>
            <h2>{activeGroup ? activeGroup.name : "选择或创建一个群组"}</h2>
          </div>
          <div className="transport-status">
            <span
              className={pushState === "listening" ? "online-dot" : "warn-dot"}
            />
            <div>
              <strong>
                {pushState === "listening"
                  ? ".peer 实时监听中"
                  : pushState === "closed"
                    ? "推送通道已关闭"
                    : "推送通道重试中"}
              </strong>
              <small>
                {transportMode === "wss"
                  ? session.target
                  : `${session.local_address} → ${session.remote_address}`}{" "}
                · {session.alpn}
              </small>
            </div>
          </div>
        </header>

        {notice && (
          <div className={`toast ${notice.tone}`}>
            <span>{notice.text}</span>
            <button onClick={() => setNotice(null)}>×</button>
          </div>
        )}

        {!room ? (
          <div className="welcome-state">
            <div className="orbit">
              <span>{transportMode === "wss" ? "WSS" : "QUIC"}</span>
            </div>
            <h3>用两个真实用户开始</h3>
            <p>
              当前标签页是 <strong>{session.user?.username}</strong>
              。创建群组后，在另一个标签页注册第二个用户并输入邀请码，双方随后会通过各自独立的{" "}
              {transportMode === "wss" ? "WSS" : "QUIC"} 会话收发消息。
            </p>
          </div>
        ) : (
          <Conversation
            key={room.group.id}
            room={room}
            client={client}
            delivered={(message) =>
              dispatch({ type: "messages", messages: [message] })
            }
            onError={(error) => setNotice(errorNotice(error))}
          />
        )}
        <footer className="protocol-footer">
          <span>AUTH TTL {session.admission_ttl_seconds}s</span>
          <span>SESSION {session.session_id.slice(0, 8)}…</span>
          <span>
            {transportMode === "wss" ? "lyune.v2/WSS" : "lyune/2/QUIC"} ·
            required / none · lifecycle
          </span>
        </footer>
      </section>
    </main>
  );
}
