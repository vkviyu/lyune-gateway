import { type FormEvent, useState } from "react";
import { config } from "./config";
import { login } from "./im/session";
import {
  errorNotice,
  type ImSession,
  type Notice,
  type TransportMode,
} from "./im/model";

type Props = {
  initialMode: TransportMode;
  enter: (session: ImSession, notice: Notice) => void;
};

export function Login({ initialMode, enter }: Props) {
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [transportMode, setTransportMode] = useState(initialMode);
  const [wssURL, setWssURL] = useState(config.wssURL);
  const [authMode, setAuthMode] = useState<"login" | "register">("register");
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState<Notice | null>(null);

  async function authenticate(event: FormEvent) {
    event.preventDefault();
    if (busy) return;
    setBusy(true);
    setNotice(null);
    try {
      const active = await login(transportMode, wssURL, {
        action: authMode,
        username,
        password,
      });
      const action = authMode === "register" ? "注册并登录" : "登录";
      enter(active, {
        tone: "ok",
        text: `${action}成功，后端授予 dest_id ${active.status.dest_id}`,
      });
    } catch (error) {
      setNotice(errorNotice(error));
      setBusy(false);
    }
  }

  return (
    <main className="auth-shell">
      <section className="auth-story">
        <p className="eyebrow">LYUNE / MAC STAGE · REAL IM</p>
        <h1>
          通过网关登录
          <br />
          和群里的朋友聊天
        </h1>
        <p className="lead">
          默认由浏览器直接建立 <code>WSS → TransportSession</code>，也可切换 Raw
          QUIC 对照。两条传输共用同一套认证、Exchange、路由和推送语义。
        </p>
        <div className="path-card">
          {(transportMode === "wss"
            ? [
                "Web :5173",
                "WSS :8444",
                "Gateway Core",
                "Reactor :9443",
                "SQLite",
              ]
            : [
                "Web :5173",
                "Agent :8787",
                "Raw QUIC :8443",
                "Reactor :9443",
                "SQLite",
              ]
          ).map((label, index) => (
            <div className="path-node" key={label}>
              <span>{String(index + 1).padStart(2, "0")}</span>
              {label}
            </div>
          ))}
        </div>
      </section>
      <section className="auth-card">
        <div className="auth-tabs">
          <button
            className={authMode === "register" ? "active" : ""}
            onClick={() => setAuthMode("register")}
          >
            注册
          </button>
          <button
            className={authMode === "login" ? "active" : ""}
            onClick={() => setAuthMode("login")}
          >
            登录
          </button>
        </div>
        <div className="auth-title">
          <span className="live-dot" />
          <div>
            <h2>{authMode === "register" ? "创建真实用户" : "验证已有用户"}</h2>
            <p>密码不少于 8 位，用户名为 3–24 位字母、数字或下划线。</p>
          </div>
        </div>
        <form onSubmit={authenticate}>
          <div className="auth-tabs">
            <button
              type="button"
              className={transportMode === "wss" ? "active" : ""}
              disabled={busy}
              onClick={() => setTransportMode("wss")}
            >
              浏览器直连 WSS
            </button>
            <button
              type="button"
              className={transportMode === "raw-quic" ? "active" : ""}
              disabled={busy}
              onClick={() => setTransportMode("raw-quic")}
            >
              Raw QUIC 对照
            </button>
          </div>
          <label>
            用户名
            <input
              autoFocus
              autoComplete="username"
              value={username}
              onChange={(event) => setUsername(event.target.value)}
              placeholder="alice_01"
            />
          </label>
          <label>
            密码
            <input
              type="password"
              autoComplete={
                authMode === "register" ? "new-password" : "current-password"
              }
              value={password}
              onChange={(event) => setPassword(event.target.value)}
              placeholder="至少 8 位"
            />
          </label>
          <details>
            <summary>本地网关连接参数</summary>
            {transportMode === "wss" ? (
              <>
                <label>
                  WSS URL
                  <input
                    value={wssURL}
                    onChange={(event) => setWssURL(event.target.value)}
                  />
                </label>
                <p className="dev-warning">
                  浏览器不能跳过 WSS 证书校验；首次运行需在
                  macOS/浏览器中信任项目的 server.crt。
                </p>
              </>
            ) : (
              <p className="dev-warning">
                Raw QUIC 连接目标、TLS SNI 和证书策略由本地 client-agent
                配置决定。
              </p>
            )}
          </details>
          <button className="primary wide" disabled={busy}>
            {busy
              ? "正在走完整认证链路…"
              : authMode === "register"
                ? "注册并进入 Lyune"
                : "登录 Lyune"}
          </button>
        </form>
        {notice && <p className={`notice ${notice.tone}`}>{notice.text}</p>}
        <p className="auth-footnote">
          认证服务通过网关授予用户身份和 <code>dest_id</code>。
        </p>
      </section>
    </main>
  );
}
