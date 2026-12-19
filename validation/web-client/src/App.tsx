import { useEffect, useState } from "react";
import { Chat } from "./Chat";
import { Login } from "./Login";
import { remember, restore, savedSession } from "./im/session";
import type { ImSession, Notice, TransportMode } from "./im/model";

export default function App() {
  const [saved] = useState(savedSession);
  const [restoring, setRestoring] = useState(Boolean(saved));
  const [session, setSession] = useState<ImSession | null>(null);
  const [mode, setMode] = useState<TransportMode>(saved ? "raw-quic" : "wss");
  const [welcome, setWelcome] = useState<Notice | null>(null);

  useEffect(() => {
    if (!saved) return;
    const controller = new AbortController();
    const { signal } = controller;
    void restore(saved, signal)
      .then((active) => {
        if (!signal.aborted) setSession(active);
      })
      .catch(() => {
        if (!signal.aborted) remember(null);
      })
      .finally(() => {
        if (!signal.aborted) setRestoring(false);
      });
    return () => controller.abort();
  }, [saved]);

  useEffect(
    () => () => {
      // Only the agent can preserve a connection across a page reload.
      if (session?.mode === "wss") void session.close();
    },
    [session],
  );

  function enter(active: ImSession, notice: Notice) {
    remember(active);
    setMode(active.mode);
    setWelcome(notice);
    setSession(active);
  }

  function logout() {
    remember(null);
    setSession(null);
    setWelcome(null);
    if (session?.mode === "raw-quic")
      void Promise.resolve(session.close()).catch(() => undefined);
  }

  if (restoring) return <main className="auth-shell">正在恢复 QUIC 会话…</main>;
  if (!session) return <Login initialMode={mode} enter={enter} />;
  return <Chat session={session} welcome={welcome} logout={logout} />;
}
