import type {
  Command,
  CommandResponse,
  Credentials,
  ImSession,
  Listener,
  PushEvent,
  SessionStatus,
} from "./model.ts";

class MissingSession extends Error {}

async function api<T>(
  base: string,
  path: string,
  init?: RequestInit,
): Promise<T> {
  const response = await fetch(`${base}/api/im/${path}`, init);
  const payload = await response.json();
  if (response.status === 404) throw new MissingSession(payload.error);
  if (!response.ok) throw new Error(payload.error ?? `HTTP ${response.status}`);
  return payload as T;
}

function post(body: object): RequestInit {
  return {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  };
}

// The agent owns the QUIC connection across tab reloads. Only the cursor is
// held by this subscriber, so polling can resume without consuming another tab's events.
export class AgentSession implements ImSession {
  readonly mode = "raw-quic";
  readonly status: SessionStatus;
  private readonly base: string;
  private readonly query: string;
  private cursor = 0;

  private constructor(base: string, status: SessionStatus) {
    this.status = status;
    this.base = base;
    this.query = `session_id=${encodeURIComponent(status.session_id)}`;
  }

  static async login(base: string, credentials: Credentials) {
    const status = await api<SessionStatus>(base, "auth", post(credentials));
    return new AgentSession(base, status);
  }

  static async restore(base: string, id: string, signal: AbortSignal) {
    const path = `status?session_id=${encodeURIComponent(id)}`;
    const status = await api<SessionStatus>(base, path, { signal });
    if (!status.connected || !status.authenticated)
      throw new MissingSession("登录已失效");
    return new AgentSession(base, status);
  }

  async command(request: Command) {
    const body = post({ ...request, session_id: this.status.session_id });
    const result = await api<CommandResponse>(this.base, "command", body);
    if (!result.ok) throw new Error(result.error ?? "后端拒绝了请求");
    return result;
  }

  subscribe(listener: Listener) {
    const controller = new AbortController();
    const { signal } = controller;
    let timer: number | undefined;

    const poll = async () => {
      const path = `events?${this.query}&after=${this.cursor}&timeout_ms=25000`;
      try {
        const result = await api<{ events: PushEvent[] }>(this.base, path, {
          signal,
        });
        if (signal.aborted) return;
        // Both a long-poll timeout and a closed QUIC connection return [].
        // Check once before polling again to avoid spinning on a dead session.
        if (!result.events.length) {
          const status = await api<SessionStatus>(
            this.base,
            `status?${this.query}`,
            { signal },
          );
          if (signal.aborted) return;
          if (!status.connected) {
            listener.state(
              "closed",
              status.connection_closed_by ?? "QUIC 已关闭",
            );
            return;
          }
        }
        listener.state("listening");
        for (const event of result.events) {
          if (event.seq <= this.cursor) continue;
          this.cursor = event.seq;
          listener.event(event);
        }
        if (!signal.aborted) void poll();
      } catch (error) {
        if (signal.aborted) return;
        if (error instanceof MissingSession) {
          listener.state("closed", error.message);
          return;
        }
        listener.state("retrying");
        timer = window.setTimeout(poll, 800);
      }
    };

    listener.state("listening");
    void poll();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }

  async close() {
    await api(
      this.base,
      "logout",
      post({ session_id: this.status.session_id }),
    );
  }
}
