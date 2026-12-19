import { config } from "../config";
import { WssImSession } from "../wss_session.ts";
import { AgentSession } from "./agent.ts";
import type { Credentials, ImSession, TransportMode } from "./model.ts";

const sessionKey = "lyune-im-session-id";
const transportKey = "lyune-im-session-transport";

export async function login(
  mode: TransportMode,
  target: string,
  credentials: Credentials,
): Promise<ImSession> {
  if (mode === "raw-quic")
    return AgentSession.login(config.clientAgentBaseURL, credentials);

  const direct = await WssImSession.connect(target);
  try {
    await direct.authenticate(
      credentials.action,
      credentials.username,
      credentials.password,
    );
    return direct;
  } catch (error) {
    direct.close();
    throw error;
  }
}

export function remember(session: ImSession | null) {
  if (session?.mode === "raw-quic") {
    sessionStorage.setItem(sessionKey, session.status.session_id);
    sessionStorage.setItem(transportKey, session.mode);
  } else {
    sessionStorage.removeItem(sessionKey);
    sessionStorage.removeItem(transportKey);
  }
}

export function savedSession() {
  return sessionStorage.getItem(transportKey) === "raw-quic"
    ? sessionStorage.getItem(sessionKey)
    : null;
}

export function restore(id: string, signal: AbortSignal) {
  return AgentSession.restore(config.clientAgentBaseURL, id, signal);
}
