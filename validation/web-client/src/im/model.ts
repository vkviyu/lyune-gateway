export type User = { id: number; username: string };
export type Group = {
  id: number;
  name: string;
  invite_code: string;
  owner_id: number;
  joined_at?: string;
};
export type Message = {
  id: number;
  group_id: number;
  sender: User;
  text: string;
  created_at: string;
};
export type Presence = { user: User; online: boolean; online_sessions: number };

export type SessionStatus = {
  session_id: string;
  connected: boolean;
  authenticated: boolean;
  target?: string;
  alpn?: string;
  local_address?: string;
  remote_address?: string;
  connected_at?: string;
  dest_id?: number;
  admission_ttl_seconds?: number;
  user?: User;
  connection_closed_by?: string;
};

export type CommandResponse = {
  ok: boolean;
  type: string;
  error?: string;
  user?: User;
  group?: Group;
  groups?: Group[];
  message?: Message;
  messages?: Message[];
  presence?: Presence[];
  group_id?: number;
};

export type PushEvent = {
  seq: number;
  received_at: string;
  targets: number[];
  payload: CommandResponse;
};

export type TransportMode = "wss" | "raw-quic";

export type Credentials = {
  action: "login" | "register";
  username: string;
  password: string;
};

export type Command =
  | { type: "list_groups" }
  | { type: "create_group"; name: string }
  | { type: "join_group"; invite_code: string }
  | { type: "history" | "presence" | "typing"; group_id: number }
  | { type: "send_message"; group_id: number; text: string };

export type Notice = { tone: "ok" | "error" | "info"; text: string };
export type PushState = "listening" | "retrying" | "closed";

export type Listener = {
  event: (event: PushEvent) => void;
  state: (state: PushState, reason?: string) => void;
};

export interface ImSession {
  readonly mode: TransportMode;
  readonly status: SessionStatus;
  command(request: Command): Promise<CommandResponse>;
  subscribe(listener: Listener): () => void;
  close(): void | Promise<void>;
}

export function errorNotice(error: unknown): Notice {
  return {
    tone: "error",
    text: error instanceof Error ? error.message : String(error),
  };
}
