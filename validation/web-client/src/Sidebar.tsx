import {
  type FormEvent,
  useCallback,
  useEffect,
  useRef,
  useState,
} from "react";
import {
  errorNotice,
  type Group,
  type ImSession,
  type Notice,
} from "./im/model";

type Props = {
  client: ImSession;
  activeGroupID?: number;
  openGroup: (group: Group) => void;
  setNotice: (notice: Notice | null) => void;
  logout: () => void;
};

export function Sidebar({
  client,
  activeGroupID,
  openGroup,
  setNotice,
  logout,
}: Props) {
  const { status: session, mode: transportMode } = client;
  const [groups, setGroups] = useState<Group[]>([]);
  const [groupName, setGroupName] = useState("Lyune 实验群");
  const [inviteCode, setInviteCode] = useState("");
  const [busy, setBusy] = useState(false);
  const requestID = useRef(0);

  const refreshGroups = useCallback(async () => {
    const id = ++requestID.current;
    try {
      const result = await client.command({ type: "list_groups" });
      if (id === requestID.current) setGroups(result.groups ?? []);
    } catch (error) {
      if (id === requestID.current) setNotice(errorNotice(error));
    }
  }, [client, setNotice]);

  useEffect(() => {
    void refreshGroups();
    return () => {
      requestID.current++;
    };
  }, [refreshGroups]);

  async function submit(event: FormEvent, action: "create" | "join") {
    event.preventDefault();
    if (busy) return;
    setBusy(true);
    try {
      const result = await client.command(
        action === "create"
          ? { type: "create_group", name: groupName }
          : { type: "join_group", invite_code: inviteCode },
      );
      const group = result.group;
      if (!group) throw new Error("后端没有返回群组信息");
      setGroups((current) => [
        ...current.filter((item) => item.id !== group.id),
        group,
      ]);
      openGroup(group);
      if (action === "join") setInviteCode("");
      setNotice({
        tone: "ok",
        text:
          action === "create"
            ? "群组已创建，把邀请码 " + group.invite_code + " 发给另一位用户"
            : "已由后端授权加入「" + group.name + "」",
      });
      void refreshGroups();
    } catch (error) {
      setNotice(errorNotice(error));
    } finally {
      setBusy(false);
    }
  }

  return (
    <aside className="sidebar">
      <div className="brand">
        <span className="brand-mark">L</span>
        <div>
          <strong>Lyune IM</strong>
          <small>MAC VALIDATION</small>
        </div>
      </div>
      <div className="identity-card">
        <div className="avatar">
          {session.user?.username.slice(0, 1).toUpperCase()}
        </div>
        <div>
          <strong>{session.user?.username}</strong>
          <small>dest_id {session.dest_id}</small>
        </div>
        <span className="online-dot" title="online" />
      </div>
      <div className="section-label">
        <span>我的群组</span>
        <button onClick={() => void refreshGroups()} title="刷新">
          ↻
        </button>
      </div>
      <nav className="group-list">
        {groups.map((group) => (
          <button
            key={group.id}
            className={activeGroupID === group.id ? "active" : ""}
            onClick={() => openGroup(group)}
          >
            <span className="group-symbol">#</span>
            <span>
              <strong>{group.name}</strong>
              <small>group {group.id}</small>
            </span>
          </button>
        ))}
        {groups.length === 0 && (
          <p className="empty-groups">还没有群组。创建一个，或用邀请码加入。</p>
        )}
      </nav>
      <div className="group-actions">
        <form onSubmit={(event) => void submit(event, "create")}>
          <label>
            创建群组
            <input
              value={groupName}
              onChange={(event) => setGroupName(event.target.value)}
            />
          </label>
          <button disabled={busy}>创建</button>
        </form>
        <form onSubmit={(event) => void submit(event, "join")}>
          <label>
            邀请码
            <input
              value={inviteCode}
              onChange={(event) => setInviteCode(event.target.value)}
              placeholder="12 位邀请码"
            />
          </label>
          <button disabled={busy || !inviteCode}>加入</button>
        </form>
      </div>
      <button className="logout" onClick={logout}>
        退出并关闭 {transportMode === "wss" ? "WSS" : "QUIC"} 会话
      </button>
    </aside>
  );
}
