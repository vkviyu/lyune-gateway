// Wait only for the handshake. Remove handshake listeners before handing the
// socket to the stream manager, which needs the real close code and reason.
export function openSocket(
  target: string,
  timeoutMS: number,
): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    const socket = new WebSocket(target, "lyune.v2");
    socket.binaryType = "arraybuffer";

    function cleanup() {
      window.clearTimeout(timer);
      socket.removeEventListener("open", opened);
      socket.removeEventListener("error", failed);
      socket.removeEventListener("close", failed);
    }

    function opened() {
      cleanup();
      if (socket.protocol !== "lyune.v2") {
        reject(new Error("网关没有确认 lyune.v2 子协议"));
        socket.close(4001, "subprotocol mismatch");
        return;
      }
      resolve(socket);
    }

    function failed() {
      cleanup();
      reject(
        new Error("无法建立 WSS，请确认网关已启动且浏览器信任本地开发证书"),
      );
    }

    const timer = window.setTimeout(() => {
      cleanup();
      reject(new Error("WSS 连接超时"));
      socket.close();
    }, timeoutMS);
    socket.addEventListener("open", opened);
    socket.addEventListener("error", failed);
    socket.addEventListener("close", failed);
  });
}
