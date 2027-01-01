#!/usr/bin/env node

// 不依赖第三方包的本机 WSS 真实链路探针：TLS -> HTTP Upgrade -> masked RFC 6455 frame
// -> Lyune WSS envelope -> 认证 -> Reactor list_groups。它用于自动化验证；真实产品客户端
// 仍是 validation/web-client 中浏览器原生 WebSocket 的 WssImSession。

import { WssValidationClient } from "./support/wss-client.mjs";
import { authenticate } from "./support/im-fixture.mjs";

async function main() {
  const [, , username, password] = process.argv;
  if (!username || !password) {
    console.error("usage: node validation/wss-smoke.mjs <username> <password>");
    process.exitCode = 2;
    return;
  }

  const client = new WssValidationClient();
  try {
    await client.connect();
    const session = await authenticate(client, username, password);
    const result = await session.command({ type: "list_groups" });
    console.log(
      JSON.stringify({
        ok: true,
        transport: "wss",
        username,
        dest_id: session.destID.toString(),
        ttl: session.ttl,
        groups: result.groups.length,
      }),
    );
  } finally {
    client.close();
  }
}

await main();
