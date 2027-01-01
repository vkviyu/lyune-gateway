#!/usr/bin/env node

// 真实混合传输场景：两个浏览器等价 WSS 用户与一个 Raw QUIC client-agent 用户
// 进入同一 SQLite 群，覆盖 WSS↔WSS、WSS↔Raw 的持久消息与 Gateway .peer 推送。

import crypto from 'node:crypto'
import { WssValidationClient } from './support/wss-client.mjs'
import { authenticate, sendAndExpectPush } from './support/im-fixture.mjs'

const agentBase = 'http://127.0.0.1:8787'
const password = 'Wss-mixed-valid-password-2026'
const suffix = crypto.randomBytes(5).toString('hex')
const wssAUsername = `wss_a_${suffix}`
const wssBUsername = `wss_b_${suffix}`
const rawUsername = `raw_${suffix}`

async function agent(path, init) {
  const response = await fetch(agentBase + path, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...init?.headers },
  })
  const result = await response.json()
  if (!response.ok) throw new Error(result.error ?? `agent HTTP ${response.status}`)
  return result
}

// Keep one cursor per Raw session, including the two latency runs.
function rawMember(sessionID) {
  let after = 0
  return {
    command(request) {
      return agent('/api/im/command', {
        method: 'POST',
        body: JSON.stringify({ session_id: sessionID, ...request }),
      })
    },
    async waitForPush(predicate) {
      const deadline = Date.now() + 8000
      while (Date.now() < deadline) {
        const result = await agent(`/api/im/events?session_id=${encodeURIComponent(sessionID)}&after=${after}&timeout_ms=1000`)
        for (const event of result.events) {
          after = Math.max(after, event.seq)
          if (predicate(event)) return event
        }
      }
      throw new Error('Raw QUIC push timeout')
    },
  }
}

// Include the local agent HTTP bridge, the SQLite write, the sender's
// response and the pushes seen by all three group members. The cursor avoids
// replaying an increasingly large window when timing the Raw client.
async function measureLatency(groupID, raw, session) {
  for (const fromRaw of [true, false]) {
    const elapsed = []
    const direction = fromRaw ? 'Raw-WSS' : 'WSS-Raw'
    for (let i = 0; i < 100; i++) {
      const text = `latency-${direction}-${i}-${suffix}`
      const start = performance.now()
      await sendAndExpectPush(fromRaw ? raw : session, groupID, text, raw, wssA, wssB)
      elapsed.push(performance.now() - start)
    }
    elapsed.sort((a, b) => a - b)
    const percentile = (q) => Number(elapsed[Math.ceil(q * elapsed.length / 100) - 1].toFixed(3))
    console.log(JSON.stringify({
      direction, samples: elapsed.length, p50_ms: percentile(50), p95_ms: percentile(95), p99_ms: percentile(99),
    }))
    // A reply held until the default 10 ms maintenance tick fails this check.
    if (percentile(50) >= 8) throw new Error(`${direction} median group latency reached 8 ms`)
  }
}

let rawSession = null
const wssA = new WssValidationClient()
const wssB = new WssValidationClient()
try {
  await Promise.all([wssA.connect(), wssB.connect()])
  const [wssASession, wssBSession] = await Promise.all([
    authenticate(wssA, wssAUsername, password, 'register'),
    authenticate(wssB, wssBUsername, password, 'register'),
  ])
  rawSession = await agent('/api/im/auth', {
    method: 'POST',
    body: JSON.stringify({
      action: 'register',
      username: rawUsername,
      password,
      address: '127.0.0.1:8443',
      server_name: 'localhost',
      insecure_skip_verify: true,
    }),
  })

  const raw = rawMember(rawSession.session_id)
  const group = await wssASession.createGroup(`WSS mixed ${suffix}`)

  const [wssDenied, rawDenied] = await Promise.all([
    wssBSession.command({ type: 'history', group_id: group.id }).then(
      () => false,
      () => true,
    ),
    raw.command({ type: 'history', group_id: group.id }),
  ])
  if (!wssDenied) throw new Error('second WSS user read history before joining')
  if (rawDenied.ok !== false) throw new Error('Raw user read history before joining')

  const [, rawJoined] = await Promise.all([
    wssBSession.joinGroup(group),
    raw.command({ type: 'join_group', invite_code: group.invite_code }),
  ])
  if (!rawJoined.ok || rawJoined.group?.id !== group.id) throw new Error('Raw user failed to join WSS-created group')

  const messages = [
    await sendAndExpectPush(wssASession, group.id, 'WSS-A-to-all-' + suffix, raw, wssB),
    await sendAndExpectPush(wssBSession, group.id, 'WSS-B-to-all-' + suffix, raw, wssA),
    await sendAndExpectPush(raw, group.id, 'QUIC-to-all-' + suffix, wssA, wssB),
  ]

  // response_mode=none 也必须在 WSS 上得到空 FIN，而不是应用响应或悬挂。
  await wssBSession.command({ type: 'typing', group_id: group.id })

  const history = await wssASession.command({ type: 'history', group_id: group.id })
  const ids = new Set((history.messages ?? []).map((message) => message.id))
  if (messages.some((id) => !ids.has(id))) {
    throw new Error('SQLite history is missing a mixed-transport message')
  }

  if (process.argv.includes('--latency')) {
    await measureLatency(group.id, raw, wssASession)
  }

  console.log(JSON.stringify({
    ok: true,
    group_id: group.id,
    wss: [
      { username: wssAUsername, dest_id: wssASession.destID.toString() },
      { username: wssBUsername, dest_id: wssBSession.destID.toString() },
    ],
    raw_quic: { username: rawUsername, dest_id: rawSession.dest_id },
    messages,
    response_none: 'empty-fin',
    history: 'consistent',
  }))
} finally {
  wssA.close()
  wssB.close()
  if (rawSession?.session_id) {
    await agent('/api/im/logout', {
      method: 'POST',
      body: JSON.stringify({ session_id: rawSession.session_id }),
    }).catch(() => undefined)
  }
}
