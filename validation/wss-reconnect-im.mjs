#!/usr/bin/env node

// 真实 WSS 断线补偿：接收者离线期间不要求 Gateway 缓存在线 push；消息由 Reactor
// 先写 SQLite。接收者重新登录后必须从历史读到遗漏消息，并能在新会话上恢复实时推送。

import crypto from 'node:crypto'
import { WssValidationClient } from './support/wss-client.mjs'
import { authenticate, sendAndExpectPush } from './support/im-fixture.mjs'

const password = 'Wss-reconnect-valid-password-2026'
const suffix = crypto.randomBytes(5).toString('hex')
const senderUsername = `wr_s_${suffix}`
const receiverUsername = `wr_r_${suffix}`

const sender = new WssValidationClient()
const receiver = new WssValidationClient()
let recovered = null

try {
  await Promise.all([sender.connect(), receiver.connect()])
  const [senderSession, receiverSession] = await Promise.all([
    authenticate(sender, senderUsername, password, 'register'),
    authenticate(receiver, receiverUsername, password, 'register'),
  ])

  const group = await senderSession.createGroup(`WSS reconnect ${suffix}`)
  await receiverSession.joinGroup(group)

  await receiver.closeAndWait()
  // 让 Gateway 完成本地 SessionHandle/lifecycle 回收，再制造真正的离线窗口。
  await new Promise((resolve) => setTimeout(resolve, 50))

  const missedText = `persisted-while-offline-${suffix}`
  const missed = await senderSession.command({
    type: 'send_message',
    group_id: group.id,
    text: missedText,
  })
  if (!missed.message?.id) throw new Error('offline-window message was not persisted')

  recovered = new WssValidationClient()
  await recovered.connect()
  const recoveredSession = await authenticate(recovered, receiverUsername, password)
  const history = await recoveredSession.command({ type: 'history', group_id: group.id })
  const recoveredMessage = (history.messages ?? []).find((message) => message.id === missed.message.id)
  if (recoveredMessage?.text !== missedText) throw new Error('reconnected receiver did not recover SQLite history')

  const liveText = `live-after-reconnect-${suffix}`
  const liveID = await sendAndExpectPush(recoveredSession, group.id, liveText, sender)

  console.log(JSON.stringify({
    ok: true,
    group_id: group.id,
    sender: { username: senderUsername, dest_id: senderSession.destID.toString() },
    receiver: { username: receiverUsername, dest_id: receiverSession.destID.toString() },
    missed_message_id: missed.message.id,
    recovery: 'sqlite-history',
    live_message_id: liveID,
    live_push: 'restored',
  }))
} finally {
  sender.close()
  receiver.close()
  recovered?.close()
}
