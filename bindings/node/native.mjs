// The low-level binding exposes the same single-threaded operations as the C ABI.
// A native event owns its copied Buffer after next() returns.
import { createRequire } from 'node:module'
import { existsSync } from 'node:fs'
import { fileURLToPath } from 'node:url'

const packaged = fileURLToPath(new URL('./lyune_client.node', import.meta.url))
const native = createRequire(import.meta.url)(existsSync(packaged) ? packaged : '../../zig-out/lib/lyune_client.node')
if (typeof native.control !== 'function' || typeof native.openStream !== 'function' || native.events?.OVERFLOW === undefined)
  throw new Error('Outdated native client. Run node bindings/node/build.mjs and ship the matching library and addon.')
export default native
