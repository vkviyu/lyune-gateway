// The interactive demo and fault tests must run the same Gateway/Reactor routes.
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const source = fileURLToPath(new URL('../config/validation-im-macos.json', import.meta.url))

export function writeIMConfig({ gatewayFile, database, workers = 1, nats = false }) {
  const config = JSON.parse(fs.readFileSync(source, 'utf8'))
  config.runtime.workers = workers
  for (const key of ['certificate_file', 'private_key_file']) {
    config.listeners.tls[key] = path.resolve(path.dirname(source), config.listeners.tls[key])
  }
  const reactor = { database_path: path.resolve(database), echo_delay: '0s', presence_lease: '45s' }
  if (nats) {
    const subject_prefix = 'lyune.im'
    config.backends.reactor = {
      transport: 'nats', endpoints: [{ host: '127.0.0.1', port: 4222 }],
      tls: { enabled: false }, idle_timeout_ms: config.backends.reactor.idle_timeout_ms, nats: { subject_prefix },
    }
    const routes = config.realms.flatMap(({ id, routes }) => routes
      .filter(({ backend }) => backend === 'reactor')
      .map(({ group, route_key }) => ({ realm: id, group, route_key })))
    reactor.nats = { url: 'nats://127.0.0.1:4222', subject_prefix, routes }
  } else {
    Object.assign(reactor, config.listeners.tls, { listen: '127.0.0.1:9443' })
  }
  const reactorFile = path.join(path.dirname(gatewayFile), 'reactor.json')
  fs.writeFileSync(gatewayFile, JSON.stringify(config, null, 2))
  fs.writeFileSync(reactorFile, JSON.stringify(reactor, null, 2))
  return reactorFile
}

if (process.argv[1] && fs.existsSync(process.argv[1]) && fs.realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const [gatewayFile, database, workers, nats] = process.argv.slice(2)
  writeIMConfig({ gatewayFile, database, workers: Number(workers), nats: nats === 'true' })
}
