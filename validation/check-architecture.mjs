// Check the public Zig entry points and the direction of Go SDK dependencies.
// No application code is loaded. Run from any directory with Node and Go.
import { execFileSync } from 'node:child_process'
import { readFileSync, readdirSync } from 'node:fs'
import { posix as path } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = fileURLToPath(new URL('../', import.meta.url))
const issues = []

// Allowed direct dependencies. In particular, neither the SDK nor either
// transport can depend on application or Worker code.
const components = {
  'main.zig': ['app', 'client'],
  'bench_inflight.zig': ['worker'],
  'bench_membership.zig': ['control', 'foundation'],
  'bench_return_path.zig': ['reactor', 'foundation'],
  'client_sdk.zig': ['client'],
  app: ['backend', 'control', 'foundation', 'io', 'quic', 'worker', 'wss'],
  worker: ['backend', 'control', 'foundation', 'io', 'protocol', 'quic', 'reactor', 'session'],
  backend: ['foundation', 'io', 'protocol', 'quic', 'reactor'],
  client: ['protocol', 'quic', 'reactor', 'session', 'wss'],
  control: ['foundation', 'io'],
  reactor: ['foundation', 'io', 'quic'],
  quic: ['foundation', 'io', 'session'],
  wss: ['foundation', 'protocol', 'session'],
  io: ['foundation'],
  foundation: ['protocol'],
  protocol: [],
  session: [],
}

// Worker-facing code borrows Zig messages. Only the broker adapter may call
// the NATS C API or retain a native connection or subscription.
const natsBroker = 'backend/nats/broker.zig'

function zigImports(file) {
  const source = readFileSync(path.join(root, 'src', file), 'utf8')
  // Skip comments, multiline string lines, and quoted literals. Only relative
  // Zig source imports participate in this graph (not std, xev, or build options).
  const tokens = /\/\/[^\n]*|\\\\[^\n]*|"(?:\\.|[^"\\\n])*"|'(?:\\.|[^'\\\n])*'|@import\s*\(\s*"([^"\n]+\.zig)"\s*\)|@cInclude\s*\(\s*"((?:nats\/)?nats\.h)"\s*\)/g
  const imports = new Set()
  for (const [, specifier, header] of source.matchAll(tokens)) {
    if (header && file !== natsBroker) issues.push('Direct nats.c include in src/' + file)
    if (specifier) imports.add(path.join(path.dirname(file), specifier))
  }
  return imports
}

function checkZig() {
  const files = readdirSync(path.join(root, 'src'), { recursive: true }).filter(f => f.endsWith('.zig')).sort()
  const graph = new Map(files.map(file => [file, zigImports(file)]))
  for (const [file, imports] of graph) {
    const owner = file.split('/')[0]
    if (!Object.hasOwn(components, owner)) issues.push('Undeclared component for src/' + file)
    for (const target of imports) {
      const component = target.split('/')[0]
      const edge = 'src/' + file + ' -> src/' + target
      if (!graph.has(target)) issues.push('Missing or out-of-tree import ' + edge)
      if (target === natsBroker && file !== 'backend/nats/client.zig') {
        issues.push('Bypassed the NATS client ' + edge)
      }
      if (owner === component) continue
      if (target !== component + '/mod.zig') issues.push('Bypassed component entry point ' + edge)
      if (!components[owner]?.includes(component)) issues.push('Unexpected dependency ' + edge)
      if (owner === 'worker' && ['quic', 'reactor'].includes(component) &&
          !/^worker\/(worker\.zig|bindings\.zig|peer_link\.zig|tests\/.*)$/.test(file)) {
        issues.push('Concrete I/O in the Worker data plane ' + edge)
      }
    }
  }

  const done = new Set()
  function visit(file, stack) {
    const start = stack.indexOf(file)
    if (start !== -1) {
      issues.push('Import cycle ' + [...stack.slice(start), file].join(' -> '))
      return
    }
    if (done.has(file)) return
    for (const dep of graph.get(file) ?? []) visit(dep, [...stack, file])
    done.add(file)
  }
  for (const file of files) visit(file, [])
  return files.length
}

function checkGo() {
  const cwd = path.join(root, 'validation')
  // Only check the modules in this repository, even when invoked from an IDE workspace.
  const env = { ...process.env, GOWORK: path.join(cwd, 'go.work') }
  const go = (...args) => execFileSync('go', args, { cwd, env, encoding: 'utf8' })
  const workspace = JSON.parse(go('work', 'edit', '-json'))
  for (const line of go('list', '-m', '-f', '{{.Path}} {{.GoVersion}}').trim().split('\n')) {
    const [module, version] = line.split(' ')
    if (version !== workspace.Go) issues.push(module + ' uses Go ' + version + ', expected ' + workspace.Go)
  }

  const prefix = 'github.com/vkviyu/lyune-gateway/validation/'
  const shared = ['sdk/protocol', 'sdk/internal/sequence']
  const transport = [...shared, 'github.com/quic-go/quic-go']
  const allowed = {
    'sdk/protocol': [],
    'sdk/internal/jsonbody': [],
    'sdk/internal/sequence': ['sdk/protocol'],
    'sdk/internal/wss': ['sdk/protocol', 'github.com/gorilla/websocket'],
    'sdk/client': [...transport, 'sdk/internal/wss', 'sdk/internal/jsonbody'],
    'sdk/backend': [...transport, 'sdk/internal/jsonbody'],
    'sdk/backend/nats': ['sdk/backend', 'sdk/protocol', 'github.com/nats-io/nats.go'],
    reactor: ['sdk/protocol', 'sdk/backend'],
  }
  const output = go('list', '-f', '{{.ImportPath}} {{join .Imports " "}}', './sdk/...', './reactor/...')
  const seen = new Set()
  for (const line of output.trim().split('\n')) {
    const [name, ...imports] = line.split(' ')
    const pkg = name.slice(prefix.length)
    if (!name.startsWith(prefix) || !Object.hasOwn(allowed, pkg)) {
      issues.push('Undeclared SDK or Reactor package ' + name)
      continue
    }
    seen.add(pkg)
    for (const dep of imports) {
      if (!dep.split('/')[0].includes('.')) continue // Standard library
      const target = dep.startsWith(prefix) ? dep.slice(prefix.length) : dep
      if (!allowed[pkg].includes(target)) issues.push('Unexpected Go dependency ' + pkg + ' -> ' + target)
    }
  }
  for (const pkg of Object.keys(allowed)) {
    if (!seen.has(pkg)) issues.push('Missing Go package ' + pkg)
  }
  return seen.size
}

const files = checkZig()
const packages = checkGo()
if (issues.length) {
  console.error(issues.join('\n'))
  process.exitCode = 1
} else {
  console.log('Checked ' + files + ' Zig files and ' + packages + ' Go package boundaries')
}
