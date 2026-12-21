import { execFileSync } from 'node:child_process'
import { copyFileSync, existsSync, writeFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const root = fileURLToPath(new URL('../../', import.meta.url))
const include = process.env.NODE_INCLUDE_DIR ?? resolve(dirname(process.execPath), '../include/node')
if (!existsSync(resolve(include, 'node_api.h')))
  throw new Error('Set NODE_INCLUDE_DIR to the directory containing node_api.h')

const darwin = process.platform === 'darwin'
if (!darwin && process.platform !== 'linux') throw new Error('This build script supports macOS and Linux')
const run = (cmd, args) => execFileSync(cmd, args, { cwd: root, stdio: 'inherit' })
const deployment = process.env.MACOSX_DEPLOYMENT_TARGET ?? '13.0'
const cpu = { arm64: 'aarch64', x64: 'x86_64' }[process.arch]
if (darwin && !cpu) throw new Error('Unsupported macOS architecture')
run('zig', ['build', 'client-sdk', '-Doptimize=ReleaseSafe',
  ...(darwin ? ['-Dtarget=' + cpu + '-macos.' + deployment] : []), ...process.argv.slice(2)])

const compiler = process.env.CC ?? 'cc'
const source = 'bindings/node/addon.c'
const args = [
  ...(darwin ? ['-mmacosx-version-min=' + deployment, '-bundle', '-undefined', 'dynamic_lookup', '-Wl,-rpath,@loader_path'] :
    ['-shared', '-fPIC', '-Wl,-rpath,$ORIGIN']),
  '-std=c11', '-O2', '-Wall', '-Wextra', '-DNAPI_VERSION=8', '-I' + include,
  '-Izig-out/include', source, '-Lzig-out/lib', '-llyune_client',
  '-o', 'zig-out/lib/lyune_client.node',
]
run(compiler, args)

// The output directory doubles as a self-contained Node/Electron distribution.
// A consumer can import client.mjs without depending on the repository layout.
for (const file of ['client.mjs', 'native.mjs', 'stream.mjs', 'client.d.mts', 'native.d.mts']) {
  copyFileSync(resolve(root, 'bindings/node', file), resolve(root, 'zig-out/lib', file))
}

// clangd discovers the compilation database next to addon.c.
const database = [{ directory: root, file: source, arguments: [compiler, ...args] }]
writeFileSync(new URL('compile_commands.json', import.meta.url), JSON.stringify(database, null, 2) + '\n')
