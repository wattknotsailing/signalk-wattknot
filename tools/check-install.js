'use strict'

// Installs the package the way an owner's Signal K server does, and looks at
// what arrived. Run by both workflows, on every push and before a publish,
// and by hand with `npm run check-install`. Added in 0.3.1: the tarball's
// listing shows that a lock file is carried, not what npm will install from
// it.
//
// BY NAME, FROM A REGISTRY — not from the tarball file. npm reads the lock a
// package carries only when the registry says the package has one
// (`_hasShrinkwrap` in its listing; arborist's node.js, read at npm 10.9.4).
// Installed from a file, the same tarball has its lock ignored and its
// dependencies resolved afresh, which is not what a boat gets and would let
// this check pass or fail for the wrong reason. So the candidate is served
// from a stand-in registry on localhost that answers for this one package as
// the real registry would — its listing, flagged as the real one flags it,
// and its tarball — and sends every other question on to the real registry.
// The install is then the command Signal K's Appstore runs, word for word
// (`npm --save --ignore-scripts install -- <name>@<version>`, read in
// signalk-server src/modules.ts), with the registry set in the environment.
//
// It fails unless:
//
//   - the tarball carries the published lock;
//   - nothing is installed beside the plugin: its packages are under it;
//   - what is under it is exactly the runtime packages of the repository's
//     lock, at the versions pinned there: one extra, one missing or one at
//     another version fails it;
//   - the plugin loads from that folder, with nothing borrowed from here;
//   - the pack left no published lock behind in the repository.
//
// It prints the package count and the bytes installed, so a release's log
// says what lands on a boat. The comparing is tools/shrinkwrap.js, which the
// suite covers; this file runs npm, serves two files and reads the answer,
// and is proved by running it.

const fs = require('fs')
const os = require('os')
const path = require('path')
const http = require('http')
const crypto = require('crypto')
const { execFileSync, spawn } = require('child_process')
const { LOCK, SHRINKWRAP, runtimePackages, installedPackages, difference } = require('./shrinkwrap')

// Where every package but this one comes from, as on a boat.
const REGISTRY = 'https://registry.npmjs.org'

const root = path.join(__dirname, '..')
const { name, version } = require(path.join(root, 'package.json'))

// Bytes of every file under a folder, as written, not as allocated.
function sizeOf (dir) {
  let bytes = 0
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name)
    if (entry.isDirectory()) bytes += sizeOf(full)
    else if (entry.isFile()) bytes += fs.statSync(full).size
  }
  return bytes
}

/**
 * The stand-in registry: this package's listing and tarball, and a redirect
 * to the real registry for anything else it is asked to read.
 *
 * @param {object} candidate
 * @param {object} candidate.manifest  the tarball's own package.json
 * @param {Buffer} candidate.tarball
 * @param {boolean} candidate.hasShrinkwrap  whether the tarball carries a lock
 * @returns {Promise<{ url: string, close: () => Promise<void> }>}
 */
function serve ({ manifest, tarball, hasShrinkwrap }) {
  const file = `/${name}/-/${name}-${version}.tgz`
  const server = http.createServer((req, res) => {
    const { port } = server.address()
    if (req.method === 'GET' && req.url === `/${name}`) {
      res.setHeader('content-type', 'application/json')
      res.end(JSON.stringify({
        name,
        'dist-tags': { latest: version },
        versions: {
          [version]: {
            ...manifest,
            _hasShrinkwrap: hasShrinkwrap,
            dist: {
              tarball: `http://127.0.0.1:${port}${file}`,
              integrity: `sha512-${crypto.createHash('sha512').update(tarball).digest('base64')}`,
              shasum: crypto.createHash('sha1').update(tarball).digest('hex')
            }
          }
        }
      }))
    } else if (req.method === 'GET' && req.url === file) {
      res.setHeader('content-type', 'application/octet-stream')
      res.end(tarball)
    } else if (req.method === 'GET') {
      res.writeHead(302, { location: `${REGISTRY}${req.url}` })
      res.end()
    } else {
      // npm's audit, which has nothing to say about a build not yet published.
      res.writeHead(404, { 'content-type': 'application/json' })
      res.end('{}')
    }
  })
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      resolve({
        url: `http://127.0.0.1:${server.address().port}/`,
        close: () => new Promise((resolve) => {
          server.close(resolve)
          server.closeAllConnections()
        })
      })
    })
  })
}

// Signal K's Appstore install, in `dir`, against `registry`. Asynchronous
// because the registry it asks is this process. Resolves npm's exit code.
function install (dir, registry) {
  return new Promise((resolve, reject) => {
    const npm = spawn('npm', ['--save', '--ignore-scripts', 'install', '--', `${name}@${version}`], {
      cwd: dir,
      stdio: 'inherit',
      env: {
        ...process.env,
        npm_config_registry: registry,
        // The lock's own addresses for the other packages are used as they
        // are, not rewritten to point at the stand-in.
        npm_config_replace_registry_host: 'never'
      }
    })
    npm.on('error', reject)
    npm.on('exit', resolve)
  })
}

async function main () {
  const failures = []
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), `${name}-install-`))
  try {
    execFileSync('npm', ['pack', '--pack-destination', tmp], { cwd: root, stdio: 'inherit' })
    if (fs.existsSync(path.join(root, SHRINKWRAP))) failures.push(`the pack left ${SHRINKWRAP} in the repository`)

    const tarball = path.join(tmp, `${name}-${version}.tgz`)
    const listing = execFileSync('tar', ['-tzf', tarball], { encoding: 'utf8' }).split('\n')
    const hasShrinkwrap = listing.includes(`package/${SHRINKWRAP}`)
    if (!hasShrinkwrap) failures.push(`the tarball carries no ${SHRINKWRAP}`)
    const manifest = JSON.parse(execFileSync('tar', ['-xzOf', tarball, 'package/package.json'], { encoding: 'utf8' }))

    const server = path.join(tmp, 'server')
    fs.mkdirSync(server)
    fs.writeFileSync(path.join(server, 'package.json'), '{"name":"signalk-server-config","private":true}\n')
    const registry = await serve({ manifest, tarball: fs.readFileSync(tarball), hasShrinkwrap })
    let exit
    try {
      exit = await install(server, registry.url)
    } finally {
      await registry.close()
    }
    if (exit !== 0) throw new Error(`npm install exited ${exit}`)

    const beside = fs.readdirSync(path.join(server, 'node_modules')).filter((entry) => !entry.startsWith('.') && entry !== name)
    if (beside.length > 0) failures.push(`installed beside the plugin, not under it: ${beside.join(', ')}`)

    const installed = path.join(server, 'node_modules', name)
    const expected = runtimePackages(JSON.parse(fs.readFileSync(path.join(root, LOCK), 'utf8')))
    const actual = installedPackages(installed)
    const { extra, missing } = difference(expected, actual)
    if (extra.length > 0) failures.push(`installed and not in the runtime lock: ${extra.join(', ')}`)
    if (missing.length > 0) failures.push(`in the runtime lock and not installed: ${missing.join(', ')}`)

    // In a process of its own, started in the server's folder, so every
    // require resolves from the install and not from this repository.
    const load = `const plugin = require(${JSON.stringify(name)})({}); if (plugin.id !== ${JSON.stringify(name)}) process.exit(1)`
    try {
      execFileSync(process.execPath, ['-e', load], { cwd: server, stdio: 'inherit' })
    } catch (error) {
      failures.push('the installed plugin does not load')
    }

    console.log(`check-install: ${name}@${version} installs ${actual.length} packages under the plugin, ` +
      `${(sizeOf(installed) / 1e6).toFixed(1)} MB of files (the runtime lock lists ${expected.length})`)
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true })
  }
  for (const failure of failures) console.error(`check-install: FAILED: ${failure}`)
  if (failures.length > 0) process.exitCode = 1
  else console.log('check-install: passed')
}

main().catch((error) => {
  console.error(`check-install: FAILED: ${error.message}`)
  process.exitCode = 1
})
