'use strict'

// The lock file that goes into the published package, and the check that an
// install of that package is what the lock file says. Release tooling: it runs
// when the package is packed and in CI, and is not in the tarball.
//
// Why it exists. The repository's lock (package-lock.json) lists everything
// the suite needs, Jest and the test broker included. Published as it stood,
// under the name npm-shrinkwrap.json, it put all of that on every owner's
// Signal K server from 0.2.0 to 0.3.0: npm installs every entry of a
// dependency's shrinkwrap, the ones flagged dev too, unless the install asks
// for dev to be left out, and Signal K's Appstore does not (found 2026-12-25:
// 302 test packages, about 53 MB, beside the 49 the plugin runs on).
//
// So the published file is the repository's lock minus every entry flagged
// dev: the same versions and integrity hashes the suite ran against, and
// nothing the plugin does not load. npm has no command that writes one —
// `npm shrinkwrap` renames the lock whole (read in npm 10.9.4) — which is why
// this is ours. It is written at pack time (`prepack`) and taken away again
// (`postpack`), never committed: left in the repository it would be the lock
// npm itself reads there, and the suite's own tools would not be installed.

const fs = require('fs')
const path = require('path')

/** The repository's lock: the full tree, used by development and CI. */
const LOCK = 'package-lock.json'

/** The published lock: the runtime tree only, written at pack time. */
const SHRINKWRAP = 'npm-shrinkwrap.json'

// The only lock layout this trims. Versions 1 and 2 also carry the older
// `dependencies` tree, which an old npm installs from; trimming `packages`
// alone would leave the test packages in it. Refused, not half done.
const LOCKFILE_VERSION = 3

/**
 * The lock without the packages only development needs. An entry is dropped
 * when npm flagged it `dev` and for no other reason: `devOptional` alone
 * marks one an optional runtime dependency would also need, and it stays.
 * Every entry kept is kept exactly as it was.
 *
 * @param {{ lockfileVersion: number, packages: Record<string, object> }} lock
 * @returns {object}  a new lock; the argument is not changed
 */
function runtimeOnly (lock) {
  if (lock.lockfileVersion !== LOCKFILE_VERSION) {
    throw new RangeError(`lockfileVersion must be ${LOCKFILE_VERSION}, got ${lock.lockfileVersion}`)
  }
  const packages = {}
  for (const [location, entry] of Object.entries(lock.packages)) {
    if (entry.dev !== true) packages[location] = entry
  }
  return { ...lock, packages }
}

/**
 * What an install of the published package must put under the package's own
 * folder: each runtime package as where it goes, in the lock's spelling, and
 * the version pinned there (`node_modules/mqtt/node_modules/lru-cache@10.4.3`).
 * The version is part of it because a lock that is not honoured leaves the
 * right names at whatever versions were newest that day.
 *
 * @param {object} lock  the repository's full lock
 * @returns {string[]}  sorted, without the root entry
 */
function runtimePackages (lock) {
  return Object.entries(runtimeOnly(lock).packages)
    .filter(([location]) => location !== '')
    .map(([location, entry]) => `${location}@${entry.version}`)
    .sort()
}

/**
 * What is installed under a package's folder, spelled as runtimePackages
 * spells it, each version read from the package's own package.json. Only
 * `node_modules` folders are walked, a scope (`@name`) one level deeper;
 * npm's own entries there begin with a dot and are not packages.
 *
 * @param {string} dir  the installed package's folder
 * @returns {string[]}  sorted
 */
function installedPackages (dir) {
  const found = []

  function walk (packageDir, prefix) {
    const modules = path.join(packageDir, 'node_modules')
    if (!fs.existsSync(modules)) return
    for (const entry of fs.readdirSync(modules, { withFileTypes: true })) {
      if (!entry.isDirectory() || entry.name.startsWith('.')) continue
      const names = entry.name.startsWith('@')
        ? fs.readdirSync(path.join(modules, entry.name)).map((name) => `${entry.name}/${name}`)
        : [entry.name]
      for (const name of names) {
        const location = `${prefix}node_modules/${name}`
        const { version } = JSON.parse(fs.readFileSync(path.join(modules, name, 'package.json'), 'utf8'))
        found.push(`${location}@${version}`)
        walk(path.join(modules, name), `${location}/`)
      }
    }
  }

  walk(dir, '')
  return found.sort()
}

/**
 * How an install differs from what was expected of it.
 *
 * @param {string[]} expected
 * @param {string[]} actual
 * @returns {{ extra: string[], missing: string[] }}  installed and not
 *   expected; expected and not installed
 */
function difference (expected, actual) {
  return {
    extra: actual.filter((location) => !expected.includes(location)),
    missing: expected.filter((location) => !actual.includes(location))
  }
}

/**
 * `prepack`: write the published lock beside the repository's.
 *
 * @param {string} dir  the package's folder
 */
function write (dir) {
  const lock = JSON.parse(fs.readFileSync(path.join(dir, LOCK), 'utf8'))
  fs.writeFileSync(path.join(dir, SHRINKWRAP), JSON.stringify(runtimeOnly(lock), null, 2) + '\n')
}

/**
 * `postpack`: take the published lock away again, so the repository's is the
 * one npm reads there.
 *
 * @param {string} dir  the package's folder
 */
function remove (dir) {
  fs.rmSync(path.join(dir, SHRINKWRAP), { force: true })
}

module.exports = { LOCK, SHRINKWRAP, runtimeOnly, runtimePackages, installedPackages, difference, write, remove }
