'use strict'

const fs = require('fs')
const os = require('os')
const path = require('path')
const {
  LOCK, SHRINKWRAP, runtimeOnly, runtimePackages, installedPackages, difference, write, remove
} = require('./shrinkwrap')

// A lock the shape npm writes at lockfileVersion 3: the root entry, a runtime
// package with a nested one, a test-only package with a nested one, a
// per-platform binary only the tests pull in, and one an optional runtime
// dependency would need.
function lock () {
  return {
    name: 'signalk-wattknot',
    version: '1.2.3',
    lockfileVersion: 3,
    requires: true,
    packages: {
      '': { name: 'signalk-wattknot', version: '1.2.3', dependencies: { ws: '^8.0.0' }, devDependencies: { jest: '^30.0.0' } },
      'node_modules/ws': { version: '8.0.0', resolved: 'https://registry.npmjs.org/ws/-/ws-8.0.0.tgz', integrity: 'sha512-ws' },
      'node_modules/@scope/runtime': { version: '1.0.0' },
      'node_modules/@scope/runtime/node_modules/inner': { version: '2.0.0' },
      'node_modules/jest': { version: '30.0.0', dev: true },
      'node_modules/jest/node_modules/inner': { version: '3.0.0', dev: true },
      'node_modules/@unrs/binding-linux': { version: '1.0.0', dev: true, optional: true },
      'node_modules/fallback': { version: '1.0.0', devOptional: true }
    }
  }
}

let dir

beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'shrinkwrap-test-'))
})

afterEach(() => {
  fs.rmSync(dir, { recursive: true, force: true })
})

describe('runtimeOnly', () => {
  test('drops every entry flagged dev and keeps the rest exactly as they were', () => {
    const source = lock()
    const result = runtimeOnly(source)
    expect(Object.keys(result.packages)).toEqual([
      '',
      'node_modules/ws',
      'node_modules/@scope/runtime',
      'node_modules/@scope/runtime/node_modules/inner',
      'node_modules/fallback'
    ])
    expect(result.packages['node_modules/ws']).toEqual(source.packages['node_modules/ws'])
    expect(result.packages['']).toEqual(source.packages[''])
  })

  test('keeps the lock\'s own header', () => {
    const { name, version, lockfileVersion, requires } = runtimeOnly(lock())
    expect({ name, version, lockfileVersion, requires }).toEqual({
      name: 'signalk-wattknot', version: '1.2.3', lockfileVersion: 3, requires: true
    })
  })

  test('leaves the lock it was given untouched', () => {
    const source = lock()
    runtimeOnly(source)
    expect(source).toEqual(lock())
  })

  test('an entry needed by an optional runtime dependency stays: only the dev flag drops one', () => {
    expect(runtimeOnly(lock()).packages['node_modules/fallback']).toEqual({ version: '1.0.0', devOptional: true })
  })

  test.each([1, 2, undefined])('refuses a lock at version %s, whose older tree would carry the test packages through', (lockfileVersion) => {
    expect(() => runtimeOnly({ ...lock(), lockfileVersion })).toThrow(`lockfileVersion must be 3, got ${lockfileVersion}`)
  })
})

describe('runtimePackages', () => {
  test('where each runtime package is installed and at what version, sorted, without the root', () => {
    expect(runtimePackages(lock())).toEqual([
      'node_modules/@scope/runtime/node_modules/inner@2.0.0',
      'node_modules/@scope/runtime@1.0.0',
      'node_modules/fallback@1.0.0',
      'node_modules/ws@8.0.0'
    ])
  })
})

describe('installedPackages', () => {
  // Each as `location@version`, the spelling it must be reported in.
  function install (...packages) {
    for (const entry of packages) {
      const at = entry.lastIndexOf('@')
      const location = path.join(dir, entry.slice(0, at))
      fs.mkdirSync(location, { recursive: true })
      fs.writeFileSync(path.join(location, 'package.json'), JSON.stringify({ version: entry.slice(at + 1) }))
    }
  }

  test('a package with no node_modules has nothing installed under it', () => {
    expect(installedPackages(dir)).toEqual([])
  })

  test('finds plain, scoped and nested packages with their versions, in the lock\'s own spelling, sorted', () => {
    install(
      'node_modules/ws@8.0.0',
      'node_modules/@scope/runtime@1.0.0',
      'node_modules/@scope/runtime/node_modules/inner@2.0.0',
      'node_modules/@scope/other@4.5.6',
      'node_modules/mqtt@5.0.0',
      'node_modules/mqtt/node_modules/@nested/scoped@0.0.1'
    )
    expect(installedPackages(dir)).toEqual([
      'node_modules/@scope/other@4.5.6',
      'node_modules/@scope/runtime/node_modules/inner@2.0.0',
      'node_modules/@scope/runtime@1.0.0',
      'node_modules/mqtt/node_modules/@nested/scoped@0.0.1',
      'node_modules/mqtt@5.0.0',
      'node_modules/ws@8.0.0'
    ])
  })

  test('an install of the lock\'s own runtime packages reads back as exactly those', () => {
    install(...runtimePackages(lock()))
    expect(installedPackages(dir)).toEqual(runtimePackages(lock()))
  })

  test('npm\'s own entries, which begin with a dot, are not packages', () => {
    install('node_modules/ws@8.0.0')
    fs.mkdirSync(path.join(dir, 'node_modules/.bin'))
    fs.writeFileSync(path.join(dir, 'node_modules/.package-lock.json'), '{}')
    expect(installedPackages(dir)).toEqual(['node_modules/ws@8.0.0'])
  })

  test('a file lying in node_modules is not a package', () => {
    install('node_modules/ws@8.0.0')
    fs.writeFileSync(path.join(dir, 'node_modules/stray.txt'), '')
    expect(installedPackages(dir)).toEqual(['node_modules/ws@8.0.0'])
  })

  test('a package\'s own folders are not looked into, only its node_modules', () => {
    install('node_modules/ws@8.0.0', 'node_modules/ws/lib/vendored@9.9.9')
    expect(installedPackages(dir)).toEqual(['node_modules/ws@8.0.0'])
  })
})

describe('difference', () => {
  test('the same set either way round is no difference', () => {
    expect(difference(['a', 'b'], ['b', 'a'])).toEqual({ extra: [], missing: [] })
  })

  test('names what is installed and not expected, and what is expected and not installed', () => {
    expect(difference(['a', 'b'], ['b', 'c', 'd'])).toEqual({ extra: ['c', 'd'], missing: ['a'] })
  })
})

describe('write and remove', () => {
  test('write puts the runtime-only lock beside the full one, and leaves the full one alone', () => {
    const full = JSON.stringify(lock(), null, 2) + '\n'
    fs.writeFileSync(path.join(dir, LOCK), full)
    write(dir)
    expect(JSON.parse(fs.readFileSync(path.join(dir, SHRINKWRAP), 'utf8'))).toEqual(runtimeOnly(lock()))
    expect(fs.readFileSync(path.join(dir, SHRINKWRAP), 'utf8').endsWith('}\n')).toBe(true)
    expect(fs.readFileSync(path.join(dir, LOCK), 'utf8')).toBe(full)
  })

  test('write replaces one left behind by a pack that failed', () => {
    fs.writeFileSync(path.join(dir, LOCK), JSON.stringify(lock()))
    fs.writeFileSync(path.join(dir, SHRINKWRAP), 'stale')
    write(dir)
    expect(JSON.parse(fs.readFileSync(path.join(dir, SHRINKWRAP), 'utf8'))).toEqual(runtimeOnly(lock()))
  })

  test('write with no lock to read fails, and writes nothing', () => {
    expect(() => write(dir)).toThrow(/ENOENT/)
    expect(fs.existsSync(path.join(dir, SHRINKWRAP))).toBe(false)
  })

  test('write refuses a lock it cannot trim, and writes nothing', () => {
    fs.writeFileSync(path.join(dir, LOCK), JSON.stringify({ ...lock(), lockfileVersion: 2 }))
    expect(() => write(dir)).toThrow('lockfileVersion must be 3, got 2')
    expect(fs.existsSync(path.join(dir, SHRINKWRAP))).toBe(false)
  })

  test('remove takes the runtime-only lock away and leaves the full one', () => {
    fs.writeFileSync(path.join(dir, LOCK), JSON.stringify(lock()))
    write(dir)
    remove(dir)
    expect(fs.existsSync(path.join(dir, SHRINKWRAP))).toBe(false)
    expect(fs.existsSync(path.join(dir, LOCK))).toBe(true)
  })

  test('remove with nothing to take away is not an error', () => {
    expect(() => remove(dir)).not.toThrow()
  })
})
