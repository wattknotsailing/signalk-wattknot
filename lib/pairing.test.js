'use strict'

// Pairing against a real HTTP server on loopback standing in for the relay
// (docs/n2k-stream.md §6.1 "Pairing"), Node's own fetch, and the real
// filesystem in a temporary directory. A filesystem fake appears only where a
// real one cannot be made to fail on demand.

const fs = require('fs')
const os = require('os')
const path = require('path')
const http = require('http')
const { createPairing, codeFrom, PAIR_URL, REQUEST_TIMEOUT_MS } = require('./pairing')

const CODE = '482913'
const PAIRED = { boatId: 'a1b2c3', token: 'producer-token-123' }

const dirs = []
const servers = []

function tempDir () {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'wattknot-pairing-'))
  dirs.push(dir)
  return dir
}

// A relay: answers every request with `status` and `body` (a string is sent
// as written, anything else as JSON), recording what it was asked.
async function startRelay ({ status = 200, body = PAIRED } = {}) {
  const relay = { requests: [], status, body }
  const server = http.createServer((request, response) => {
    let text = ''
    request.on('data', (chunk) => { text += chunk })
    request.on('end', () => {
      relay.requests.push({ method: request.method, url: request.url, headers: request.headers, body: text })
      response.writeHead(relay.status, { 'Content-Type': 'application/json' })
      response.end(typeof relay.body === 'string' ? relay.body : JSON.stringify(relay.body))
    })
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  relay.url = `http://127.0.0.1:${server.address().port}/api/pair`
  servers.push(server)
  return relay
}

afterEach(async () => {
  for (const dir of dirs.splice(0)) fs.rmSync(dir, { recursive: true, force: true })
  for (const server of servers.splice(0)) {
    server.closeAllConnections()
    await new Promise((resolve) => server.close(resolve))
  }
})

describe('the contract\'s constants', () => {
  test('the relay\'s public pairing endpoint, and a 10 s wait for its answer', () => {
    expect(PAIR_URL).toBe('https://my.wattknot.app/api/pair')
    expect(REQUEST_TIMEOUT_MS).toBe(10000)
  })

  test('with no url given, the swap goes to the relay', async () => {
    const calls = []
    const fetch = async (url) => {
      calls.push(url)
      throw new Error('offline')
    }
    await createPairing({ dir: tempDir(), fs, fetch }).swap(CODE)
    expect(calls).toEqual([PAIR_URL])
  })
})

describe('codeFrom', () => {
  test('the code as Wattknot shows it, spaces and all, is its six digits', () => {
    expect(codeFrom('482 913')).toBe('482913')
    expect(codeFrom('  482913\n')).toBe('482913')
    expect(codeFrom('4 8 2\t9 1 3')).toBe('482913')
  })

  test('empty, blank, missing or not a string is no code', () => {
    for (const setting of ['', '   ', undefined, null, 482913, {}]) expect(codeFrom(setting)).toBe('')
  })

  test('anything else is kept as typed, for the swap to refuse', () => {
    expect(codeFrom('48291')).toBe('48291')
    expect(codeFrom('abc def')).toBe('abcdef')
  })
})

describe('swap', () => {
  test('posts the code as JSON and answers the boat ID and token', async () => {
    const relay = await startRelay()
    const pairing = createPairing({ dir: tempDir(), fs, fetch, url: relay.url })
    expect(await pairing.swap(CODE)).toEqual({ ok: true, ...PAIRED, saved: true })
    expect(relay.requests).toHaveLength(1)
    expect(relay.requests[0]).toMatchObject({ method: 'POST', url: '/api/pair', body: JSON.stringify({ code: CODE }) })
    expect(relay.requests[0].headers['content-type']).toBe('application/json')
  })

  test('keeps what it was given, beside the code, where read() finds it', async () => {
    const relay = await startRelay()
    const dir = tempDir()
    await createPairing({ dir, fs, fetch, url: relay.url }).swap(CODE)
    // A new instance: what a restart of the plugin reads.
    expect(createPairing({ dir, fs, fetch, url: relay.url }).read()).toEqual({ code: CODE, ...PAIRED })
    expect(JSON.parse(fs.readFileSync(path.join(dir, 'pairing.json'), 'utf8'))).toEqual({ code: CODE, ...PAIRED })
    // Written through a temporary name that does not outlive the write.
    expect(fs.readdirSync(dir)).toEqual(['pairing.json'])
  })

  test('makes the data directory when Signal K has not yet', async () => {
    const relay = await startRelay()
    const dir = path.join(tempDir(), 'plugin-config-data', 'signalk-wattknot')
    const pairing = createPairing({ dir, fs, fetch, url: relay.url })
    expect(await pairing.swap(CODE)).toMatchObject({ ok: true, saved: true })
    expect(pairing.read()).toEqual({ code: CODE, ...PAIRED })
  })

  test('a later swap replaces the pairing whole', async () => {
    const relay = await startRelay()
    const pairing = createPairing({ dir: tempDir(), fs, fetch, url: relay.url })
    await pairing.swap(CODE)
    relay.body = { boatId: 'd4e5f6', token: 'another-token' }
    await pairing.swap('100200')
    expect(pairing.read()).toEqual({ code: '100200', boatId: 'd4e5f6', token: 'another-token' })
  })

  test('a code that is not six digits is refused without asking the relay', async () => {
    const relay = await startRelay()
    const pairing = createPairing({ dir: tempDir(), fs, fetch, url: relay.url })
    for (const code of ['', '48291', '4829133', 'abcdef', '48291a']) {
      expect(await pairing.swap(code)).toEqual({ ok: false, reason: 'refused' })
    }
    expect(relay.requests).toEqual([])
  })

  test('404 — unknown, expired or used — is refused, and nothing is kept', async () => {
    const relay = await startRelay({ status: 404, body: { error: 'not_found' } })
    const pairing = createPairing({ dir: tempDir(), fs, fetch, url: relay.url })
    expect(await pairing.swap(CODE)).toEqual({ ok: false, reason: 'refused' })
    expect(pairing.read()).toBeNull()
  })

  test('429 is limited', async () => {
    const relay = await startRelay({ status: 429, body: { error: 'rate_limited' } })
    const pairing = createPairing({ dir: tempDir(), fs, fetch, url: relay.url })
    expect(await pairing.swap(CODE)).toEqual({ ok: false, reason: 'limited' })
  })

  test('any other status is unreachable: the relay is there but not answering this', async () => {
    for (const status of [400, 500, 502, 503]) {
      const relay = await startRelay({ status, body: 'Bad Gateway' })
      const pairing = createPairing({ dir: tempDir(), fs, fetch, url: relay.url })
      expect(await pairing.swap(CODE)).toEqual({ ok: false, reason: 'unreachable' })
    }
  })

  test('a 200 that is not the contract\'s body is unreachable, and nothing is kept', async () => {
    const bodies = [
      'not json',
      'null',
      {},
      { boatId: 'a1b2c3' },
      { token: 'producer-token-123' },
      { boatId: '', token: 'producer-token-123' },
      { boatId: 'a1b2c3', token: '' },
      { boatId: 7, token: 'producer-token-123' }
    ]
    for (const body of bodies) {
      const relay = await startRelay({ body })
      const pairing = createPairing({ dir: tempDir(), fs, fetch, url: relay.url })
      expect(await pairing.swap(CODE)).toEqual({ ok: false, reason: 'unreachable' })
      expect(pairing.read()).toBeNull()
    }
  })

  test('no answer at all is unreachable', async () => {
    const relay = await startRelay()
    const url = relay.url
    const server = servers.pop()
    await new Promise((resolve) => server.close(resolve))
    expect(await createPairing({ dir: tempDir(), fs, fetch, url }).swap(CODE)).toEqual({ ok: false, reason: 'unreachable' })
  })

  test('the request carries a timeout, so a relay that never answers cannot hold the plugin', async () => {
    // A relay that accepts the request and never answers it. The timeout is
    // made to have run out already, so the test does not wait ten seconds.
    const relay = await startRelay()
    servers.at(-1).removeAllListeners('request')
    const timeout = jest.spyOn(AbortSignal, 'timeout').mockImplementation(() => AbortSignal.abort())
    try {
      const pairing = createPairing({ dir: tempDir(), fs, fetch, url: relay.url })
      expect(await pairing.swap(CODE)).toEqual({ ok: false, reason: 'unreachable' })
      expect(timeout).toHaveBeenCalledWith(REQUEST_TIMEOUT_MS)
    } finally {
      timeout.mockRestore()
    }
  })

  test('a pairing that cannot be saved is still a pairing, and says it was not kept', async () => {
    const relay = await startRelay()
    // A file where the directory should be: mkdir fails, as on a full or
    // read-only disk.
    const blocked = path.join(tempDir(), 'not-a-directory')
    fs.writeFileSync(blocked, '')
    const pairing = createPairing({ dir: path.join(blocked, 'signalk-wattknot'), fs, fetch, url: relay.url })
    const result = await pairing.swap(CODE)
    expect(result).toMatchObject({ ok: true, ...PAIRED, saved: false })
    expect(typeof result.error).toBe('string')
    expect(result.error).not.toBe('')
    expect(pairing.read()).toBeNull()
  })
})

describe('read', () => {
  test('no file is no pairing', () => {
    expect(createPairing({ dir: tempDir(), fs, fetch }).read()).toBeNull()
  })

  test('a file that does not parse, or is not a whole pairing, is no pairing', () => {
    const dir = tempDir()
    const pairing = createPairing({ dir, fs, fetch })
    const contents = [
      '',
      '{ "code": "4829',
      'null',
      '[]',
      '"482913"',
      JSON.stringify({ boatId: 'a1b2c3', token: 't' }),
      JSON.stringify({ code: CODE, token: 't' }),
      JSON.stringify({ code: CODE, boatId: 'a1b2c3' }),
      JSON.stringify({ code: '', boatId: 'a1b2c3', token: 't' }),
      JSON.stringify({ code: 482913, boatId: 'a1b2c3', token: 't' })
    ]
    for (const content of contents) {
      fs.writeFileSync(path.join(dir, 'pairing.json'), content)
      expect(pairing.read()).toBeNull()
    }
  })

  test('answers the three fields and nothing else the file may carry', () => {
    const dir = tempDir()
    fs.writeFileSync(path.join(dir, 'pairing.json'), JSON.stringify({ code: CODE, ...PAIRED, extra: true }))
    expect(createPairing({ dir, fs, fetch }).read()).toEqual({ code: CODE, ...PAIRED })
  })

  test('a write cut short leaves the previous pairing: the file is replaced by rename, never written in place', async () => {
    const relay = await startRelay()
    const dir = tempDir()
    await createPairing({ dir, fs, fetch, url: relay.url }).swap(CODE)
    // The same filesystem, but the rename never happens: the power went.
    const cut = { ...fs, renameSync: () => { throw new Error('power cut') } }
    relay.body = { boatId: 'd4e5f6', token: 'another-token' }
    const result = await createPairing({ dir, fs: cut, fetch, url: relay.url }).swap('100200')
    expect(result).toMatchObject({ ok: true, saved: false, error: 'power cut' })
    expect(createPairing({ dir, fs, fetch }).read()).toEqual({ code: CODE, ...PAIRED })
  })
})
