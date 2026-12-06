'use strict'

// Pairing: how this plugin comes by the boat ID and token it dials with,
// without its owner copying either (docs/n2k-stream.md §6.1 "Pairing").
//
// Wattknot shows the owner a 6-digit code. They type it into this plugin's
// settings; the plugin swaps it, once, for the hub's boat ID and token:
//
//   POST https://my.wattknot.app/api/pair   { code }  →  { boatId, token }
//
// A code is good for ten minutes and for one swap. An unknown, expired or
// used code is a 404, and the address allows a caller thirty tries in ten
// minutes (429 beyond), so a refusal is never retried: the same code will
// not work a second time, and trying it again only spends the allowance.
//
// WHAT THE SWAP RETURNS IS KEPT IN A FILE OF THE PLUGIN'S OWN, in the data
// directory Signal K gives every plugin (app.getDataDirPath()), beside the
// code that produced it — not written back into the plugin's settings. The
// settings page an owner has open still holds the form as it was loaded, and
// their next Submit sends that form whole: had the plugin rewritten its
// settings, that Submit would put the used code back with an empty boat ID
// and token, and the connection would be gone. So the code simply stays in
// the settings, and the plugin (index.js start) never swaps it twice: a code
// is swapped only when it is not the one this file already holds.
//
// The file is written whole to a temporary name and renamed over the old one,
// so a power cut mid-write leaves the previous pairing, never half of one. A
// file that will not read or parse is no pairing: the owner enters a code.
// It holds the token in plain text, as the settings file did before it.

const path = require('path')

const PAIR_URL = 'https://my.wattknot.app/api/pair'
const FILE = 'pairing.json'
const REQUEST_TIMEOUT_MS = 10000

const CODE = /^\d{6}$/

/**
 * The code as it is swapped: the setting with its whitespace removed, since
 * Wattknot shows it as `482 913`. Empty when the setting is empty or missing;
 * anything else is returned as typed, for the relay to refuse.
 *
 * @param {unknown} setting
 * @returns {string}
 */
function codeFrom (setting) {
  return typeof setting === 'string' ? setting.replace(/\s+/g, '') : ''
}

/**
 * @param {object} deps
 * @param {string} deps.dir  the plugin's data directory
 * @param {typeof import('fs')} deps.fs
 * @param {typeof fetch} deps.fetch
 * @param {string} [deps.url]  the pairing endpoint; a test's stand-in
 */
function createPairing ({ dir, fs, fetch, url = PAIR_URL }) {
  const file = path.join(dir, FILE)

  /** The saved pairing, { code, boatId, token }, or null. */
  function read () {
    try {
      const saved = JSON.parse(fs.readFileSync(file, 'utf8'))
      if (!isPairing(saved)) return null
      return { code: saved.code, boatId: saved.boatId, token: saved.token }
    } catch (error) {
      return null
    }
  }

  function save (pairing) {
    fs.mkdirSync(dir, { recursive: true })
    const temporary = `${file}.tmp`
    fs.writeFileSync(temporary, JSON.stringify(pairing, null, 2))
    fs.renameSync(temporary, file)
  }

  /**
   * Swap a code for its boat ID and token, and keep them.
   *
   * Resolves { ok: true, boatId, token, saved } — `saved` false when the file
   * could not be written, with `error` saying why: the pairing is good for
   * this run and lost at the next restart. Otherwise { ok: false, reason }:
   *   'refused'      the relay does not know the code (404), or it is not six
   *                  digits and was never sent. Final: enter another.
   *   'limited'      too many tries from this address (429). Passes.
   *   'unreachable'  no answer, or one this plugin cannot use. Passes.
   * Never rejects.
   *
   * @param {string} code  from codeFrom()
   */
  async function swap (code) {
    if (!CODE.test(code)) return { ok: false, reason: 'refused' }
    let status
    let body
    try {
      const response = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ code }),
        signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS)
      })
      status = response.status
      body = status === 200 ? await response.json() : null
    } catch (error) {
      return { ok: false, reason: 'unreachable' }
    }
    if (status === 404) return { ok: false, reason: 'refused' }
    if (status === 429) return { ok: false, reason: 'limited' }
    const pairing = { code, boatId: body?.boatId, token: body?.token }
    if (status !== 200 || !isPairing(pairing)) return { ok: false, reason: 'unreachable' }
    try {
      save(pairing)
    } catch (error) {
      return { ok: true, boatId: pairing.boatId, token: pairing.token, saved: false, error: error.message }
    }
    return { ok: true, boatId: pairing.boatId, token: pairing.token, saved: true }
  }

  return { read, swap }
}

function isPairing (value) {
  return value !== null && typeof value === 'object' &&
    typeof value.code === 'string' && value.code !== '' &&
    typeof value.boatId === 'string' && value.boatId !== '' &&
    typeof value.token === 'string' && value.token !== ''
}

module.exports = { createPairing, codeFrom, PAIR_URL, REQUEST_TIMEOUT_MS }
