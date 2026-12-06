'use strict'

// Signal K glue: the plugin Signal K loads, wiring two feeds to one hub.
//
//   N2K: the server's raw CAN tap → lib/stream.js → lib/connection.js, per
//        Wattknot's N2K stream contract (protocol/n2k-stream.md, kind 2).
//   Victron: lib/venus.js (D-Bus) → lib/victron.js (rendering) → lib/feed.js
//        (an ordinary MQTT client of the hub's own broker), per the MQTT
//        producer contract (protocol/mqtt-producer.md).
//
// Everything about either wire lives in lib/; this file owns the settings
// page, start/stop, the heartbeat timer, the hub's commands (§7), the status
// line, and keeping the two feeds independent: a failure in one never touches
// the other, and the owner can switch either off.

const fs = require('fs')
const timers = require('timers')
const { performance } = require('perf_hooks')
const WebSocket = require('ws')
const dbus = require('dbus-native')
const mqtt = require('mqtt')
const { getPGNs } = require('@canboat/pgns')
const { createStream, createIsFast } = require('./lib/stream')
const { createConnection, addressFor, credentialFrom, MQTT_PATH } = require('./lib/connection')
const { createVenus, NO_GX } = require('./lib/venus')
const { createRenderer, createMatcher } = require('./lib/victron')
const { createFeed } = require('./lib/feed')
const { createPairing, codeFrom } = require('./lib/pairing')
const { name: PACKAGE_NAME, version: PACKAGE_VERSION } = require('./package.json')

// The Victron feed retries from scratch after D-Bus fails — the bus daemon
// restarting, or a host with no system bus the plugin can open. On such a host
// the same failure repeats forever, so it is logged on change, not on attempt:
// the first at error, repeats at debug, and a recovery at debug with the
// count. The status line carries the state throughout. The retry itself is a
// failed socket connect every 30 s, which costs nothing, so it is not backed
// off.
const VICTRON_RETRY_MS = 30000

// A bus that answers but carries no Victron service at all (lib/venus.js
// NO_GX) is a Signal K server that is not a GX — a Raspberry Pi — and that is
// not a fault but what the host is, so it is shown as a calm state of its own
// (`Victron: no GX on this bus`), logged at debug, never at error, and looked
// at again only every 5 minutes. Not never: a GX whose Venus services start
// after Signal K does is still found without a restart, and five minutes is
// short against a boat's day and long against a log that would otherwise
// gain a line every 30 s for nothing.
const NO_GX_RETRY_MS = 300000

// mqtt.js options for the feed's client (protocol/mqtt-producer.md §1, §3):
// the token as a WebSocket request header, never in the URL; the library's
// own keepalive and reconnect are the liveness mechanism; a clean session,
// because the hub asks for a full publish after any gap; and no library
// resubscribe, because the feed subscribes on every connect itself (so one
// SUBSCRIBE per reconnect, not two).
const MQTT_KEEPALIVE_S = 30
const MQTT_RECONNECT_MS = 5000

// The canboatjs provider emits one event per CAN frame, before decode
// (README "What it does" 1).
const RAW_FRAMES = 'canboatjs:rawoutput'

// §4: one telemetry line per second, on a timer, unconditionally.
const HEARTBEAT_MS = 1000

// §5 `fw`: the leading major.minor.patch of a semver version. A prerelease or
// build suffix is allowed and ignored, so `0.2.0-beta.1` reads as `0.2.0`.
const SEMVER = /^(\d+)\.(\d+)\.(\d+)(?:[-+].*)?$/

/**
 * §5 `fw` from v4: `major × 10000 + minor × 100 + patch`. Minor and patch
 * each get two decimal digits, so a value above 99 would carry into the next
 * part and two builds would share an integer — the collision v4 replaced
 * digit concatenation to end. Refused rather than reported ambiguously.
 *
 * @param {string} version  a semver version, e.g. this package's
 * @returns {number}
 */
function fwFrom (version) {
  const match = SEMVER.exec(version)
  if (match === null) throw new RangeError(`not a semver version: "${version}"`)
  const [major, minor, patch] = match.slice(1).map(Number)
  if (minor > 99 || patch > 99) {
    throw new RangeError(`minor and patch must be 0–99 for §5 fw, got "${version}"`)
  }
  return major * 10000 + minor * 100 + patch
}

// Computed at load, so a version the formula cannot carry fails the test
// suite before release, not the plugin on a boat.
const FW = fwFrom(PACKAGE_VERSION)

/**
 * Logging on change, not on every occurrence, for a fault that can repeat
 * faster than anyone reads it: a tap that throws on every CAN frame, a hub
 * sending the same refused write. The shape is the Victron feed's own (fail()
 * in createPlugin): the first occurrence of a reason at its site's level,
 * repeats at debug or not at all, and the streak's count once it ends — on a
 * different reason, or when the site says the fault has stopped. This only
 * counts; each site words its own lines.
 *
 * @param {object} lines
 * @param {(text: string) => void} lines.first  a streak begins
 * @param {(text: string, count: number) => void} lines.repeat  the same
 *   reason again; `count` includes this one
 * @param {(reason: string, count: number) => void} lines.ended  the streak is
 *   over, after `count` occurrences
 * @returns {{ note: (reason: string, text: string) => void, end: () => void }}
 */
function createStreak ({ first, repeat, ended }) {
  let streak = null

  function end () {
    if (streak === null) return
    const { reason, count } = streak
    streak = null
    ended(reason, count)
  }

  function note (reason, text) {
    if (streak !== null && streak.reason === reason) {
      streak.count++
      repeat(text, streak.count)
      return
    }
    end()
    streak = { reason, count: 1 }
    first(text)
  }

  return { note, end }
}

// A code the relay could not be asked about (no internet yet, or too many
// tries from this address) is asked about again after this long. A code lives
// two hours and an address is allowed thirty tries in ten minutes, so one try
// every 30 s stays inside the allowance however long it goes on; when the
// code dies the relay's answer becomes a refusal, which is final, so the
// retrying ends by itself.
const PAIR_RETRY_MS = 30000

// What the owner reads while the plugin has no boat ID and token to dial
// with (lib/pairing.js). The two that need them to do something are shown as
// the plugin's error, in red; the passing states are status.
const PAIRING = {
  none: 'Enter the code shown in your Wattknot setup.',
  refused: 'That code didn\'t work. Enter the code Wattknot is showing now.',
  swapping: 'Connecting to Wattknot',
  unreachable: 'Can\'t reach Wattknot. Still trying.',
  limited: 'Too many tries. Waiting to try again.'
}

// What the owner reads once the plugin has something to dial with: one short
// sentence, from a fixed set, that changes only when what is true changes.
// No reason, no countdown and no counter is shown: a reason is an engineer's
// (the server log has it), and a line that changed length every few seconds
// wrapped differently each time and moved the page under the owner
// (Caspar, 2026-12-06). `refused` is the one the owner must act on, and the
// only one shown as the plugin's error, in red.
const STATUS = {
  off: 'Sending is switched off.',
  connecting: 'Connecting to Wattknot',
  unreachable: 'Can\'t reach Wattknot. Still trying.',
  refused: 'Not connected. Enter a new code from your Wattknot setup.',
  connected: 'Connected to Wattknot',
  waitingVictron: 'Connected. Waiting for Victron data.',
  noVictron: 'Connected. No Victron system found.',
  none: 'No Victron system found.'
}

// The handshake refusals that are the owner's to put right, with a new code:
// the hub does not know the token (401) or the relay does not know the boat
// (404). Any other status (503 while a cloud boat restarts, say) passes by
// itself and reads as unreachable.
const NEEDS_CODE = [401, 404]

// How often the N2K counters are written to the debug log, in heartbeats:
// once a minute. They were on the status line, changing every second.
const COUNTERS_EVERY = 60

// Shown in Signal K's plugin configuration page, for the boat owner (README
// "Settings"): the code from their Wattknot setup, then one switch per feed.
// Nothing is required by the form: a boat that is already connected has no
// code to enter, and an empty page must still save its switches. What is
// missing is said at start, as the plugin's error (see start).
//
// The boat ID and token are what the code is swapped for (lib/pairing.js), and
// the page hides them, with the local hub address (uiSchema below). They stay
// settings because a boat connected before 0.3.0 has them saved here and runs
// on them untouched, and because they are how an operator connects a plugin by
// hand.
//
// The feed switches default on, and one missing from saved settings reads as
// on (see start), so an upgrade from before they existed runs both feeds as it
// did. "Allow switches" is the other way round — off, and missing reads as
// off — because it lets the hub operate the boat's equipment
// (protocol/mqtt-producer.md §2 "W/ writes"): the owner says yes once, here,
// where Signal K's own login stands between the setting and the internet.
//
// The page says as little as it can (Caspar, 2026-12-06, on seeing it: the
// owner does not need the explaining). What the owner sees carries a title
// and no description: the title says what it is, and the status line above
// the form says what to do. The one exception is "Allow switches", which
// keeps a single sentence because it is the owner's consent: it names what
// lib/victron.js WRITABLE admits, in their words, so they are told what the
// yes allows. The hidden fields keep their descriptions, for whoever
// unhides one.
// How a field is kept off the page, and it takes both keys. The hidden widget
// alone is enough for Signal K's settings form before 2.24 (rjsf 1), which
// then draws nothing but the hidden input. The form from 2.24 has a field
// template of its own that draws every field's title and description around
// whatever widget it is given, hidden or not — so a "hidden" field showed its
// title and description with no box (Caspar, 2026-12-06, on 0.3.0 in a test
// Signal K; the local hub address had been showing this way since it was
// hidden). That template does put `ui:style` on the field's wrapper, so the
// wrapper is not displayed. Either way the value stays in the form's data and
// goes back with a Submit.
const HIDDEN = { 'ui:widget': 'hidden', 'ui:style': { display: 'none' } }

const schema = {
  type: 'object',
  properties: {
    code: {
      type: 'string',
      title: 'Wattknot code'
    },
    localAddress: {
      type: 'string',
      title: 'Local hub address',
      description: 'Only for a Wattknot hub on this boat\'s own network: its address as host or host:port, ' +
        'for example wattknot.local or 192.168.1.20:8080. Leave empty to connect to your hub over the internet.'
    },
    boatId: {
      type: 'string',
      title: 'Boat ID',
      description: 'The boat ID that came with your Wattknot hub\'s token. Used to reach the hub over the internet.'
    },
    token: {
      type: 'string',
      title: 'Token',
      description: 'The token that came with your Wattknot hub. It is what lets this server send ' +
        'your boat\'s data to your hub.'
    },
    sendN2k: {
      type: 'boolean',
      title: 'Send NMEA 2000 data',
      default: true
    },
    sendVictron: {
      type: 'boolean',
      title: 'Send Victron data',
      default: true
    },
    allowSwitches: {
      type: 'boolean',
      title: 'Allow switches',
      description: 'Lets Wattknot switch your relays and set your inverter\'s mode.',
      default: false
    }
  }
}

/**
 * The plugin, with its outside world injected. Signal K uses the default
 * export below, which hands this the real one.
 *
 * @param {object} app  the Signal K server's plugin API
 * @param {object} deps
 * @param {typeof import('ws')} deps.WebSocket
 * @param {{ setTimeout, clearTimeout, setInterval, clearInterval }} deps.timers
 * @param {{ now: () => number }} deps.clock  milliseconds, monotonic
 * @param {() => Array<{ PGN: number, Type: string }>} deps.getPGNs  the canboat table
 */
function createPlugin (app, { WebSocket, timers, clock, getPGNs, dbus, connectMqtt, wallClock, fs, fetch }) {
  // The running instance, or null. Each start() makes a new record and every
  // handler it creates checks that its record is still this one, so a stopped
  // instance's handlers are inert even when called through a reference taken
  // before stop(): an emit already in progress (EventEmitter calls the
  // listeners it held when the emit began), or a late tick. A `reboot`
  // replaces the N2K feed inside a run, so its handlers check their own
  // stream and connection as well (startN2k). Detaching the tap and clearing
  // the timer remain the primary mechanism; this makes a straggler harmless.
  let current = null

  // Say where the run stands (statusFor). Called on every change of either
  // link and once a second besides; the text is the same until a state
  // changes, so the page holds still.
  function report (run) {
    const { text, error } = statusFor(run)
    if (error) app.setPluginError(text)
    else app.setPluginStatus(text)
  }

  function start (options) {
    const settings = options || {}
    // Each feed runs unless its switch is off; a switch missing from the
    // settings is on (see schema). The Victron feed also needs a D-Bus module:
    // without one (a test, a host without one) there is no feed.
    const sendN2k = settings.sendN2k !== false
    const sendVictron = settings.sendVictron !== false && Boolean(dbus)
    // n2k, victronState: each link's state, as statusFor reads them.
    // ticks: heartbeats since the counters were last logged.
    // victronFailure: the current streak of identical Victron failures, or
    // null while the feed is healthy (see VICTRON_RETRY_MS).
    // refusals: the hub's refused writes, logged on change (see write()).
    const run = {
      sendN2k,
      sendVictron,
      n2k: sendN2k ? 'connecting' : 'off',
      victronState: 'off',
      ticks: 0,
      victron: null,
      victronFailure: null,
      refusals: createStreak({
        first: (text) => app.error(text),
        repeat: (text, count) => app.debug(`${text} (refusal ${count})`),
        ended: (reason, count) => app.debug(`refused write: "${reason}" ${count} time(s) in a row`)
      }),
      stream: null,
      timer: null,
      pairTimer: null
    }
    current = run
    // With both feeds off nothing is dialled, so nothing is asked for or
    // checked: the owner sees that both are off.
    if (!sendN2k && !sendVictron) {
      report(run)
      return
    }

    // Where the boat ID and token come from (lib/pairing.js), in this order:
    //   1. A code the plugin has not swapped yet: swap it, and run on what
    //      comes back. This is first so that a new code always wins — it is
    //      how an owner whose hub now refuses the old token puts it right.
    //   2. No code, and a boat ID, token or local hub address in the settings:
    //      those, as before 0.3.0. A boat connected by hand, then or since.
    //   3. The pairing saved from the last swap: the code in the settings is
    //      the one already swapped, or it has been cleared.
    //   4. Nothing: ask for a code.
    const pairing = createPairing({ dir: app.getDataDirPath(), fs, fetch })
    const code = codeFrom(settings.code)
    const saved = pairing.read()
    if (code !== '' && (saved === null || saved.code !== code)) {
      pair(run, pairing, settings, code)
    } else if (code === '' && setByHand(settings)) {
      begin(run, settings)
    } else if (saved !== null) {
      begin(run, { ...settings, boatId: saved.boatId, token: saved.token })
    } else {
      app.setPluginError(PAIRING.none)
    }
  }

  // Swap the owner's code at the relay, then run on what it gives. A refusal
  // is final and the owner's to fix: the code is wrong, expired or used.
  // Anything else passes, so it is tried again (PAIR_RETRY_MS). A stop, or a
  // restart with other settings, makes the answer nobody's: `run` is no
  // longer current and the timer is cleared (stop).
  function pair (run, pairing, settings, code) {
    run.pairTimer = null
    app.setPluginStatus(PAIRING.swapping)
    pairing.swap(code).then((result) => {
      if (run !== current) return
      if (result.ok) {
        // Unsaved, the pairing is good until the next restart, which will
        // find a used code and ask for a new one. Said in the log, where
        // whoever is asked why can find it.
        if (!result.saved) app.error(`pairing could not be saved (${result.error}); a new code will be needed after a restart`)
        begin(run, { ...settings, boatId: result.boatId, token: result.token })
        return
      }
      if (result.reason === 'refused') {
        app.setPluginError(PAIRING.refused)
        return
      }
      app.setPluginStatus(PAIRING[result.reason])
      run.pairTimer = timers.setTimeout(() => pair(run, pairing, settings, code), PAIR_RETRY_MS)
    })
  }

  // Both feeds dial the same host with the same token, so either one on needs
  // both good. A settings error: say what is wrong and open nothing. The owner
  // fixes it and saves, and Signal K starts us again.
  function begin (run, settings) {
    let token
    try {
      addressFor(settings)
      token = credentialFrom(settings.token)
    } catch (error) {
      app.setPluginError(error.message)
      return
    }
    if (run.sendN2k) startN2k(run, settings, token)
    // The Victron feed, beside the stream and independent of it.
    if (run.sendVictron) startVictron(run, settings, token)
    run.timer = timers.setInterval(() => tick(run), HEARTBEAT_MS)
    // With N2K on, its connection reports from the first dial; otherwise the
    // owner sees which feeds are off from the start, not a second later.
    if (!run.sendN2k) report(run)
  }

  // Once a second: the N2K heartbeat (§4) when that feed is on, and the status
  // line either way, which is how a Victron state change reaches the owner.
  function tick (run) {
    if (run !== current) return
    if (run.stream !== null) {
      // Read before heartbeat(): rx resets as the line is written (§5.2).
      const { rx, txd, txl } = run.stream.counters()
      run.stream.heartbeat()
      if (++run.ticks === COUNTERS_EVERY) {
        run.ticks = 0
        app.debug(`N2K: ${rx} frames/s, dropped ${txd} slow link, ${txl} no link`)
      }
    }
    report(run)
  }

  function stop () {
    if (current === null) return
    const run = current
    current = null
    if (run.timer !== null) timers.clearInterval(run.timer)
    if (run.pairTimer !== null) timers.clearTimeout(run.pairTimer)
    if (run.stream !== null) stopN2k(run)
    if (run.victron) stopVictron(run.victron)
  }

  // The N2K feed (protocol/n2k-stream.md, kind 2): the raw CAN tap → the
  // stream → the connection. The settings are already checked, so
  // createConnection cannot refuse them here. Run at start and again on a
  // `reboot` (obey), each time a new link: nothing counted, no state yet.
  //
  // Every handler checks that its own stream and connection are still the
  // run's, not only that the run is current, because a `reboot` replaces them
  // inside a run that carries on: the rest of the message the reboot came in
  // (connection.js delivers every line of it) and an emit already in flight
  // reach the old instance's handlers, and those must be inert.
  function startN2k (run, settings, token) {
    run.n2k = 'connecting'
    const connection = createConnection({
      address: addressFor(settings),
      token,
      WebSocket,
      timers,
      onStatus: (text, { connected, httpStatus }) => {
        app.debug(`N2K: ${text}`)
        let state = 'unreachable'
        if (connected) state = 'connected'
        else if (text === 'connecting') state = 'connecting'
        else if (NEEDS_CODE.includes(httpStatus)) state = 'refused'
        run.n2k = settle(run.n2k, state)
        report(run)
      },
      onCommand: (line) => {
        if (run === current && run.connection === connection) obey(line, run, settings, token)
      }
    })
    const stream = createStream({
      isFast: createIsFast(getPGNs()),
      send: connection.send,
      clock,
      fw: FW,
      timers
    })
    // The tap runs inside canboatjs's emit, so a throw from it would not stay
    // ours: it would unwind into Signal K's N2K pipeline and break it for
    // every plugin on the server. A frame that throws is caught and the tap
    // carries on with the next. Logged on change (createStreak): the first
    // of a reason at error, its repeats not at all — at frame rate even a
    // debug line per frame is a storm of its own — and the count at debug
    // once frames pass again or the reason changes.
    const tapErrors = createStreak({
      first: (text) => app.error(`N2K tap: a CAN frame threw: ${text}`),
      repeat: () => {},
      ended: (reason, count) => app.debug(`N2K tap: "${reason}" ${count} time(s) in a row`)
    })
    run.stream = stream
    run.connection = connection
    run.tap = (event) => {
      if (run !== current || run.stream !== stream) return
      try {
        stream.frame(event)
      } catch (err) {
        tapErrors.note(err.message, err.message)
        return
      }
      tapErrors.end()
    }
    app.on(RAW_FRAMES, run.tap)
    connection.start()
  }

  function stopN2k (run) {
    app.removeListener(RAW_FRAMES, run.tap)
    run.stream.stop()
    run.connection.stop()
  }

  // The Victron feed (protocol/mqtt-producer.md): D-Bus → renderer → an
  // ordinary MQTT client of the hub's broker. The portal id arrives first
  // (venus.onPortalId), so the renderer and the feed exist before the first
  // item and the feed's cache fills as the services are read. The feed
  // CONNECTS only once venus.start() resolves — the initial read complete —
  // because the full publish it owes on the hub's first announcement (§3) is
  // what the hub takes as discovery complete: connected at portal-id time it
  // paid that debt from a half-read cache, sent full_publish_completed, and
  // the hub's wizard confirmed a thirteen-device boat with three
  // (2026-10-26). D-Bus failing, at start or later, tears the feed down and
  // tries again from scratch after VICTRON_RETRY_MS (NO_GX_RETRY_MS on a bus
  // with no Victron service); the stream never notices.
  function startVictron (run, options, token) {
    const victron = { venus: null, feed: null, renderer: null, retry: null }
    run.victron = victron
    run.victronState = settle(run.victronState, 'connecting')
    const address = addressFor(options, MQTT_PATH)
    // venus.js guarantees its callbacks: the portal id before any item, and
    // nothing at all after stop(). So the callbacks below need no run guard;
    // only a failure can arrive late (start() rejecting after a stop), and
    // the retry timer is cleared by stopVictron.
    // `noGx`: the bus has no Victron service (NO_GX_RETRY_MS) — the same
    // streak and the same retry from scratch, but a calm state rather than a
    // fault: its own status text, never an error line, a long back-off.
    function fail (reason, noGx = false) {
      if (run !== current || victron.retry !== null) return
      const retryMs = noGx ? NO_GX_RETRY_MS : VICTRON_RETRY_MS
      run.victronState = noGx ? 'none' : 'unreachable'
      if (run.victronFailure !== null && run.victronFailure.reason === reason) {
        run.victronFailure.count++
        app.debug(`Victron feed: ${reason} (attempt ${run.victronFailure.count})`)
      } else {
        run.victronFailure = { reason, count: 1 }
        if (noGx) app.debug(`Victron feed: ${reason}; looking again every ${NO_GX_RETRY_MS / 60000} min`)
        else app.error(`Victron feed: ${reason}`)
      }
      stopVictron(victron)
      victron.retry = timers.setTimeout(() => startVictron(run, options, token), retryMs)
    }

    // start() resolving ends a failure streak: the next failure, whatever its
    // reason, is new information and is logged at error again. No run guard:
    // venus.js rejects a start() that was stopped, so this is only ever the
    // current run's.
    function recovered () {
      if (run.victronFailure === null) return
      app.debug(`Victron feed: recovered after ${run.victronFailure.count} failed attempt(s)`)
      run.victronFailure = null
    }

    // §2 "W/ writes": the hub's write becomes one D-Bus set, when the owner's
    // "Allow switches" is on. The renderer decides whether it is a switch,
    // where it goes and whether the value fits. A refusal is the owner's
    // error log (it means a hub sent what the contract says it should not),
    // logged on change (run.refusals): the first of a reason at error,
    // repeats at debug, and the count once a write is accepted or the reason
    // changes, so a hub repeating a bad write cannot flood the log. An
    // accepted write is the debug log with its topic only: like feed.js, this
    // plugin never logs a W/ payload, so the rule holds whatever the
    // allow-list admits. The GX refusing the set is an error with the code.
    // The new state is not reported here: the device announces it on D-Bus
    // and the feed publishes it like any other change.
    function write (topic, text) {
      const target = victron.renderer.writeFor(topic, text)
      if (target.refused !== undefined) {
        run.refusals.note(target.refused, `refused write ${topic}: ${target.refused}`)
        return
      }
      run.refusals.end()
      victron.venus.set(target.busName, target.path, target.variant).then(
        () => app.debug(`wrote ${topic}`),
        (err) => app.error(`write ${topic} failed: ${err.message}`)
      )
    }

    victron.venus = createVenus({
      dbus,
      timers,
      logger: { debug: app.debug, error: app.error },
      onPortalId: (portalId) => {
        victron.renderer = createRenderer({ portalId })
        victron.feed = createFeed({
          connect: () => connectMqtt(address, {
            wsOptions: { headers: { Authorization: `Bearer ${token}` } },
            keepalive: MQTT_KEEPALIVE_S,
            reconnectPeriod: MQTT_RECONNECT_MS,
            clean: true,
            resubscribe: false,
            clientId: `${PACKAGE_NAME}-${portalId}`
          }),
          portalId,
          logger: { warn: app.error, debug: app.debug },
          clock: wallClock,
          createMatcher,
          onStatus: (text) => {
            app.debug(`Victron feed: ${text}`)
            const state = text === 'connected' || text === 'connecting' ? text : 'unreachable'
            run.victronState = settle(run.victronState, state)
          },
          // Missing reads as off (see schema): a write needs a yes.
          onWrite: options.allowSwitches === true ? write : null
        })
      },
      onItems: (busName, body) => {
        for (const [topic, payload] of victron.renderer.items(busName, body)) victron.feed.set(topic, payload)
      },
      onServiceGone: (busName) => {
        const prefix = victron.renderer.gone(busName)
        if (prefix !== null) victron.feed.removeWhere(prefix)
      },
      onError: (err) => fail(`D-Bus ${err.message}`)
    })
    // Resolved = every service read: now the feed dials, with a whole cache
    // behind its first full publish. No stopped-feed guard: a stop makes
    // venus.start() reject, and nothing runs between its resolution and here.
    victron.venus.start().then(() => {
      recovered()
      victron.feed.start()
    }, (err) => fail(err.message, err.code === NO_GX))
  }

  // Idempotent: a failure may arrive both as onError and as start() rejecting.
  function stopVictron (victron) {
    if (victron.retry !== null) {
      timers.clearTimeout(victron.retry)
      victron.retry = null
    }
    if (victron.feed !== null) {
      victron.feed.stop()
      victron.feed = null
    }
    victron.venus.stop()
  }

  // §7.2, kind 2. `reboot` restarts the producer process only, never the
  // host. It arrives on the N2K stream and the producer it names is that
  // stream's, so it restarts the N2K feed alone: the tap, the stream and the
  // connection stopped and started again with the same settings, a new
  // stream resetting `up` to ~0 as the hub expects (§5.3). The Victron feed
  // is another producer on another door, and is left exactly as it was:
  // restarting it too would re-read D-Bus and drop its MQTT session, costing
  // the hub a full publish it never asked for. The heartbeat timer carries
  // on and finds the new stream. `refresh` is optional and this producer is
  // listen-only, so it is ignored, as is any line it does not know (§7.1).
  function obey (line, run, settings, token) {
    if (line !== 'reboot') return
    stopN2k(run)
    startN2k(run, settings, token)
  }

  return {
    id: PACKAGE_NAME,
    // "Wattknot Plugin", not "Wattknot": what the owner sees in Signal K's plugin
    // list is this plugin, not the product it feeds. The package stays
    // signalk-wattknot, the store's convention for every plugin.
    name: 'Wattknot Plugin',
    description: 'Streams this boat\'s NMEA 2000 bus and Victron system to your Wattknot hub',
    schema,
    // Hidden from the settings page, and still settings (see schema). The boat
    // ID and token: the owner enters a code and never sees either. The local
    // hub address: every boat the plugin is installed on today reaches its hub
    // through the cloud, and a field asking about a network the owner does not
    // have only confuses. A hidden field keeps its saved value through a
    // Submit, which is what leaves a boat connected by hand connected. Delete
    // an entry to show its field again (a dev hub on the boat's own network).
    //
    // The code's field is kept to the width of what goes in it, where Signal
    // K lets a plugin say so: its settings form from 2.24 (rjsf 5) puts
    // `ui:style` on the field, and the form before it (rjsf 1) ignores the
    // key and draws the field full width. Read in Signal K's source at 2.13
    // and 2.27. The length is not capped: a cap is enforced by the form as a
    // validation error in its own words, and would refuse a code pasted with
    // a stray space, which the plugin itself ignores.
    uiSchema: {
      code: { 'ui:style': { maxWidth: '10em' } },
      localAddress: HIDDEN,
      boatId: HIDDEN,
      token: HIDDEN
    },
    start,
    stop
  }
}

// Whether the settings carry a connection entered by hand: any of the three
// hidden fields filled. What is filled may still be wrong or half there, and
// begin() says so; this only decides that the settings, not a code, are what
// the owner or operator meant.
function setByHand ({ boatId, token, localAddress }) {
  return [boatId, token, localAddress].some((value) => typeof value === 'string' && value.trim() !== '')
}

// A link that failed and is dialling again is still failed as far as the
// owner is concerned: it says so until it connects, where it used to flip
// between "connecting" and the failure every few seconds.
function settle (previous, next) {
  const failed = previous === 'unreachable' || previous === 'refused' || previous === 'none'
  return next === 'connecting' && failed ? previous : next
}

// What the owner reads on Signal K's plugin page (STATUS), from the two
// links' states: `off`, `connecting`, `connected`, `unreachable`, and for
// N2K `refused`, for Victron `none` (no Victron system on this device). The
// N2K link speaks for the connection when it is on, since both links dial
// the same host with the same token; the Victron feed then only adds what is
// still missing. A link switched off is left out.
function statusFor ({ n2k, victronState }) {
  if (n2k === 'off' && victronState === 'off') return { text: STATUS.off, error: false }
  if (n2k === 'refused') return { text: STATUS.refused, error: true }
  const lead = n2k === 'off' ? victronState : n2k
  if (lead !== 'connected') return { text: STATUS[lead], error: false }
  if (n2k === 'off' || victronState === 'off' || victronState === 'connected') return { text: STATUS.connected, error: false }
  return { text: victronState === 'none' ? STATUS.noVictron : STATUS.waitingVictron, error: false }
}

// The production wiring. `performance` is the stream's clock because `up`
// (§5) must never go backwards, and the wall clock can: a GX corrects it from
// GPS. The feed takes the wall clock on purpose: full_publish_completed
// carries unix seconds (mqtt-producer.md §2).
const PRODUCTION = {
  WebSocket, timers, clock: performance, getPGNs,
  dbus, connectMqtt: mqtt.connect, wallClock: Date,
  fs, fetch
}

/** The plugin as Signal K loads it: one argument, the server's app. */
function plugin (app) {
  return createPlugin(app, PRODUCTION)
}

module.exports = plugin
module.exports.createPlugin = createPlugin
module.exports.fwFrom = fwFrom
