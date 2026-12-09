#!/usr/bin/env node

// Zapp fork: non-custodial relay with per-client limits. Logs aggregate counts only, never
// client IP addresses. Run it on a host with a public address so its HyperDHT node is not
// firewalled (see README, "Deployment").

const http = require('http')
const https = require('https')
const fs = require('fs')
const DHT = require('hyperdht')
const { WebSocketServer } = require('ws')
const { relay } = require('./index.js')
const { Gate, parseOverrides } = require('./lib/gate.js')
const { Limits } = require('./lib/limits.js')
const Stream = require('./ws.js')
const goodbye = require('graceful-goodbye')

const port = argv('port', Number, 49443)
const host = argv('host', String)
// Memory budget (README, "Memory sizing"), limits retuned from W0: max-clients x
// (4 x max-queued-bytes + max-frame-bytes) = 120 x (4 x 4 MiB + 1 MiB) = 2040 MiB, about the
// 2 GB given to client buffers on a 4 GB host.
const maxClients = argv('max-clients', Number, 120)
const maxClientsPerIp = argv('max-clients-per-ip', Number, 8)
const trustedProxies = (argv('trusted-proxy', String) || '').split(',').map((s) => s.trim()).filter(Boolean)
// Per-address cap overrides, e.g. Nym IPR exits (README, "Nym exits"). Reloaded on SIGHUP.
const overridesFile = argv('ip-cap-overrides', String)
const overrides = overridesFile ? parseOverrides(fs.readFileSync(overridesFile, 'utf8')) : []
const maxPayload = argv('max-frame-bytes', Number, 1024 * 1024)
// Silence window (ms) for clients from an --ip-cap-overrides address. Over Nym the client's
// upstream can pause for about a minute under load (W0 re-run 2), so Nym exits get longer;
// everyone else keeps --silence-timeout (45 s) and frees a dead slot quickly.
const listedSilenceTimeout = argv('listed-silence-timeout', Number, 120000)
const ssl = {
  cert: argv('cert', String),
  key: argv('key', String)
}
const limits = {}
for (const [flag, key] of [
  ['max-streams', 'maxStreams'],
  ['max-servers', 'maxServers'],
  ['max-queries', 'maxQueries'],
  ['bytes-per-second', 'bytesPerSecond'],
  ['burst-bytes', 'burstBytes'],
  ['max-queued-bytes', 'maxQueuedBytes'],
  ['ops-per-second', 'opsPerSecond'],
  ['silence-timeout', 'silenceTimeout'] // ms, default 45000
]) {
  const v = argv(flag, Number)
  if (v !== null) limits[key] = v
}

const listedLimits = { ...limits, silenceTimeout: listedSilenceTimeout }
// relay() throws on a bad limit, and inside the 'connection' handler that ends the process at
// the first client. Check them at startup instead.
for (const o of [limits, listedLimits]) new Limits(o) // eslint-disable-line no-new

if ((ssl.cert && !ssl.key) || (!ssl.cert && ssl.key)) throw new Error('Requires both --cert and --key')

const node = new DHT()

if (ssl.cert) ssl.cert = fs.readFileSync(ssl.cert) // eg fullchain.pem
if (ssl.key) ssl.key = fs.readFileSync(ssl.key) // eg privkey.pem

const isSecure = ssl.cert && ssl.key
const server = (isSecure ? https : http).createServer({ ...ssl })
const wss = new WebSocketServer({ server, maxPayload })
const connections = new Set()
const counts = { opened: 0 }
const gate = new Gate({ maxClients, maxClientsPerIp, trustedProxies, overrides })

if (overridesFile) {
  console.log('ip-cap-overrides: ' + gate.overrides + ' entries')
  // The operator refreshes the file (README) and sends SIGHUP. A bad file keeps the old list.
  process.on('SIGHUP', function () {
    try {
      gate.setOverrides(parseOverrides(fs.readFileSync(overridesFile, 'utf8')))
      console.log('ip-cap-overrides: reloaded, ' + gate.overrides + ' entries')
    } catch (err) {
      console.error('ip-cap-overrides: reload failed, keeping the previous list: ' + err.message)
    }
  })
}

wss.on('connection', function (socket, req) {
  // ws emits 'error' for a bad frame; with no listener that throws and ends the process.
  // The refused path below had none.
  socket.on('error', noop)

  // Caps clients overall and per address. The address stays inside the gate, as a count.
  const admitted = gate.admit(req)
  if (!admitted.release) {
    socket.close(admitted.code, admitted.reason)
    return
  }

  connections.add(socket)
  counts.opened++

  socket.on('close', function () {
    connections.delete(socket)
    admitted.release()
  })

  const stream = new Stream(false, socket)
  stream.on('error', noop)
  relay(node, stream, admitted.listed ? listedLimits : limits)
})

// Aggregate metrics only.
setInterval(function () {
  console.log('clients=' + connections.size + ' addresses=' + gate.addresses + ' opened=' + counts.opened + ' refused=' + gate.refused + ' firewalled=' + node.firewalled)
}, 60000).unref()

node.ready().then(function () {
  // A firewalled relay node has to holepunch every relayed connection; on the same LAN as a
  // peer that races HyperDHT's LAN shortcut against its holepunch (see README).
  setTimeout(function () {
    if (node.firewalled) console.warn('WARNING: the relay HyperDHT node is firewalled. Run the relay on a host with a public address and an open UDP port.')
  }, 30000).unref()
})

server.listen(port, host, function () {
  const addr = server.address()
  console.log('Relay is listening at host', addr.address + ' (' + addr.family + ')', 'on port', addr.port)
})

goodbye(async function () {
  const termination = []
  const closing = waitForClose(server)

  server.close()

  for (const socket of connections) {
    termination.push(waitForClose(socket))
    socket.terminate()
  }

  await Promise.all(termination)
  await closing
  await node.destroy()
})

function noop () {}

function waitForClose (emitter) {
  return new Promise(resolve => emitter.once('close', resolve))
}

function argv (name, type, defaultValue = null) {
  const i = process.argv.indexOf('--' + name)
  if (type === Boolean) return i > -1
  if (i === -1) return defaultValue

  const hasValue = i < process.argv.length - 1
  if (!hasValue) return defaultValue

  let value = process.argv[i + 1]

  if (type === Number) {
    value = parseInt(value, 10)
    if (Number.isNaN(value)) throw new Error('Invalid CLI value for argument --' + name)
    return value
  }

  if (type === String) return value

  throw new Error('Invalid CLI type for argument --' + name)
}
