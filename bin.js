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
const Stream = require('./ws.js')
const goodbye = require('graceful-goodbye')

const port = argv('port', Number, 49443)
const host = argv('host', String)
const maxClients = argv('max-clients', Number, 1000)
const maxPayload = argv('max-frame-bytes', Number, 16 * 1024 * 1024)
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
  ['ops-per-second', 'opsPerSecond']
]) {
  const v = argv(flag, Number)
  if (v !== null) limits[key] = v
}

if ((ssl.cert && !ssl.key) || (!ssl.cert && ssl.key)) throw new Error('Requires both --cert and --key')

const node = new DHT()

if (ssl.cert) ssl.cert = fs.readFileSync(ssl.cert) // eg fullchain.pem
if (ssl.key) ssl.key = fs.readFileSync(ssl.key) // eg privkey.pem

const isSecure = ssl.cert && ssl.key
const server = (isSecure ? https : http).createServer({ ...ssl })
const wss = new WebSocketServer({ server, maxPayload })
const connections = new Set()
const counts = { opened: 0, refused: 0 }

wss.on('connection', function (socket) {
  // ws emits 'error' for a bad frame; with no listener that throws and ends the process.
  // The refused path below had none.
  socket.on('error', noop)

  if (connections.size >= maxClients) {
    counts.refused++
    socket.close(1013, 'Relay full')
    return
  }

  connections.add(socket)
  counts.opened++

  socket.on('close', function () {
    connections.delete(socket)
  })

  const stream = new Stream(false, socket)
  stream.on('error', noop)
  relay(node, stream, limits)
})

// Aggregate metrics only.
setInterval(function () {
  console.log('clients=' + connections.size + ' opened=' + counts.opened + ' refused=' + counts.refused + ' firewalled=' + node.firewalled)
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
