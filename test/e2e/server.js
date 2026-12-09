'use strict'

// Local network for the e2e runs, all on 127.0.0.1, nothing public touched:
// - a 3-node HyperDHT testnet;
// - this repo's relay on a WebSocket server, its HyperDHT node on that testnet;
// - a static server for the browser bundle, with COOP/COEP and a strict CSP;
// - a JSON control API for native Node peers (HyperDHT over UDP) and relay diagnostics.
// Usage: node test/e2e/server.js [httpPort] [wsPort]   (prints "ready" when up)
// Env: E2E_RELAY_FIREWALLED=1 makes the relay node firewalled (the spike's setup);
//      E2E_DEBUG=1 adds HyperDHT connect/holepunch diagnostics to the relay trace.

const http = require('http')
const fs = require('fs')
const path = require('path')
const crypto = require('crypto')
const { WebSocketServer } = require('ws')
const DHT = require('hyperdht')
const createTestnet = require('hyperdht/testnet')
const b4a = require('b4a')
const { relay } = require('../../index.js')
const RelayStream = require('../../ws.js')
const { Peer } = require('./lib/peer')
const { traceProtocol } = require('./lib/trace')
const { hookRelay, hookServer } = require('./lib/debug')

const HTTP_PORT = Number(process.argv[2] || 47391)
const WS_PORT = Number(process.argv[3] || 47392)
const DEBUG = !!process.env.E2E_DEBUG
const here = __dirname
const stats = { clients: 0, refused: 0, custodialHandshakes: 0, unhandled: 0, unhandledCodes: [], stacks: [] }
let trace = []
const t0 = Date.now()
const log = (line) => {
  trace.push((Date.now() - t0) + 'ms ' + line)
  if (trace.length > 5000) trace.shift()
}

// A relay must never die from one client. Count anything that escapes instead, and fail the
// run on it (the runner checks `unhandled`).
function escaped (kind, err) {
  stats.unhandled++
  stats.unhandledCodes.push(kind + String((err && (err.code || err.message)) || err))
  if (stats.stacks.length < 5) stats.stacks.push(String(err && err.stack))
}
process.on('unhandledRejection', (err) => escaped('', err))
process.on('uncaughtException', (err) => escaped('uncaught: ', err))

async function main () {
  const testnet = await createTestnet(3, { host: '127.0.0.1' })
  const bootstrap = testnet.bootstrap

  // In production the relay runs on a host with a public address, so its HyperDHT node is
  // not firewalled. Native peers keep the default (firewalled, like phones behind NAT).
  const relayDht = new DHT({ bootstrap, host: '127.0.0.1', firewalled: !!process.env.E2E_RELAY_FIREWALLED })
  await relayDht.ready()
  if (DEBUG) hookRelay(relayDht, (l) => log('dbg ' + l))

  const wss = new WebSocketServer({ host: '127.0.0.1', port: WS_PORT })
  wss.on('error', (err) => { console.error('[server] ws listen failed:', err.message); process.exit(1) })
  wss.on('connection', (socket) => {
    const n = ++stats.clients
    const stream = new RelayStream(false, socket)
    stream.on('error', () => {})
    relay(relayDht, stream).then((node) => {
      if (!node) return stats.refused++
      if (node._defaultKeyPair.secretKey) stats.custodialHandshakes++
      traceProtocol(node._protocol, (line) => log('c' + n + ' ' + line))
    })
  })

  const natives = new Map()
  const native = (q) => {
    const n = natives.get(q.get('id'))
    if (!n) throw new Error('no native peer ' + q.get('id'))
    return n
  }

  async function nativeStart (seedHex, label) {
    const dht = new DHT({ bootstrap, host: '127.0.0.1' })
    await dht.ready()
    const keyPair = DHT.keyPair(b4a.from(seedHex, 'hex'))
    const peer = new Peer(dht, keyPair, label)
    const id = crypto.randomBytes(4).toString('hex')
    natives.set(id, { dht, peer })
    return { id, publicKey: peer.hex }
  }

  const timeout = (q, def) => new Promise((resolve) => setTimeout(resolve, Number(q.get('timeout') || def), null))

  const api = {
    '/native/start': (q) => nativeStart(q.get('seed'), q.get('label') || 'native'),
    '/native/join': (q) => native(q).peer.join(b4a.from(q.get('topic'), 'hex')).then(() => ({})),
    '/native/listen': async (q) => {
      const { peer } = native(q)
      await peer.listen()
      if (DEBUG) hookServer(peer.server, (l) => log('dbg ' + l))
      return {}
    },
    '/native/connect': (q) => { native(q).peer.connect(b4a.from(q.get('remote'), 'hex')); return {} },
    '/native/wait': async (q) => {
      const { peer } = native(q)
      await Promise.race([peer.done, timeout(q, 20000)])
      return peer.status()
    },
    '/native/destroy': (q) => { native(q).peer.destroyAll(); return {} },
    '/native/closed': async (q) => {
      const { peer } = native(q)
      const ok = await peer.waitClosed(Number(q.get('timeout') || 5000))
      return { ok, ...peer.status() }
    },
    '/native/stop': async (q) => {
      const n = natives.get(q.get('id'))
      if (!n) return {}
      natives.delete(q.get('id'))
      await n.peer.close()
      await n.dht.destroy().catch(() => {})
      return {}
    },
    '/relay/stats': () => ({ ...stats, natives: natives.size }),
    '/relay/trace': () => ({ trace }),
    '/relay/reset': () => { trace = []; return {} }
  }

  const csp = [
    "default-src 'self'",
    "script-src 'self' 'wasm-unsafe-eval'",
    `connect-src 'self' ws://127.0.0.1:${WS_PORT}`,
    "object-src 'none'",
    "base-uri 'none'",
    "require-trusted-types-for 'script'"
  ].join('; ')

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, 'http://127.0.0.1')
    const handler = api[url.pathname]
    if (handler) {
      try {
        const out = await handler(url.searchParams)
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(JSON.stringify(out))
      } catch (err) {
        res.writeHead(500, { 'content-type': 'text/plain' })
        res.end(String(err && err.stack))
      }
      return
    }
    const file = url.pathname === '/' ? 'browser/index.html' : url.pathname === '/peer.js' ? 'dist/peer.js' : null
    if (!file) { res.writeHead(404); res.end(); return }
    res.writeHead(200, {
      'content-type': file.endsWith('.html') ? 'text/html' : 'text/javascript',
      'cross-origin-opener-policy': 'same-origin',
      'cross-origin-embedder-policy': 'require-corp',
      'cross-origin-resource-policy': 'same-origin',
      'content-security-policy': csp
    })
    res.end(fs.readFileSync(path.join(here, file)))
  })
  server.on('error', (err) => { console.error('[server] http listen failed:', err.message); process.exit(1) })
  server.listen(HTTP_PORT, '127.0.0.1', () => console.log(`[server] ready http://127.0.0.1:${HTTP_PORT} ws://127.0.0.1:${WS_PORT}`))

  const shutdown = async () => {
    server.close()
    wss.close()
    for (const n of natives.values()) {
      await n.peer.close()
      await n.dht.destroy().catch(() => {})
    }
    await relayDht.destroy().catch(() => {})
    await testnet.destroy().catch(() => {})
    process.exit(0)
  }
  process.on('SIGINT', shutdown)
  process.on('SIGTERM', shutdown)
}

main().catch((err) => { console.error(err); process.exit(1) })
