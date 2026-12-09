// A relay reached through a slow link, for tests that need data to pile up between the relay
// and the client the way it does in a mixnet tunnel.

import net from 'net'
import { WebSocketServer, WebSocket } from 'ws'

import DHT, { relay } from '../../index.js'
import Stream from '../../ws.js'

const KiB = 1024

// A TCP hop that carries the relay's bytes to the client at `rate` bytes/s, with real TCP
// backpressure, and `latency` ms each way: a slow link (or a mixnet tunnel) before the browser.
// freeze() stops it carrying anything, either way, without closing it: a silent peer.
export async function slowLink (target, rate, latency = 0) {
  const sockets = new Set()
  let frozen = false
  const later = (fn) => latency ? setTimeout(fn, latency) : fn()
  const server = net.createServer((down) => {
    const up = net.connect(target)
    sockets.add(up)
    sockets.add(down)
    down.on('data', (chunk) => later(() => { if (!frozen) up.write(chunk) }))
    up.on('data', (chunk) => {
      up.pause()
      later(() => { if (!frozen) down.write(chunk) })
      setTimeout(() => up.resume(), Math.ceil((chunk.byteLength / rate) * 1000))
    })
    const end = () => { up.destroy(); down.destroy() }
    up.on('error', end).on('close', end)
    down.on('error', end).on('close', end)
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  return {
    port: server.address().port,
    freeze () {
      frozen = true
    },
    close () {
      for (const s of sockets) s.destroy()
      server.close()
    }
  }
}

// cb(client, relays, link): client() opens a relayed DHT node behind the slow link; relays
// holds the relay side of each client.
export async function withSlowRelay (dht, opts, rate, cb, latency = 0) {
  const relays = []
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0, maxPayload: 1024 * KiB })
  await new Promise((resolve) => server.once('listening', resolve))
  server.on('connection', (socket) => {
    const stream = new Stream(false, socket)
    stream.on('error', () => {})
    relay(dht, stream, opts).then((p) => { if (p) relays.push(p) })
  })
  const link = await slowLink(server.address().port, rate, latency)
  const nodes = []
  const client = async () => {
    const node = new DHT(new Stream(true, new WebSocket('ws://127.0.0.1:' + link.port)))
    await node.ready()
    nodes.push(node)
    return node
  }
  try {
    await cb(client, relays, link)
  } finally {
    for (const n of nodes) await n.destroy({ force: true })
    link.close()
    server.close()
  }
}
