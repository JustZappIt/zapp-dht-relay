// Large blocks (64-256 KiB) through a slow WebSocket: W0 saw 64 KiB Hypercore blocks stall
// over the relay (a few arrive, then nothing, no error). Every byte must arrive, in order.

import test from 'brittle'
import net from 'net'
import crypto from 'crypto'
import { WebSocketServer, WebSocket } from 'ws'
import Hypercore from 'hypercore'
import RAM from 'random-access-memory'

import DHT, { relay } from '../index.js'
import Stream from '../ws.js'
import { withDHT } from './helpers/with-dht.mjs'

const KiB = 1024

// A TCP hop that carries the relay's bytes to the client at `rate` bytes/s, with real TCP
// backpressure, and `latency` ms each way: a slow link (or a mixnet tunnel) before the browser.
async function slowLink (target, rate, latency = 0) {
  const sockets = new Set()
  const later = (fn) => latency ? setTimeout(fn, latency) : fn()
  const server = net.createServer((down) => {
    const up = net.connect(target)
    sockets.add(up)
    sockets.add(down)
    down.on('data', (chunk) => later(() => up.write(chunk)))
    up.on('data', (chunk) => {
      up.pause()
      later(() => down.write(chunk))
      setTimeout(() => up.resume(), Math.ceil((chunk.byteLength / rate) * 1000))
    })
    const end = () => { up.destroy(); down.destroy() }
    up.on('error', end).on('close', end)
    down.on('error', end).on('close', end)
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  return {
    port: server.address().port,
    close () {
      for (const s of sockets) s.destroy()
      server.close()
    }
  }
}

async function withSlowRelay (dht, opts, rate, cb, latency = 0) {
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
    await cb(client, relays)
  } finally {
    for (const n of nodes) await n.destroy({ force: true })
    link.close()
    server.close()
  }
}

// Resolves with p, or rejects if it takes longer than ms (and leaves no timer behind).
function within (p, ms, what) {
  let timer
  const timeout = new Promise((resolve, reject) => { timer = setTimeout(() => reject(new Error(what + ' stalled')), ms) })
  return Promise.race([p, timeout]).finally(() => clearTimeout(timer))
}

function blocks (total) {
  const out = []
  let n = 0
  while (n < total) {
    const size = (64 + crypto.randomInt(0, 193)) * KiB // 64-256 KiB
    out.push(crypto.randomBytes(size))
    n += size
  }
  return out
}

function collect (stream, total, ms) {
  return new Promise((resolve, reject) => {
    const got = []
    let n = 0
    const timer = setTimeout(() => reject(new Error('stalled at ' + n + ' of ' + total + ' bytes')), ms)
    stream.on('data', (d) => {
      got.push(d)
      n += d.byteLength
      if (n >= total) {
        clearTimeout(timer)
        resolve(Buffer.concat(got))
      }
    })
    stream.once('error', (err) => { clearTimeout(timer); reject(err) })
  })
}

// These run past brittle's default 30 s test timeout, which ends the whole run early.
// Slow link 256 KiB/s, relay at 1 MiB/s with a small burst so the relay's own throttle and
// its "client not reading" pause both engage.
const opts = { bytesPerSecond: 1024 * KiB, burstBytes: 256 * KiB }

test('64-256 KiB blocks from a peer reach a client behind a slow WebSocket', { timeout: 120000 }, (t) => withDHT((a) => withSlowRelay(a, opts, 256 * KiB, async (client) => {
  const data = blocks(3 * 1024 * KiB)
  const total = data.reduce((n, b) => n + b.byteLength, 0)
  const server = a.createServer()
  server.on('connection', (c) => {
    c.on('error', () => {})
    for (const b of data) c.write(b)
  })
  await server.listen()

  const b = await client()
  const socket = b.connect(server.publicKey)
  socket.on('error', () => {})
  const got = await collect(socket, total, 60000)
  t.ok(got.equals(Buffer.concat(data)), (total / KiB / KiB).toFixed(1) + ' MiB in ' + data.length + ' blocks, intact and in order')
  socket.destroy()
  await server.close()
})))

test('64-256 KiB blocks from a client behind a slow WebSocket reach a peer', { timeout: 120000 }, (t) => withDHT((a) => withSlowRelay(a, opts, 256 * KiB, async (client) => {
  const data = blocks(3 * 1024 * KiB)
  const total = data.reduce((n, b) => n + b.byteLength, 0)
  const server = a.createServer()
  const received = new Promise((resolve, reject) => server.on('connection', (c) => {
    c.on('error', () => {})
    collect(c, total, 60000).then(resolve, reject)
  }))
  await server.listen()

  const b = await client()
  const socket = b.connect(server.publicKey)
  socket.on('error', () => {})
  for (const block of data) socket.write(block)
  t.ok((await received).equals(Buffer.concat(data)), 'intact and in order')
  socket.destroy()
  await server.close()
})))

test('Hypercore with 64 KiB blocks replicates through a slow WebSocket', { timeout: 120000 }, (t) => withDHT((a) => withSlowRelay(a, opts, 256 * KiB, async (client) => {
  const source = new Hypercore(RAM)
  await source.ready()
  const count = 48 // 3 MiB
  const batch = []
  for (let i = 0; i < count; i++) batch.push(crypto.randomBytes(64 * KiB))
  await source.append(batch)

  const server = a.createServer()
  server.on('connection', (c) => {
    c.on('error', () => {})
    source.replicate(c)
  })
  await server.listen()

  const b = await client()
  const copy = new Hypercore(RAM, source.key)
  await copy.ready()
  const socket = b.connect(server.publicKey)
  socket.on('error', () => {})
  copy.replicate(socket)

  for (let i = 0; i < count; i++) {
    const block = await within(copy.get(i), 30000, 'block ' + i)
    if (!block.equals(batch[i])) throw new Error('block ' + i + ' differs')
  }
  t.pass(count + ' blocks of 64 KiB replicated')

  socket.destroy()
  await copy.close()
  await source.close()
  await server.close()
})))

// A history pull over a high-latency, low-rate link: the whole range is requested at once,
// so the relay holds what the peer sends faster than the link carries (UDX has no receive
// window). It must complete, and stay under the per-client cap that would close the stream.
test('Hypercore range pull, 64 KiB blocks, over a mixnet-like link (64 KiB/s, 1 s each way)', { timeout: 120000 }, (t) => withDHT((a) => withSlowRelay(a, {}, 64 * KiB, async (client, relays) => {
  const source = new Hypercore(RAM)
  await source.ready()
  const count = 32 // 2 MiB
  const batch = []
  for (let i = 0; i < count; i++) batch.push(crypto.randomBytes(64 * KiB))
  await source.append(batch)

  const server = a.createServer()
  server.on('connection', (c) => {
    c.on('error', () => {})
    source.replicate(c)
  })
  await server.listen()

  const b = await client()
  const copy = new Hypercore(RAM, source.key)
  await copy.ready()
  const socket = b.connect(server.publicKey)
  socket.on('error', (err) => t.comment('client stream error: ' + err.message))
  copy.replicate(socket)
  copy.download({ start: 0, end: count })

  let peak = 0
  const sample = setInterval(() => { for (const r of relays) peak = Math.max(peak, r._unread() + r._backlog()) }, 50)
  const t0 = Date.now()
  try {
    for (let i = 0; i < count; i++) {
      const block = await within(copy.get(i), 90000, 'block ' + i)
      if (!block.equals(batch[i])) throw new Error('block ' + i + ' differs')
    }
  } finally {
    clearInterval(sample)
  }
  t.pass(count + ' blocks in ' + Math.round((Date.now() - t0) / 1000) + ' s')
  t.ok(peak < relays[0]._limits.maxQueuedBytes, 'relay held at most ' + (peak / KiB).toFixed(0) + ' KiB for the client')

  socket.destroy()
  await copy.close()
  await source.close()
  await server.close()
}, 1000)))
