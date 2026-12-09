// Tests for the Zapp fork's changes: non-custodial only, close propagation, error
// isolation, signature checks and per-client limits.

import test from 'brittle'
import { WebSocketServer, WebSocket } from 'ws'
import HyperDHT from 'hyperdht'

import DHT, { relay } from '../index.js'
import Stream from '../ws.js'
import { Protocol } from '../lib/protocol.js'
import { withDHT } from './helpers/with-dht.mjs'

const escaped = []
process.on('unhandledRejection', (err) => escaped.push(err))
process.on('uncaughtException', (err) => escaped.push(err))

async function withRelay (dht, opts, cb) {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await new Promise((resolve) => server.once('listening', resolve))
  const nodes = []
  server.on('connection', (socket) => nodes.push(relay(dht, new Stream(false, socket), opts)))
  const clients = []
  const client = async (options = {}) => {
    const socket = new WebSocket(`ws://127.0.0.1:${server.address().port}`)
    const node = new DHT(new Stream(true, socket), options)
    await node.ready()
    clients.push(node)
    return node
  }
  try {
    await cb(client, nodes)
  } finally {
    for (const c of clients) await c.destroy({ force: true })
    server.close()
  }
}

const closed = (stream, ms = 5000) => new Promise((resolve, reject) => {
  const timer = setTimeout(() => reject(new Error('stream did not close in ' + ms + ' ms')), ms)
  stream.once('close', () => { clearTimeout(timer); resolve() })
})

test('custodial mode is gone on the client', (t) => {
  t.exception(() => new DHT(new Stream(true, { addEventListener () {} }), { custodial: true }), /Custodial mode was removed/)
})

test('relay refuses a client that sends its secret key', (t) => withDHT((a) => withRelay(a, {}, async (client, nodes) => {
  const kp = HyperDHT.keyPair()
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await new Promise((resolve) => server.once('listening', resolve))
  const refused = new Promise((resolve) => server.on('connection', (socket) => resolve(relay(a, new Stream(false, socket)))))
  const socket = new WebSocket(`ws://127.0.0.1:${server.address().port}`)
  const protocol = new Protocol(new Stream(true, socket))
  protocol.handshake.send({ custodial: true, publicKey: kp.publicKey, secretKey: kp.secretKey })
  t.is(await refused, null, 'relay() resolves null for a custodial handshake')
  await closed(protocol._stream)
  t.pass('relay closed the client')
  server.close()
})))

test('remote destroy of an incoming stream reaches the relayed server', (t) => withDHT((a) => withRelay(a, {}, async (client) => {
  const b = await client()
  const server = b.createServer()
  await server.listen()

  const incoming = new Promise((resolve) => server.once('connection', resolve))
  const socket = a.connect(server.publicKey)
  socket.on('error', () => {})
  await new Promise((resolve) => socket.once('open', resolve))

  const conn = await incoming
  conn.on('error', () => {})
  socket.destroy(new Error('remote went away'))

  await closed(conn)
  t.pass('relayed side closed')
  t.is(escaped.length, 0, 'nothing escaped on the relay')
  await server.close()
})))

test('remote destroy of an outgoing stream reaches the relayed client', (t) => withDHT((a) => withRelay(a, {}, async (client) => {
  const b = await client()
  const server = a.createServer()
  await server.listen()

  const incoming = new Promise((resolve) => server.once('connection', resolve))
  const socket = b.connect(server.publicKey)
  socket.on('error', () => {})
  await new Promise((resolve) => socket.once('open', resolve))

  const conn = await incoming
  conn.on('error', () => {})
  conn.destroy()

  await closed(socket)
  t.pass('relayed side closed')
  await server.close()
})))

test('a key already listening is refused, and the relay survives', (t) => withDHT((a) => withRelay(a, {}, async (client) => {
  const kp = HyperDHT.keyPair()
  const b = await client({ keyPair: kp })
  const c = await client({ keyPair: kp })

  const first = b.createServer()
  await first.listen(kp)

  const second = c.createServer()
  await t.exception(second.listen(kp), /RELAY_LISTEN_REFUSED/)

  const incoming = new Promise((resolve) => first.once('connection', resolve))
  const socket = a.connect(kp.publicKey)
  socket.on('error', () => {})
  await incoming
  t.pass('the first listener still accepts connections')
  t.is(escaped.length, 0, 'nothing escaped on the relay')
  socket.destroy()
  await first.close()
})))

test('announces with a signature that does not verify are not published', (t) => withDHT((a) => withRelay(a, {}, async (client) => {
  const b = await client()
  const owner = HyperDHT.keyPair()
  const other = HyperDHT.keyPair()
  const topic = Buffer.alloc(32, 'forged')

  // Claims owner's public key but signs with another key.
  const forged = { publicKey: owner.publicKey, secretKey: other.secretKey }
  await b.announce(topic, forged).finished().catch(() => {})

  let found = 0
  for await (const result of a.lookup(topic)) found += result.peers.length
  t.is(found, 0, 'nothing announced under a key the client does not hold')

  await b.announce(topic, owner).finished()
  for await (const result of a.lookup(topic)) found += result.peers.length
  t.ok(found > 0, 'the real owner can announce')
})))

test('per-client stream limit', (t) => withDHT((a) => withRelay(a, { maxStreams: 1 }, async (client) => {
  const b = await client()
  const server = a.createServer()
  server.on('connection', (c) => c.on('error', () => {}))
  await server.listen()

  const one = b.connect(server.publicKey)
  one.on('error', () => {})
  await new Promise((resolve) => one.once('open', resolve))

  const two = b.connect(server.publicKey)
  const err = await new Promise((resolve) => two.once('error', resolve))
  t.ok(/RELAY_LIMIT/.test(err.message), 'second stream refused: ' + err.message)

  one.destroy()
  await server.close()
})))

test('relay option validation', (t) => {
  t.exception(() => relay(null, new Stream(false, { addEventListener () {}, readyState: 1 }), { maxStreams: -1 }), /must be a positive number/)
  t.exception(() => relay(null, new Stream(false, { addEventListener () {}, readyState: 1 }), { silenceTimeout: 2 ** 31 }), /must be at most/)
})

test('byte rate limit throttles in order, both ways, without losing data', (t) => withDHT((a) => withRelay(a, { bytesPerSecond: 256 * 1024, burstBytes: 64 * 1024 }, async (client) => {
  const b = await client()
  const server = a.createServer()
  const total = 512 * 1024
  const payload = Buffer.alloc(total)
  for (let i = 0; i < total; i++) payload[i] = i & 0xff

  server.on('connection', (c) => {
    c.on('error', () => {})
    const got = []
    let n = 0
    c.on('data', (d) => {
      got.push(d)
      n += d.byteLength
      if (n === total) c.write(Buffer.concat(got)) // echo it back through the relay
    })
  })
  await server.listen()

  const socket = b.connect(server.publicKey)
  socket.on('error', () => {})
  const t0 = Date.now()
  for (let i = 0; i < total; i += 16 * 1024) socket.write(payload.subarray(i, i + 16 * 1024))

  const back = []
  let n = 0
  await new Promise((resolve) => socket.on('data', (d) => {
    back.push(d)
    n += d.byteLength
    if (n >= total) resolve()
  }))
  const ms = Date.now() - t0
  t.ok(Buffer.concat(back).equals(payload), 'echo intact')
  // 512 KiB up and 512 KiB down at 256 KiB/s with a 64 KiB burst: about 1.75 s each way.
  t.ok(ms > 2500, 'throttled (' + ms + ' ms)')
  socket.destroy()
  await server.close()
})))

test('a client far over its byte rate is disconnected', (t) => withDHT((a) => withRelay(a, { bytesPerSecond: 16 * 1024, burstBytes: 16 * 1024, maxQueuedBytes: 128 * 1024 }, async (client, nodes) => {
  const b = await client()
  const server = a.createServer()
  server.on('connection', (c) => c.on('error', () => {}))
  await server.listen()

  const socket = b.connect(server.publicKey)
  socket.on('error', () => {})
  await new Promise((resolve) => socket.once('open', resolve))
  const node = await nodes[0]
  for (let i = 0; i < 32; i++) socket.write(Buffer.alloc(16 * 1024))
  await closed(node._protocol._stream)
  t.ok(node.closed, 'relay closed the flooding client')
  await server.close()
})))

// Review fixes (R1 audit).

test('a malformed frame closes that client only, even before its handshake', (t) => withDHT((a) => withRelay(a, {}, async (client) => {
  const before = escaped.length
  const b = await client()
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await new Promise((resolve) => server.once('listening', resolve))
  const relayed = new Promise((resolve) => server.on('connection', (socket) => resolve(relay(a, new Stream(false, socket)))))
  const socket = new WebSocket(`ws://127.0.0.1:${server.address().port}`)
  socket.on('error', () => {})
  await new Promise((resolve) => socket.once('open', resolve))
  // A varint above 2^53: compact-encoding 3 throws RangeError, which safety-catch rethrew.
  socket.send(Buffer.from([0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]))
  t.is(await relayed, null, 'client refused')
  await new Promise((resolve) => setTimeout(resolve, 100))
  t.is(escaped.length, before, 'nothing escaped on the relay')
  await b.lookup(Buffer.alloc(32, 'still-up')).finished()
  t.pass('other clients still work')
  server.close()
})))

test('a Noise reply with no call in flight is ignored', (t) => withDHT((a) => withRelay(a, {}, async () => {
  const before = escaped.length
  const target = a.createServer()
  await target.listen()
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await new Promise((resolve) => server.once('listening', resolve))
  server.on('connection', (socket) => relay(a, new Stream(false, socket)))
  const protocol = new Protocol(new Stream(true, new WebSocket(`ws://127.0.0.1:${server.address().port}`)))
  protocol._stream.on('error', () => {})
  const kp = HyperDHT.keyPair()
  const replied = new Promise((resolve) => protocol.on('noiseSend', (m) => {
    protocol.noiseReply.send({ id: m.id, payload: Buffer.alloc(48, 1), isInitiator: true })
    protocol.noiseReply.send({ id: m.id, payload: Buffer.alloc(48, 1), isInitiator: true })
    resolve()
  }))
  protocol.handshake.send({ custodial: false, publicKey: kp.publicKey, secretKey: null })
  protocol.connect.send({ custodial: false, alias: 1, publicKey: kp.publicKey, secretKey: null, remotePublicKey: target.publicKey })
  await replied
  await new Promise((resolve) => setTimeout(resolve, 200))
  t.is(escaped.length, before, 'nothing escaped on the relay')
  protocol._stream.destroy()
  server.close()
  await target.close()
})))

test('a client cannot listen on a key it does not hold', (t) => withDHT((a) => withRelay(a, {}, async (client) => {
  const owner = HyperDHT.keyPair()
  const attacker = await client()
  const squat = attacker.createServer()
  await t.exception(squat.listen({ publicKey: owner.publicKey, secretKey: HyperDHT.keyPair().secretKey }), /RELAY_LISTEN_REFUSED/, 'listen without the secret key refused')

  const b = await client({ keyPair: owner })
  const real = b.createServer()
  await real.listen(owner)
  t.pass('the owner can still listen')
  await real.close()
})))

test('a client that stops reading is bounded, not buffered forever', (t) => withDHT((a) => withRelay(a, { maxQueuedBytes: 1024 * 1024, burstBytes: 256 * 1024, bytesPerSecond: 1024 * 1024 }, async (client, nodes) => {
  const b = await client()
  const server = a.createServer()
  const chunk = Buffer.alloc(64 * 1024)
  server.on('connection', (c) => {
    c.on('error', () => {})
    const pump = () => { while (!c.destroying && c.write(chunk)); }
    c.on('drain', pump)
    pump()
  })
  await server.listen()

  const socket = b.connect(server.publicKey)
  const failed = new Promise((resolve) => socket.once('error', resolve))
  await new Promise((resolve) => socket.once('open', resolve))
  b._protocol._stream._socket._socket.pause() // stop reading from the relay
  const node = await nodes[0]

  let peak = 0
  for (let i = 0; i < 300; i++) {
    await new Promise((resolve) => setTimeout(resolve, 10))
    peak = Math.max(peak, node._backlog(), node._unread())
  }
  t.ok(peak < 4 * 1024 * 1024, 'relay held at most ' + (peak / 1048576).toFixed(1) + ' MiB for it')
  b._protocol._stream._socket._socket.resume()
  const err = await failed
  t.ok(/RELAY_LIMIT/.test(err.message), 'the flooding stream was closed: ' + err.message)
  await server.close()
})))

test('a client that stops reading cannot grow its backlog with pings', async (t) => {
  // Each ping gets a pong outside the relayed-data path. Flooding until ws itself queues is
  // timing-dependent (loopback kernel buffers absorb several MiB first), so the test sets the
  // relay's queued amount and checks that the next client frame closes the client.
  const cap = 256 * 1024
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await new Promise((resolve) => server.once('listening', resolve))
  const relayed = new Promise((resolve) => server.on('connection', (socket) => {
    const stream = new Stream(false, socket)
    relay({}, stream, { maxQueuedBytes: cap })
    resolve([socket, stream])
  }))
  const socket = new WebSocket(`ws://127.0.0.1:${server.address().port}`)
  const p = new Protocol(new Stream(true, socket))
  p._stream.on('error', () => {})
  await p.ready()
  p.handshake.send({ custodial: false, publicKey: Buffer.alloc(32, 1), secretKey: null })
  const [relaySocket, relayStream] = await relayed
  const queued = { bytes: 0 }
  Object.defineProperty(relaySocket, 'bufferedAmount', { get: () => queued.bytes })

  for (let i = 0; i < 100; i++) p.ping.send()
  await new Promise((resolve) => setTimeout(resolve, 200))
  t.is(relayStream.destroyed, false, 'pings are fine while the backlog is under the cap')

  queued.bytes = cap + 1
  const gone = new Promise((resolve) => {
    relayStream.once('close', () => resolve(true))
    setTimeout(resolve, 2000, false)
  })
  p.ping.send()
  t.ok(await gone, 'the next frame past the cap closes the client')
  relayStream.destroy()
  socket.terminate()
  server.close()
})

test('per-client request rate', (t) => withDHT((a) => withRelay(a, { opsPerSecond: 1, opsBurst: 2 }, async (client) => {
  const b = await client()
  const results = await Promise.all([0, 1, 2, 3].map((i) => b.lookup(Buffer.alloc(32, i)).finished().then(() => 'ok', (e) => e.message)))
  t.ok(results.length === 4, 'lookups settle: ' + results.join(', '))
  const s = b.connect(HyperDHT.keyPair().publicKey)
  const err = await new Promise((resolve) => s.once('error', resolve))
  t.ok(/RELAY_LIMIT: too many requests/.test(err.message), 'connect over the rate refused: ' + err.message)
})))
