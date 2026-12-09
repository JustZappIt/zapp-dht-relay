// The 45 s ping drop over a slow link. W0 re-run on R1: a 64 KiB Hypercore pull over Nym put
// about 3 MiB in flight beyond the relay. The link drains at about 15 KiB/s, so the relay's
// pings sat minutes behind that data, and both ends dropped a working transport at 45 s. Any
// frame received now counts as a sign of life. A peer that sends nothing is still dropped.

import test from 'brittle'
import crypto from 'crypto'
import Hypercore from 'hypercore'
import RAM from 'random-access-memory'

import { withDHT } from './helpers/with-dht.mjs'
import { withSlowRelay } from './helpers/slow-relay.mjs'

const KiB = 1024
const DROP_MS = 45000

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

// Each side's transport: the client node's and the relay's.
async function watchClose (client, relays) {
  while (relays.length === 0) await sleep(50)
  const closed = { client: null, relay: null }
  const t0 = Date.now()
  client._protocol._stream.once('close', () => { closed.client = Date.now() - t0 })
  relays[0]._protocol._stream.once('close', () => { closed.relay = Date.now() - t0 })
  return closed
}

test('a 3 MiB pull behind a 15 KiB/s link outlives the 45 s ping drop', { timeout: 120000 }, (t) => withDHT((a) => withSlowRelay(a, {}, 15 * KiB, async (client, relays) => {
  const source = new Hypercore(RAM)
  await source.ready()
  const count = 48 // Hypercore's in-flight cap over a relayed stream: 48 x 64 KiB = 3 MiB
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
  const closed = await watchClose(b, relays)
  const copy = new Hypercore(RAM, source.key)
  await copy.ready()
  const socket = b.connect(server.publicKey)
  socket.on('error', () => {})
  copy.replicate(socket)
  let blocks = 0
  copy.on('download', () => { blocks++ })
  copy.download({ start: 0, end: count })

  await sleep(DROP_MS - 5000)
  const before = blocks
  await sleep(25000) // 20 s past the drop
  t.comment(before + ' blocks at 40 s, ' + blocks + ' at 65 s')

  t.is(closed.client, null, 'client kept the transport' + (closed.client ? ' (closed at ' + closed.client + ' ms)' : ''))
  t.is(closed.relay, null, 'relay kept the client' + (closed.relay ? ' (closed at ' + closed.relay + ' ms)' : ''))
  t.ok(blocks > before, 'blocks still arriving after 45 s')

  socket.destroy()
  await copy.close()
  await source.close()
  await server.close()
})))

test('a client that goes silent is still dropped after 45 s', { timeout: 120000 }, (t) => withDHT((a) => withSlowRelay(a, {}, 1024 * KiB, async (client, relays, link) => {
  const b = await client()
  const closed = await watchClose(b, relays)
  link.freeze() // nothing crosses the link either way from here on

  await sleep(DROP_MS + 10000)

  t.ok(closed.relay !== null && closed.relay >= DROP_MS - 1000, 'relay dropped the silent client at ' + closed.relay + ' ms')
  t.ok(closed.client !== null && closed.client >= DROP_MS - 1000, 'client dropped the silent relay at ' + closed.client + ' ms')
})))

// bin.js gives clients from --ip-cap-overrides addresses (Nym exits) --listed-silence-timeout
// (120 s) and everyone else --silence-timeout (45 s); both reach relay() as silenceTimeout.
// Scaled down here: a 3 s and an 8 s window on the relay side.
for (const windowMs of [3000, 8000]) {
  test('the relay silence window is configurable: ' + windowMs + ' ms', { timeout: 60000 }, (t) => withDHT((a) => withSlowRelay(a, { silenceTimeout: windowMs }, 1024 * KiB, async (client, relays, link) => {
    const b = await client()
    const closed = await watchClose(b, relays)
    link.freeze()

    await sleep(windowMs - 1000)
    t.is(closed.relay, null, 'relay still holds the client 1 s before its window')
    await sleep(3000)
    t.ok(closed.relay !== null && closed.relay >= windowMs - 1000, 'relay dropped the silent client at ' + closed.relay + ' ms')
    t.is(closed.client, null, 'the client keeps its own 45 s window')
  })))
}
