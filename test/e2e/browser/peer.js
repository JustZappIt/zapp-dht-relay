'use strict'
/* global WebSocket */

// Browser side of the e2e harness: one page = one relayed peer, always non-custodial.

const b4a = require('b4a')
const sodium = require('sodium-universal')
const RelayedDHT = require('../../../index.js')
const RelayStream = require('../../../ws.js')
const { Peer } = require('../lib/peer')
const { traceProtocol } = require('../lib/trace')

let peer = null
let dht = null
const trace = []
const pageErrors = []
globalThis.addEventListener('error', (e) => pageErrors.push(String(e.message)))
globalThis.addEventListener('unhandledrejection', (e) => pageErrors.push('unhandled: ' + String(e.reason && (e.reason.stack || e.reason))))

function keyPairFromSeed (seedHex) {
  const publicKey = b4a.alloc(32)
  const secretKey = b4a.alloc(64)
  sodium.crypto_sign_seed_keypair(publicKey, secretKey, b4a.from(seedHex, 'hex'))
  return { publicKey, secretKey }
}

async function start ({ relayUrl, seedHex, label }) {
  const t0 = Date.now()
  const ws = new WebSocket(relayUrl)
  dht = new RelayedDHT(new RelayStream(true, ws), { custodial: false, keyPair: keyPairFromSeed(seedHex) })
  traceProtocol(dht._protocol, (line) => {
    trace.push((Date.now() - t0) + 'ms ' + line)
    if (trace.length > 600) trace.shift()
  })
  await dht.ready()
  peer = new Peer(dht, dht.defaultKeyPair, label)
  return { publicKey: peer.hex }
}

async function join ({ topicHex, client = true, server = true }) {
  await peer.join(b4a.from(topicHex, 'hex'), { client, server })
}

async function listen () {
  try {
    await peer.listen()
    return { ok: true }
  } catch (err) {
    return { ok: false, error: err.message }
  }
}

function destroyAll () { peer.destroyAll() }

async function waitClosed ({ timeoutMs }) {
  const ok = await peer.waitClosed(timeoutMs)
  return { ok, ...peer.status(), pageErrors, trace: ok ? [] : trace.slice() }
}

function connect ({ remoteHex }) { peer.connect(b4a.from(remoteHex, 'hex')) }

async function wait ({ timeoutMs }) {
  const timer = new Promise((resolve) => setTimeout(resolve, timeoutMs, null))
  const result = await Promise.race([peer.done, timer])
  return { ...peer.status(), result, pageErrors, trace: result ? [] : trace.slice() }
}

async function stop () {
  if (peer) await peer.close()
  if (dht) await dht.destroy({ force: true }).catch(() => {})
  peer = null
  dht = null
}

globalThis.e2e = { start, join, listen, connect, wait, stop, destroyAll, waitClosed }
globalThis.e2eReady = true
