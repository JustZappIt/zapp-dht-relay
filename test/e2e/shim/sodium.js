'use strict'

// sodium-universal's browser build is sodium-javascript, which has no Ed25519 point
// arithmetic. noise-curve-ed (the DH used by every HyperDHT Noise handshake) calls
// crypto_scalarmult_ed25519_noclamp, so add that one function with @noble/curves.
// Test-only: the app ships a libsodium.js (WASM) build with the full API.

const sodium = require('sodium-javascript')
const { ed25519 } = require('@noble/curves/ed25519.js')

const L = ed25519.Point.Fn.ORDER

function leToBigInt (bytes) {
  let n = 0n
  for (let i = bytes.length - 1; i >= 0; i--) n = (n << 8n) | BigInt(bytes[i])
  return n
}

function crypto_scalarmult_ed25519_noclamp (q, n, p) { // eslint-disable-line camelcase
  const s = n.slice(0, 32)
  s[31] &= 127
  const k = leToBigInt(s) % L
  if (k === 0n) throw new Error('crypto_scalarmult_ed25519_noclamp: zero scalar')
  const P = ed25519.Point.fromBytes(p)
  if (P.isSmallOrder() || !P.isTorsionFree()) throw new Error('crypto_scalarmult_ed25519_noclamp: bad point')
  const Q = P.multiply(k)
  if (Q.is0()) throw new Error('crypto_scalarmult_ed25519_noclamp: identity')
  q.set(Q.toBytes())
}

module.exports = {
  ...sodium,
  crypto_scalarmult_ed25519_BYTES: 32,
  crypto_scalarmult_ed25519_SCALARBYTES: 32,
  crypto_scalarmult_ed25519_noclamp // eslint-disable-line camelcase
}
