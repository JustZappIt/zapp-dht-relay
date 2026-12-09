const b4a = require('b4a')
const c = require('compact-encoding')
const sodium = require('sodium-universal')
const { NS } = require('hyperdht/lib/constants')
const m = require('hyperdht/lib/messages')

const { nextId } = require('./id')

// Relay-side signer for announces: the client signs, the relay forwards. Zapp fork:
// - hyperdht >= 6.x calls sign(target, token, id, ann, keyPair) with
//   ann = { peer: { publicKey, relayAddresses }, refresh }. Upstream destructured
//   `{ peer: relayAddresses }`, so every non-custodial announce failed to encode
//   ("uint must be positive") and relayed servers could not be found;
// - the relay verifies each signature against the announced key before using it, so a
//   client cannot hold a listener or announce for a key it does not own;
// - a client that does not answer in time fails the announce instead of hanging it.
class SigneeProxy {
  constructor (node, protocol, target, signee, publicKey) {
    this._node = node
    this._protocol = protocol
    this._target = target
    this._signee = signee
    this._publicKey = publicKey

    this._signAnnounce = sign.bind(this, 'signAnnounce', NS.ANNOUNCE)
    this._signUnannounce = sign.bind(this, 'signUnannounce', NS.UNANNOUNCE)
  }

  // Proof of possession: the client signs a random challenge in the announce format, for its
  // own target. A random token and node id match no real DHT node's, so the signature cannot
  // be used to announce anywhere; the relay can already ask for real ones.
  prove () {
    const ann = { peer: { publicKey: this._publicKey, relayAddresses: [] }, refresh: null }
    return this._signAnnounce(this._target, random32(), random32(), ann)
  }
}

module.exports = {
  SigneeProxy
}

function sign (message, ns, target, token, peerId, ann) {
  // The client signs (target, id, token, peer). hyperdht appends `refresh` to the signed
  // batch; it is always null for announces made through Server.listen and DHT.announce.
  if (this._node.closed) return Promise.reject(new Error('Relay client closed'))
  if (ann.refresh) return Promise.reject(new Error('Announce refresh tokens are not supported by the relay'))
  if (!ann.peer || !b4a.equals(ann.peer.publicKey, this._publicKey)) return Promise.reject(new Error('Announce key mismatch'))

  const relayAddresses = ann.peer.relayAddresses || []
  const id = nextId()
  const signatures = this._node._signatures
  const publicKey = this._publicKey

  this._protocol[message].send({
    id,
    signee: this._signee,
    token,
    peerId,
    relayAddresses
  })

  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => done(new Error('Signature timed out')), this._node._limits.handshakeTimeout)

    const done = (err, signature) => {
      clearTimeout(timer)
      signatures.delete(id)
      if (err) reject(err)
      else resolve(signature)
    }

    signatures.set(id, {
      resolve: (signature) => {
        const signable = annSignable(target, token, peerId, ann, ns)
        if (!signature || signature.byteLength !== 64 || !sodium.crypto_sign_verify_detached(signature, signable, publicKey)) {
          return done(new Error('Invalid announce signature'))
        }
        done(null, signature)
      },
      reject: (err) => done(err)
    })
  })
}

function random32 () {
  const b = b4a.allocUnsafe(32)
  sodium.randombytes_buf(b)
  return b
}

// Same bytes as hyperdht/lib/persistent.js annSignable (not exported there).
function annSignable (target, token, id, ann, ns) {
  const signable = b4a.allocUnsafe(32 + 32)
  const hash = signable.subarray(32)

  signable.set(ns, 0)

  sodium.crypto_generichash_batch(hash, [
    target,
    id,
    token,
    c.encode(m.peer, ann.peer),
    ann.refresh || b4a.alloc(0)
  ])

  return signable
}
