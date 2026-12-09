const { noisePayload } = require('hyperdht/lib/messages')
const { encode, decode } = require('compact-encoding')

// Relay-side stand-in for HyperDHT's NoiseWrap: each Noise message is made or read by the
// client, which holds the key. Zapp fork: every round trip has a timeout, a reply can only
// settle the call it answers, and the handshake is forgotten when it ends.
class HandshakeProxy {
  constructor (node, protocol, id, remoteStreamAlias, serverAlias, isInitiator, keyPair, remotePublicKey) {
    this._node = node
    this._protocol = protocol
    this._id = id
    this._remoteStreamAlias = remoteStreamAlias
    this._serverAlias = serverAlias
    this._isInitiator = isInitiator
    this._keyPair = keyPair
    this._remotePublicKey = remotePublicKey

    this._remoteId = null
    this._holepunchSecret = null

    this._onNoiseReply = null
    this._pending = null // { reject, timer } of the call in flight
    this._sent = false
    this._received = false
    this._done = false
  }

  _call (message, send, onReply) {
    if (this._done) return Promise.reject(new Error('Handshake closed'))
    if (this._pending) {
      // HyperDHT can race two connect attempts through one handshake. Natively the second
      // call throws synchronously; do the same instead of overwriting the first reply slot.
      return Promise.reject(new Error('Handshake busy'))
    }

    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => this._fail(new Error('Handshake timed out')), this._node._limits.handshakeTimeout)
      this._pending = { reject, timer }
      this._onNoiseReply = (reply) => {
        clearTimeout(timer)
        this._pending = null
        this._onNoiseReply = null
        onReply.call(this, resolve, reject, reply)
      }
      send(message)
    })
  }

  send (payload) {
    if (this._sent) return Promise.reject(new Error('Handshake already sent'))
    this._sent = true

    return this._call({
      isInitiator: this._isInitiator,
      id: this._id,
      remoteStreamAlias: this._remoteStreamAlias,
      payload: encode(noisePayload, payload)
    }, (m) => this._protocol.noiseSend.send(m), onNoiseSendReply)
  }

  recv (payload) {
    if (this._received) return Promise.reject(new Error('Handshake already received'))
    this._received = true

    return this._call({
      isInitiator: this._isInitiator,
      id: this._id,
      serverAlias: this._serverAlias,
      payload
    }, (m) => this._protocol.noiseReceive.send(m), onNoiseReceiveReply)
  }

  final () {
    this._end()

    return {
      id: this._id,
      isInitiator: this._isInitiator,
      publicKey: this._keyPair.publicKey,
      remoteId: this._remoteId,
      remotePublicKey: this._remotePublicKey,
      holepunchSecret: this._holepunchSecret
    }
  }

  _fail (err) {
    const pending = this._pending
    this._end()
    if (pending) pending.reject(err)
  }

  _end () {
    if (this._pending) clearTimeout(this._pending.timer)
    this._pending = null
    this._onNoiseReply = null
    this._done = true
    if (this._node._handshakes.get(this._id) === this) this._node._handshakes.delete(this._id)
  }
}

module.exports = {
  HandshakeProxy
}

function onNoiseSendReply (resolve, reject, message) {
  if (message.remotePublicKey) {
    this._remotePublicKey = message.remotePublicKey
  }

  if (message.complete) {
    this._remoteId = message.remoteId
    this._holepunchSecret = message.holepunchSecret
  }

  if (!message.payload || message.payload.byteLength === 0) {
    this._end()
    return reject(new Error('Handshake failed'))
  }

  resolve(message.payload)
}

function onNoiseReceiveReply (resolve, reject, message) {
  if (message.remotePublicKey) {
    this._remotePublicKey = message.remotePublicKey
  }

  if (message.complete) {
    this._remoteId = message.remoteId
    this._holepunchSecret = message.holepunchSecret
  }

  if (!message.payload || message.payload.byteLength === 0) {
    this._end()
    return reject(new Error('Handshake denied'))
  }

  let decoded
  try {
    decoded = decode(noisePayload, message.payload)
  } catch (err) {
    this._end()
    return reject(err)
  }

  resolve({ id: message.id, ...decoded })
}
