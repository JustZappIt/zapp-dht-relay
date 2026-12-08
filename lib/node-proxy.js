const { encode } = require('compact-encoding')
const safetyCatch = require('safety-catch')

const { HandshakeProxy } = require('./handshake-proxy')
const { ServerProxy } = require('./server-proxy')
const { SigneeProxy } = require('./signee-proxy')
const { StreamProxy } = require('./stream-proxy')
const { Limits } = require('./limits')

const { announcers } = require('./codecs')
const { nextId } = require('./id')

// Relay side of one client connection. Zapp fork changes:
// - non-custodial only: any message carrying a secret key closes the client;
// - every handler runs under a guard, so a bad message or a library error closes this
//   client only, never the relay process;
// - close and error on a relayed stream always reach the client (upstream dropped them,
//   which left browsers holding dead connections);
// - per-client caps on streams, listeners, queries and bytes (lib/limits.js).
class NodeProxy {
  constructor (dht, protocol, defaultKeyPair, opts = {}) {
    this._dht = dht
    this._protocol = protocol
    this._defaultKeyPair = { publicKey: defaultKeyPair.publicKey, secretKey: null }
    this._limits = opts.limits || new Limits(opts)

    this._servers = new Map()
    this._queries = new Map()
    this._connecting = new Map()
    this._connections = new Map()
    this._handshakes = new Map()
    this._signatures = new Map()

    this._streams = 0
    this._closed = false
    this._held = [] // client data/end/destroy held back by the rate limit, in order
    this._heldBytes = 0
    this._drainTimer = null

    this._onStreamClose = onStreamClose.bind(this)

    this._protocol._stream
      .once('close', this._onStreamClose)

    this._handlers = {
      connect: onConnect,
      connected: onConnected,
      listen: onListen,
      destroy: onDestroy,
      end: onEnd,
      data: onData,
      lookup: onLookup,
      announce: onAnnounce,
      unannounce: onUnannounce,
      close: onClose,
      signature: onSignature,
      noiseReply: onNoiseReply
    }

    for (const [name, fn] of Object.entries(this._handlers)) {
      const guarded = this._guard(fn)
      this._handlers[name] = guarded
      this._protocol.on(name, guarded)
    }
  }

  get closed () {
    return this._closed
  }

  // Ends this client only. Used for protocol violations, limits and unexpected errors.
  destroy (err) {
    if (this._closed) return
    this._closed = true
    if (err) safetyCatch(err)
    this._protocol._stream.destroy()
  }

  _guard (fn) {
    const self = this
    return function guarded (message) {
      if (self._closed) return
      try {
        fn.call(self, message)
      } catch (err) {
        self.destroy(err)
      }
    }
  }

  _ordered (fn, message, bytes) {
    // Client data obeys the per-client byte rate. Data, end and destroy for a stream stay in
    // order, so once anything is held back, everything after it is held back too.
    if (this._held.length === 0 && this._limits.up.take(bytes)) return fn.call(this, message)
    this._held.push([fn, message, bytes])
    this._heldBytes += bytes
    if (this._heldBytes > this._limits.maxQueuedBytes) return this.destroy(new Error('RELAY_RATE_LIMIT'))
    this._scheduleDrain()
  }

  _scheduleDrain () {
    if (this._drainTimer || this._held.length === 0) return
    const wait = this._limits.up.waitMs(this._held[0][2])
    this._drainTimer = setTimeout(() => {
      this._drainTimer = null
      while (!this._closed && this._held.length > 0 && this._limits.up.take(this._held[0][2])) {
        const [fn, message, bytes] = this._held.shift()
        this._heldBytes -= bytes
        try {
          fn.call(this, message)
        } catch (err) {
          return this.destroy(err)
        }
      }
      this._scheduleDrain()
    }, Math.max(wait, 5))
  }

  // Relay -> client bytes. Pauses the source stream while this client is over its rate.
  _sendData (alias, data, source) {
    this._protocol.data.send({ alias, data: [data] })
    const wait = this._limits.down.consume(data.byteLength)
    if (wait > 0 && !source._relayThrottled) {
      source._relayThrottled = true
      source.pause()
      setTimeout(() => {
        source._relayThrottled = false
        if (!source.destroying) source.resume()
      }, wait)
    }
  }

  _addStream () {
    if (this._streams >= this._limits.maxStreams) return false
    this._streams++
    return true
  }

  _removeStream () {
    this._streams--
  }
}

module.exports = {
  NodeProxy
}

function noCustody (message) {
  if (message.custodial || message.secretKey) throw new Error('RELAY_CUSTODIAL_REFUSED')
}

function onStreamClose () {
  this._closed = true
  clearTimeout(this._drainTimer)
  this._held = []

  for (const [name, fn] of Object.entries(this._handlers)) this._protocol.off(name, fn)

  for (const connection of this._connections.values()) connection.destroy()
  for (const connection of this._connecting.values()) connection.destroy()
  for (const server of this._servers.values()) server._close()
  for (const query of this._queries.values()) query.destroy()
  for (const handshake of this._handshakes.values()) handshake._fail(new Error('Relay client closed'))
  for (const signature of this._signatures.values()) signature.reject(new Error('Relay client closed'))
}

function onConnect (message) {
  noCustody(message)

  const remoteAlias = message.alias
  const alias = nextId()

  if (this._connections.has(remoteAlias)) throw new Error('Duplicate stream alias')

  if (!this._addStream()) {
    this._protocol.destroy.send({ paired: false, remoteAlias, error: 'RELAY_LIMIT: too many streams' })
    return
  }

  const stream = this._dht.connect(message.remotePublicKey, {
    keyPair: { publicKey: message.publicKey, secretKey: null },
    createHandshake: createHandshake.bind(this, remoteAlias),
    createSecretStream: createSecretStream.bind(this, alias, remoteAlias)
  })

  this._connections.set(remoteAlias, stream)

  let paired = false
  let notified = false
  let remoteEnded = false

  const notify = (error) => {
    if (notified || this._closed) return
    notified = true
    this._protocol.destroy.send({ paired, alias, remoteAlias, error })
  }

  const onError = (err) => notify(err.message || 'Stream error')

  const onClose = () => {
    stream
      .off('open', onOpen)
      .off('end', onEnd)
      .off('data', onData)

    this._connections.delete(remoteAlias)
    this._removeStream()
    // A close the remote did not end gracefully (destroyed, reset, timed out) still has to
    // reach the client, or it keeps a dead stream. After a graceful end the client closes on
    // its own once it has read everything; a destroy here could drop that last data.
    if (!remoteEnded) notify(null)
  }

  const onOpen = () => {
    paired = true

    this._protocol.open.send({
      custodial: false,
      alias,
      remoteAlias,
      handshakeHash: stream.handshakeHash,
      handshakeId: stream.handshakeId
    })
  }

  const onEnd = () => {
    remoteEnded = true
    if (!this._closed) this._protocol.end.send({ alias })
  }

  const onData = (data) => {
    if (!this._closed) this._sendData(alias, data, stream)
  }

  stream
    .on('error', onError)
    .once('close', onClose)
    .once('open', onOpen)
    .once('end', onEnd)
    .on('data', onData)
}

function onConnected (message) {
  const stream = this._connecting.get(message.remoteAlias)

  if (stream) {
    if (this._connections.has(message.alias)) throw new Error('Duplicate stream alias')

    this._connecting.delete(message.remoteAlias)
    this._connections.set(message.alias, stream)

    const onClose = () => {
      if (this._connections.get(message.alias) === stream) this._connections.delete(message.alias)
    }

    stream
      .once('close', onClose)
  }
}

function onListen (message) {
  noCustody(message)

  const remoteAlias = message.alias

  if (this._servers.has(remoteAlias)) throw new Error('Duplicate server alias')

  if (this._servers.size >= this._limits.maxServers) {
    this._protocol.closed.send({ alias: remoteAlias })
    return
  }

  const alias = nextId()

  const server = new ServerProxy(this, this._protocol, alias, remoteAlias, message)

  this._servers.set(remoteAlias, server)
}

function onDestroy (message) {
  this._ordered(destroyStream, message, 0)
}

function destroyStream (message) {
  const stream = this._connections.get(message.alias)

  if (stream) {
    stream.destroy(message.error ? new Error(message.error) : undefined)
  }
}

function onEnd (message) {
  this._ordered(endStream, message, 0)
}

function endStream (message) {
  const stream = this._connections.get(message.alias)

  if (stream) stream.end()
}

function onData (message) {
  let bytes = 0
  for (const chunk of message.data) bytes += chunk.byteLength
  this._ordered(writeStream, message, bytes)
}

function writeStream (message) {
  const stream = this._connections.get(message.alias)

  if (stream) {
    for (const chunk of message.data) stream.write(chunk)
  }
}

function onQuery (message, query, encoding) {
  if (this._queries.has(message.id)) {
    query.destroy()
    throw new Error('Duplicate query id')
  }

  this._queries.set(message.id, query)

  const onError = (err) => {
    safetyCatch(err)
  }

  const onClose = () => {
    query
      .off('data', onData)

    this._queries.delete(message.id)
    if (!this._closed) this._protocol.finished.send({ id: message.id })
  }

  const onData = (data) => {
    if (this._closed) return
    let encoded
    try {
      encoded = encode(encoding, data)
    } catch (err) {
      return safetyCatch(err) // a reply this codec cannot carry is skipped, not fatal
    }
    this._protocol.result.send({ id: message.id, data: encoded })
  }

  query
    .on('error', onError)
    .once('close', onClose)
    .on('data', onData)
}

function queryLimit (message) {
  if (this._queries.size < this._limits.maxQueries) return true
  this._protocol.finished.send({ id: message.id })
  return false
}

function onLookup (message) {
  if (!queryLimit.call(this, message)) return

  onQuery.call(this,
    message,
    this._dht.lookup(message.topic),
    announcers
  )
}

function onAnnounce (message) {
  noCustody(message)
  if (!queryLimit.call(this, message)) return

  const signee = new SigneeProxy(
    this,
    this._protocol,
    message.topic,
    message.id,
    message.publicKey
  )

  onQuery.call(this,
    message,
    this._dht.announce(message.topic, {
      publicKey: message.publicKey,
      secretKey: null
    }, [], {
      signAnnounce: signee._signAnnounce,
      signUnannounce: signee._signUnannounce
    }),
    announcers
  )
}

function onUnannounce (message) {
  noCustody(message)
  if (!queryLimit.call(this, message)) return

  const signee = new SigneeProxy(
    this,
    this._protocol,
    message.topic,
    message.id,
    message.publicKey
  )

  onQuery.call(this,
    message,
    this._dht.lookupAndUnannounce(message.topic, {
      publicKey: message.publicKey,
      secretKey: null
    }, {
      signAnnounce: signee._signAnnounce,
      signUnannounce: signee._signUnannounce
    }),
    announcers
  )
}

function onClose (message) {
  const server = this._servers.get(message.alias)

  if (server) server._close()
}

function onSignature (message) {
  const signature = this._signatures.get(message.id)

  if (signature) signature.resolve(message.signature)
}

function onNoiseReply (message) {
  const handshake = this._handshakes.get(message.id)

  if (handshake) handshake._onNoiseReply(message)
}

function createHandshake (remoteStreamAlias, keyPair, remotePublicKey) {
  const isInitiator = !!remotePublicKey

  const id = nextId()

  const handshake = new HandshakeProxy(
    this,
    this._protocol,
    id,
    remoteStreamAlias,
    null,
    isInitiator,
    keyPair,
    remotePublicKey
  )

  this._handshakes.set(id, handshake)

  return handshake
}

function createSecretStream (alias, remoteAlias, isInitiator, rawStream, options) {
  return new StreamProxy(
    this._protocol,
    alias,
    remoteAlias,
    isInitiator,
    rawStream,
    options
  )
}
