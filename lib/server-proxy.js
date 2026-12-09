const { HandshakeProxy } = require('./handshake-proxy')
const { SigneeProxy } = require('./signee-proxy')
const { StreamProxy } = require('./stream-proxy')

const crypto = require('./crypto')
const { nextId } = require('./id')

// A HyperDHT server listening on the relay for one client key. Non-custodial only: the
// Noise handshake and announce signatures are done by the client.
class ServerProxy {
  constructor (node, protocol, alias, remoteAlias, keyPair) {
    this._node = node
    this._protocol = protocol
    this._alias = alias
    this._remoteAlias = remoteAlias
    this._keyPair = { publicKey: keyPair.publicKey, secretKey: null }
    this._closed = false

    this._signee = new SigneeProxy(
      node,
      protocol,
      crypto.hash(keyPair.publicKey),
      remoteAlias,
      keyPair.publicKey
    )

    this._server = node._dht.createServer({
      firewall: null,
      createHandshake: createHandshake.bind(this),
      createSecretStream: createSecretStream.bind(this)
    })

    this._onServerClose = onServerClose.bind(this)
    this._onServerListening = onServerListening.bind(this)
    this._onServerConnection = onServerConnection.bind(this)

    this._server
      .once('close', this._onServerClose)
      .once('listening', this._onServerListening)
      .on('connection', this._onServerConnection)

    // The client first proves it holds the key: hyperdht's listen() succeeds even when every
    // announce signature fails (Announcer._update uses allSettled), so without this check any
    // client could hold any public key on the relay, and the owner's own listen then failed
    // with KEYPAIR_ALREADY_USED. Listening also fails when this key already listens here;
    // upstream let that rejection escape and kill the relay. Either way only this listen
    // fails, and the client is told.
    this._signee.prove()
      .then(() => {
        if (this._closed) return
        return this._server.listen(this._keyPair, {
          signAnnounce: this._signee._signAnnounce,
          signUnannounce: this._signee._signUnannounce
        })
      })
      .catch(() => this._close())
  }

  _close () {
    if (this._closed) return
    this._closed = true
    this._server.close().catch(noop).then(() => this._onServerClose())
  }
}

module.exports = {
  ServerProxy
}

function onServerClose () {
  this._closed = true

  this._server
    .off('close', this._onServerClose)
    .off('listening', this._onServerListening)
    .off('connection', this._onServerConnection)

  if (this._node._servers.get(this._remoteAlias) !== this) return

  this._node._servers.delete(this._remoteAlias)
  if (!this._node.closed) this._protocol.closed.send({ alias: this._remoteAlias })
}

function onServerListening () {
  const address = this._server.address()

  this._protocol.listening.send({
    alias: this._alias,
    remoteAlias: this._remoteAlias,
    host: address.host,
    port: address.port
  })
}

function onServerConnection (stream) {
  const node = this._node
  const alias = nextId()

  if (node.closed || !node._addStream()) {
    stream.on('error', noop)
    stream.destroy(new Error('RELAY_LIMIT: too many streams'))
    return
  }

  node._connecting.set(alias, stream)

  let notified = false
  let remoteEnded = false

  // The client keys incoming streams by this relay alias from the start, so the destroy
  // is always "paired". Upstream sent { alias } without `paired`, which the codec cannot
  // encode ("uint must be positive"), and that throw killed the relay process.
  const notify = (error) => {
    if (notified || node.closed) return
    notified = true
    this._protocol.destroy.send({ paired: true, alias, error })
  }

  const onError = (err) => notify(err.message || 'Stream error')

  const onClose = () => {
    stream
      .off('end', onEnd)
      .off('data', onData)

    node._connecting.delete(alias)
    node._removeStream()
    if (!remoteEnded) notify(null)
  }

  const onEnd = () => {
    remoteEnded = true
    if (!node.closed) this._protocol.end.send({ alias })
  }

  const onData = (data) => {
    if (!node.closed) node._sendData(alias, data, stream)
  }

  stream
    .on('error', onError)
    .once('close', onClose)
    .once('end', onEnd)
    .on('data', onData)

  this._protocol.connection.send({
    custodial: false,
    alias,
    serverAlias: this._alias,
    remotePublicKey: stream.remotePublicKey,
    handshakeHash: stream.handshakeHash,
    handshakeId: stream.handshakeId
  })
}

function createHandshake (keyPair, remotePublicKey) {
  const isInitiator = !!remotePublicKey

  const id = nextId()

  const handshake = new HandshakeProxy(
    this._node,
    this._protocol,
    id,
    null,
    this._alias,
    isInitiator,
    keyPair,
    remotePublicKey
  )

  this._node._handshakes.set(id, handshake)

  return handshake
}

function createSecretStream (isInitiator, rawStream, options) {
  return new StreamProxy(
    this._protocol,
    null,
    null,
    isInitiator,
    rawStream,
    options
  )
}

function noop () {}
