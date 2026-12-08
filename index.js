const { Protocol } = require('./lib/protocol')
const { Node } = require('./lib/node')
const { NodeProxy } = require('./lib/node-proxy')
const { Limits } = require('./lib/limits')

module.exports = Node

// Relays one client's DHT traffic over `stream`. Zapp fork: non-custodial only. A client
// that offers its secret key, or sends no handshake in time, is disconnected. Resolves with
// the NodeProxy, or with null when the client was refused; it never rejects, so callers
// that ignore the promise cannot crash the relay. `opts` sets the per-client limits
// (lib/limits.js).
module.exports.relay = function relay (dht, stream, opts = {}) {
  const limits = new Limits(opts)
  const protocol = new Protocol(stream)

  protocol._stream.on('error', noop)

  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      protocol.off('handshake', onHandshake)
      protocol._stream.destroy()
      resolve(null)
    }, limits.clientHandshakeTimeout)

    const onClose = () => {
      clearTimeout(timer)
      protocol.off('handshake', onHandshake)
      resolve(null)
    }

    const onHandshake = (message) => {
      clearTimeout(timer)
      protocol._stream.off('close', onClose)

      if (message.custodial || message.secretKey) {
        protocol._stream.destroy()
        return resolve(null)
      }

      resolve(new NodeProxy(dht, protocol, { publicKey: message.publicKey }, { limits }))
    }

    protocol._stream.once('close', onClose)

    protocol
      .once('handshake', onHandshake)
      .heartbeat()
  })
}

function noop () {}
