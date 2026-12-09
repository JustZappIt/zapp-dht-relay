const { Protocol } = require('./lib/protocol')
const { Node } = require('./lib/node')
const { NodeProxy, backlog } = require('./lib/node-proxy')
const { Limits } = require('./lib/limits')

module.exports = Node

// Relays one client's DHT traffic over `stream`. Zapp fork: non-custodial only. A client
// that offers its secret key, or sends no handshake in time, is disconnected. Resolves with
// the NodeProxy, or with null when the client was refused; it never rejects, so callers
// that ignore the promise cannot crash the relay. `opts` sets the per-client limits
// (lib/limits.js).
module.exports.relay = function relay (dht, stream, opts = {}) {
  const limits = new Limits(opts)
  const protocol = new Protocol(stream, { silenceTimeout: limits.silenceTimeout })

  contain(protocol._mux)
  protocol._stream.on('error', noop)

  // Pongs and query results are sent outside the relayed-data path, which is the only place
  // the backlog was capped. A client that stops reading and keeps sending pings grew its
  // WebSocket backlog without limit (about half the bytes it sent). These replies are driven
  // by the client's frames, so the cap is checked on each frame it sends.
  protocol._stream.on('data', () => {
    if (backlog(protocol._stream) > limits.maxQueuedBytes) protocol._stream.destroy(new Error('RELAY_SLOW_CLIENT'))
  })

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
      .alive() // a client the relay hears nothing from for limits.silenceTimeout is dropped
  })
}

// protomux passes decode and handler errors to safety-catch, which rethrows TypeError and
// RangeError (compact-encoding 3 throws RangeError for an oversized varint) on a microtask,
// so one malformed frame from any client, even before its handshake, ended the relay
// process. Here they close that client's stream only.
function contain (mux) {
  mux._safeDestroy = function (err) {
    this._destroying = true
    this.stream.destroy(err)
  }
  mux._safeDestroyBound = mux._safeDestroy.bind(mux)
  mux._warn = noop
  mux._warnBound = noop
}

function noop () {}
