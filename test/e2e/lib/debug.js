'use strict'

// Diagnosis hooks for E2E_DEBUG=1 runs. They wrap HyperDHT internals to log, per
// connection, what the relay and a native server do during connect and holepunch. This is
// how the R1 stall was traced to HyperDHT's server-side holepunch abort (see README).
// Diagnosis only: never loaded by the relay itself.

function hookRelay (relayDht, debug) {
  const connect = relayDht.connect.bind(relayDht)
  relayDht.connect = (...a) => {
    const s = connect(...a)
    const start = s.start.bind(s)
    s.start = (raw, opts) => {
      debug('relay-out start raw=' + raw.id + ' remote=' + raw.remoteId + ' to ' + raw.remoteHost + ':' + raw.remotePort)
      raw.on('close', () => debug('relay-out raw close'))
      return start(raw, opts)
    }
    s.on('close', () => debug('relay-out stream close'))
    s.on('error', (e) => debug('relay-out stream error ' + e.message))
    return s
  }

  const router = relayDht._router
  const peerHandshake = router.peerHandshake.bind(router)
  router.peerHandshake = async (target, o, address) => {
    debug('relay peerHandshake via ' + address.port + ' noise=' + (o.noise ? o.noise.byteLength : 'NULL'))
    try {
      const r = await peerHandshake(target, o, address)
      debug('relay peerHandshake reply via ' + address.port + ' relayed=' + r.relayed)
      return r
    } catch (e) {
      debug('relay peerHandshake error via ' + address.port + ' ' + e.message)
      throw e
    }
  }
}

function hookServer (srv, debug) {
  const add = srv._addHandshake.bind(srv)
  srv._addHandshake = async (k, noise, clientAddress, info, direct) => {
    const hs = await add(k, noise, clientAddress, info, direct)
    debug('native handshake raw=' + (hs && hs.rawStream && hs.rawStream.id) + ' firewalled=' + srv.dht.firewalled)
    if (hs && hs.rawStream) {
      const raw = hs.rawStream
      raw.on('close', () => debug('native raw close ' + raw.id))
      const destroy = raw.destroy.bind(raw)
      raw.destroy = (e) => {
        debug('native raw destroy by ' + new Error().stack.split('\n').slice(2, 5).map((x) => x.trim().replace(/\(.*node_modules\//, '(')).join(' | '))
        return destroy(e)
      }
    }
    return hs
  }
  const abort = srv._abort.bind(srv)
  srv._abort = (h, ...rest) => {
    debug('native holepunch _abort from ' + new Error().stack.split('\n')[2].trim().replace(/\(.*node_modules\//, '('))
    return abort(h, ...rest)
  }
  const onconnection = srv.onconnection.bind(srv)
  srv.onconnection = (c) => {
    debug('native onconnection')
    return onconnection(c)
  }
}

module.exports = { hookRelay, hookServer }
