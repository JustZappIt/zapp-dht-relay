// Admission for bin.js (Zapp fork): caps clients overall and per client address.
//
// Privacy: addresses are kept in memory only, as a count per address, and are never logged,
// persisted or sent anywhere. An entry is deleted when its last client goes. IPv6 clients
// are counted per /64, because one host usually holds a whole /64.
//
// The client address is the socket's peer. X-Forwarded-For is read only when that peer is a
// configured trusted proxy, and then the rightmost hop that is not a trusted proxy is used:
// hops further left were written by the client and can say anything.

const net = require('net')

const CLOSE_TRY_AGAIN = 1013

class Gate {
  constructor ({ maxClients = 200, maxClientsPerIp = 8, trustedProxies = [] } = {}) {
    for (const [k, v] of Object.entries({ maxClients, maxClientsPerIp })) {
      if (!(Number.isInteger(v) && v > 0)) throw new TypeError(k + ' must be a positive integer')
    }

    this.maxClients = maxClients
    this.maxClientsPerIp = maxClientsPerIp
    this.clients = 0
    this.refused = 0

    this._trusted = new Set()
    for (const p of trustedProxies) {
      const ip = normalize(p)
      if (!ip) throw new TypeError('trusted proxy must be an IP address')
      this._trusted.add(ip)
    }

    this._perAddress = new Map()
  }

  // Number of distinct client addresses (or IPv6 /64s) with a client connected.
  get addresses () {
    return this._perAddress.size
  }

  clientAddress (req) {
    const peer = normalize(req.socket && req.socket.remoteAddress)
    if (peer === null || !this._trusted.has(peer)) return peer

    const header = req.headers && req.headers['x-forwarded-for']
    if (typeof header !== 'string' || header.trim() === '') return peer

    const hops = header.split(',')
    for (let i = hops.length - 1; i >= 0; i--) {
      const hop = normalize(hops[i])
      // A hop that is not an address means the proxy chain is not appending one: count the
      // client as the proxy (fails closed) rather than trust anything to its left.
      if (hop === null) return peer
      if (!this._trusted.has(hop)) return hop
    }

    return normalize(hops[0]) || peer
  }

  // Returns { release } for an admitted client, or { code, reason } for a refused one. The
  // caller must call release() exactly when that client goes (it is safe to call twice).
  admit (req) {
    if (this.clients >= this.maxClients) return this._refuse('Relay full')

    const address = this.clientAddress(req)
    const key = address === null ? 'unknown' : addressKey(address)
    const n = this._perAddress.get(key) || 0

    if (n >= this.maxClientsPerIp) return this._refuse('Too many connections from this address')

    this._perAddress.set(key, n + 1)
    this.clients++

    let released = false

    const release = () => {
      if (released) return
      released = true
      this.clients--
      const left = this._perAddress.get(key) - 1
      if (left > 0) this._perAddress.set(key, left)
      else this._perAddress.delete(key)
    }

    return { release }
  }

  _refuse (reason) {
    this.refused++
    return { code: CLOSE_TRY_AGAIN, reason }
  }
}

function normalize (address) {
  if (typeof address !== 'string') return null
  let a = address.trim()

  if (a.startsWith('[')) {
    const end = a.indexOf(']')
    if (end === -1) return null
    a = a.slice(1, end) // "[v6]" or "[v6]:port"
  } else if (/^\d+\.\d+\.\d+\.\d+:\d+$/.test(a)) {
    a = a.slice(0, a.lastIndexOf(':')) // "v4:port"
  }

  const zone = a.indexOf('%')
  if (zone !== -1) a = a.slice(0, zone)

  a = a.toLowerCase()
  if (a.startsWith('::ffff:') && net.isIPv4(a.slice(7))) a = a.slice(7)

  return net.isIP(a) ? a : null
}

function addressKey (ip) {
  return net.isIPv4(ip) ? ip : ipv6Prefix64(ip)
}

function ipv6Prefix64 (ip) {
  const groups = (s) => (s === '' ? [] : s.split(':'))
  const width = (parts) => parts.reduce((n, p) => n + (p.includes('.') ? 2 : 1), 0)

  let all
  const gap = ip.indexOf('::')
  if (gap === -1) {
    all = groups(ip)
  } else {
    const head = groups(ip.slice(0, gap))
    const tail = groups(ip.slice(gap + 2))
    all = [...head, ...new Array(8 - width(head) - width(tail)).fill('0'), ...tail]
  }

  return all.slice(0, 4).map((g) => parseInt(g, 16).toString(16)).join(':') + '::/64'
}

module.exports = {
  Gate,
  CLOSE_TRY_AGAIN
}
