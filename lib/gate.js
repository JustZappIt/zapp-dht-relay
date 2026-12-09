// Admission for bin.js (Zapp fork): caps clients overall and per client address.
//
// Privacy: addresses are kept in memory only, as a count per address, and are never logged,
// persisted or sent anywhere. An entry is deleted when its last client goes. IPv6 clients
// are counted per /64, because one host usually holds a whole /64.
//
// The client address is the socket's peer. X-Forwarded-For is read only when that peer is a
// configured trusted proxy, and then the rightmost hop that is not a trusted proxy is used:
// hops further left were written by the client and can say anything.
//
// Cap overrides give listed addresses or CIDRs their own cap: Nym IPR exits, which every Nym
// user shares, so a flat cap would lock Nym users out. The override is still counted per
// address (IPv6 per /64), not per CIDR. The list is operator-supplied (parseOverrides).

const net = require('net')

const CLOSE_TRY_AGAIN = 1013
const DEFAULT_OVERRIDE_CAP = 256

class Gate {
  constructor ({ maxClients = 120, maxClientsPerIp = 8, trustedProxies = [], overrides = [] } = {}) {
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
    this._overrides = []
    this.setOverrides(overrides)
  }

  // Replaces the cap overrides ([{ address, prefix, cap }], as parseOverrides returns).
  // Clients already admitted are not affected.
  setOverrides (overrides) {
    const list = []
    for (const o of overrides) {
      const ip = normalize(o.address)
      if (!ip) throw new TypeError('override must be an IP address')
      const bits = net.isIPv4(ip) ? 32 : 128
      const prefix = o.prefix === undefined ? bits : o.prefix
      if (!(Number.isInteger(prefix) && prefix >= 0 && prefix <= bits)) throw new TypeError('override prefix out of range')
      if (!(Number.isInteger(o.cap) && o.cap > 0)) throw new TypeError('override cap must be a positive integer')
      list.push({ bits, prefix, network: mask(toBigInt(ip), bits, prefix), cap: o.cap })
    }
    list.sort((a, b) => b.prefix - a.prefix) // most specific first
    this._overrides = list
  }

  get overrides () {
    return this._overrides.length
  }

  capFor (address) {
    const o = this._overrideFor(address)
    return o === null ? this.maxClientsPerIp : o.cap
  }

  // Whether the address is on the override list (a Nym exit).
  isListed (address) {
    return this._overrideFor(address) !== null
  }

  _overrideFor (address) {
    if (address === null || this._overrides.length === 0) return null
    const bits = net.isIPv4(address) ? 32 : 128
    const n = toBigInt(address)
    for (const o of this._overrides) {
      if (o.bits === bits && mask(n, bits, o.prefix) === o.network) return o
    }
    return null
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

  // Returns { release, listed } for an admitted client, or { code, reason } for a refused one.
  // `listed` says the address is on the override list (bin.js gives it a longer silence
  // window). The caller must call release() exactly when that client goes (safe twice).
  admit (req) {
    if (this.clients >= this.maxClients) return this._refuse('Relay full')

    const address = this.clientAddress(req)
    const key = address === null ? 'unknown' : addressKey(address)
    const n = this._perAddress.get(key) || 0

    const override = this._overrideFor(address)
    if (n >= (override === null ? this.maxClientsPerIp : override.cap)) return this._refuse('Too many connections from this address')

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

    return { release, listed: override !== null }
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
  return net.isIPv4(ip) ? ip : ipv6Groups(ip).slice(0, 4).map((g) => g.toString(16)).join(':') + '::/64'
}

// The 8 16-bit groups of a valid IPv6 address (net.isIPv6), including an embedded IPv4 tail.
function ipv6Groups (ip) {
  const parse = (s) => {
    if (s === '') return []
    const out = []
    for (const p of s.split(':')) {
      if (p.includes('.')) {
        const [a, b, c, d] = p.split('.').map(Number)
        out.push((a << 8) | b, (c << 8) | d)
      } else {
        out.push(parseInt(p, 16))
      }
    }
    return out
  }

  const gap = ip.indexOf('::')
  if (gap === -1) return parse(ip)
  const head = parse(ip.slice(0, gap))
  const tail = parse(ip.slice(gap + 2))
  return [...head, ...new Array(8 - head.length - tail.length).fill(0), ...tail]
}

function toBigInt (ip) {
  if (net.isIPv4(ip)) return ip.split('.').reduce((n, o) => (n << 8n) | BigInt(Number(o)), 0n)
  return ipv6Groups(ip).reduce((n, g) => (n << 16n) | BigInt(g), 0n)
}

function mask (n, bits, prefix) {
  const keep = BigInt(bits - prefix)
  return (n >> keep) << keep
}

// Parses an override file: one entry per line, "<ip or cidr> [cap]", default cap 256; '#'
// starts a comment. Throws on the first bad line, naming only its line number.
function parseOverrides (text, defaultCap = DEFAULT_OVERRIDE_CAP) {
  const out = []
  const lines = text.split(/\r?\n/)
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i].replace(/#.*/, '').trim()
    if (line === '') continue
    const fail = () => { throw new Error('ip-cap-overrides line ' + (i + 1) + ' is not "<ip or cidr> [cap]"') }
    const parts = line.split(/\s+/)
    if (parts.length > 2) fail()
    const [addr, prefixText] = parts[0].split('/')
    const ip = normalize(addr)
    if (!ip) fail()
    let prefix
    if (prefixText !== undefined) {
      if (!/^\d+$/.test(prefixText)) fail()
      prefix = Number(prefixText)
      if (prefix > (net.isIPv4(ip) ? 32 : 128)) fail()
    }
    let cap = defaultCap
    if (parts[1] !== undefined) {
      if (!/^\d+$/.test(parts[1]) || Number(parts[1]) < 1) fail()
      cap = Number(parts[1])
    }
    out.push({ address: ip, prefix, cap })
  }
  return out
}

module.exports = {
  Gate,
  parseOverrides,
  CLOSE_TRY_AGAIN,
  DEFAULT_OVERRIDE_CAP
}
