'use strict'

// One test peer, used unchanged by the native Node side (HyperDHT over UDP) and by the
// browser side (the relay client over a WebSocket). It can join a Hyperswarm topic, listen
// on its key, or dial a key, and runs `exchange` on every connection it gets.

const b4a = require('b4a')
const Hyperswarm = require('hyperswarm')
const { exchange } = require('./exchange')

class Peer {
  constructor (dht, keyPair, label) {
    this.dht = dht
    this.keyPair = keyPair
    this.label = label
    this.hex = b4a.toString(keyPair.publicKey, 'hex')
    this.swarm = null
    this.server = null
    this.events = []
    this.t0 = Date.now()
    this.result = null
    this.connections = 0
    this.closes = 0
    this._refresh = null
    this._conns = new Set()
    this.done = new Promise((resolve) => { this._resolve = resolve })
  }

  log (...a) {
    this.events.push((Date.now() - this.t0) + 'ms ' + a.join(' '))
    if (this.events.length > 400) this.events.shift()
  }

  _handle (conn, how) {
    const remote = conn.remotePublicKey ? b4a.toString(conn.remotePublicKey, 'hex').slice(0, 8) : '?'
    const n = ++this.connections
    this.log('conn#' + n, how, 'remote=' + remote, 'initiator=' + conn.isInitiator)
    this._conns.add(conn)
    // Apps keep an error listener for the life of a connection (Hyperswarm does); without
    // one, streamx throws the error and never emits 'close'.
    conn.on('error', (err) => this.log('conn#' + n, 'error', err && err.message))
    conn.on('close', () => { this.closes++; this._conns.delete(conn); this.log('conn#' + n, 'close') })
    exchange(conn, this.hex, (e, d) => this.log('conn#' + n, e, d || '')).then((r) => {
      this.log('conn#' + n, 'done', r.ms + 'ms')
      if (!this.result) {
        this.result = { ok: true, ms: Date.now() - this.t0, conn: n }
        this._resolve(this.result)
      }
    }, (err) => this.log('conn#' + n, 'failed', err.message))
  }

  async join (topic, { client = true, server = true, refreshMs = 2000 } = {}) {
    this.swarm = new Hyperswarm({ dht: this.dht, keyPair: this.keyPair })
    this.swarm.on('connection', (conn) => this._handle(conn, 'swarm'))
    const opts = { client, server }
    const discovery = this.swarm.join(topic, opts)
    await discovery.flushed()
    this.log('joined')
    // Two peers joining within milliseconds can each look up before the other's announce
    // lands, and Hyperswarm only re-queries on a long timer, so re-query until done.
    const tick = () => {
      if (this.result) return
      discovery.refresh(opts).catch(() => {})
      this._refresh = setTimeout(tick, refreshMs)
    }
    this._refresh = setTimeout(tick, refreshMs)
  }

  async listen () {
    this.server = this.dht.createServer((conn) => this._handle(conn, 'server'))
    await this.server.listen(this.keyPair)
    this.log('listening')
  }

  connect (remotePublicKey) {
    const conn = this.dht.connect(remotePublicKey, { keyPair: this.keyPair })
    this._handle(conn, 'dial')
    return conn
  }

  // Destroys every open connection, as a peer going away does.
  destroyAll () {
    for (const conn of this._conns) {
      conn.on('error', () => {})
      conn.destroy(new Error('peer went away'))
    }
  }

  // Resolves true once every connection this peer saw has closed.
  async waitClosed (timeoutMs) {
    const deadline = Date.now() + timeoutMs
    while (this._conns.size > 0) {
      if (Date.now() > deadline) return false
      await new Promise((resolve) => setTimeout(resolve, 50))
    }
    return true
  }

  status () {
    return { label: this.label, result: this.result, connections: this.connections, closes: this.closes, events: this.events.slice() }
  }

  async close () {
    clearTimeout(this._refresh)
    if (this.swarm) await this.swarm.destroy().catch(() => {})
    if (this.server) await this.server.close().catch(() => {})
  }
}

module.exports = { Peer }
