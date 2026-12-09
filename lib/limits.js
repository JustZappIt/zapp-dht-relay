// Per-client limits on the relay (Zapp fork). One relayed client must not be able to use
// more than its share of the relay: streams, listeners, queries and bytes are capped per
// WebSocket connection. Defaults suit one chat client; operators can change them in relay().

const MAX_TIMEOUT = 0x7fffffff

const DEFAULTS = {
  maxStreams: 64, // open or opening connections, both directions
  maxServers: 8, // listening keys
  maxQueries: 32, // concurrent lookups, announces and unannounces
  bytesPerSecond: 1024 * 1024, // per direction, sustained (W0: direct pulls peaked at 420-778 KiB/s)
  burstBytes: 8 * 1024 * 1024, // per direction
  // Held per client in each of four places: data held back by the rate limit, data the client
  // has not read, data its peers sent faster than it reads, data its peers have not read.
  // bin.js sizes max-clients from it (README, "Memory sizing"). Rate, burst and this cap were
  // retuned from W0's traffic numbers (v4 plan, section d).
  maxQueuedBytes: 4 * 1024 * 1024, // 4 s at the default rate (W0)
  opsPerSecond: 32, // connects, listens, lookups, announces and unannounces, sustained
  opsBurst: 128,
  handshakeTimeout: 15000, // Noise and signature round trips to the client
  clientHandshakeTimeout: 10000, // the client's first message on a new transport
  // A client the relay hears nothing from (no frame at all) for this long is dropped. bin.js
  // gives listed addresses (Nym exits) a longer window, --listed-silence-timeout.
  silenceTimeout: 45000
}

class TokenBucket {
  constructor (rate, burst) {
    this.rate = rate
    this.burst = burst
    this.tokens = burst
    this.last = Date.now()
  }

  _refill () {
    const now = Date.now()
    this.tokens = Math.min(this.burst, this.tokens + ((now - this.last) / 1000) * this.rate)
    this.last = now
  }

  // Takes n tokens if they are there. A chunk bigger than the burst passes only when the
  // bucket is full, so one large frame cannot wedge the queue.
  take (n) {
    this._refill()
    if (this.tokens >= n || this.tokens >= this.burst) {
      this.tokens -= n
      return true
    }
    return false
  }

  // Consumes n tokens even into debt; returns ms until the bucket is out of debt.
  consume (n) {
    this._refill()
    this.tokens -= n
    return this.tokens >= 0 ? 0 : Math.ceil((-this.tokens / this.rate) * 1000)
  }

  waitMs (n) {
    this._refill()
    const need = Math.min(n, this.burst) - this.tokens
    return need <= 0 ? 0 : Math.ceil((need / this.rate) * 1000)
  }
}

class Limits {
  constructor (opts = {}) {
    const o = { ...DEFAULTS }
    for (const k of Object.keys(DEFAULTS)) {
      if (opts[k] !== undefined) {
        if (!(typeof opts[k] === 'number' && opts[k] > 0)) throw new TypeError('relay option ' + k + ' must be a positive number')
        // setTimeout fires at once past 2^31 - 1 ms, and the silence check would then re-arm every 1 ms.
        if (k.endsWith('Timeout') && opts[k] > MAX_TIMEOUT) throw new TypeError('relay option ' + k + ' must be at most ' + MAX_TIMEOUT + ' ms')
        o[k] = opts[k]
      }
    }
    Object.assign(this, o)
    this.up = new TokenBucket(o.bytesPerSecond, o.burstBytes)
    this.down = new TokenBucket(o.bytesPerSecond, o.burstBytes)
    this.ops = new TokenBucket(o.opsPerSecond, o.opsBurst)
  }
}

module.exports = {
  Limits,
  TokenBucket,
  DEFAULTS
}
