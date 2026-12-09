'use strict'

// The data check both sides run on every connection, in Node and in the browser.
// Each side, as soon as the connection is emitted, writes HELLO and BULK_FRAMES frames of
// BULK_SIZE bytes, then waits for the remote's HELLO and all of its frames, then sends ACK.
// A connection is "done" once the remote's frames and ACK have both arrived, and its bytes
// match. Writing immediately on 'connection' is what Hypercore replication does too, and is
// the pattern that exposed the stall.

const b4a = require('b4a')

const HELLO = 1
const BULK = 2
const ACK = 3
const BULK_FRAMES = 16
const BULK_SIZE = 16 * 1024

function frame (type, body) {
  const out = b4a.alloc(1 + body.byteLength)
  out[0] = type
  out.set(body, 1)
  return out
}

function bulkBody (i, size = BULK_SIZE) {
  const out = b4a.alloc(size)
  for (let j = 0; j < size; j++) out[j] = (i * 31 + j) & 0xff
  return out
}

// Runs the exchange on one connection. Resolves { ms, remote } when done; rejects on close,
// error or bad data. `onEvent(name, detail)` receives a short event log for failures.
function exchange (conn, myHex, onEvent = () => {}) {
  const t0 = Date.now()
  let gotHello = false
  let frames = 0
  let gotAck = false
  let sentAck = false

  return new Promise((resolve, reject) => {
    let settled = false
    const done = (err, value) => {
      if (settled) return
      settled = true
      conn.off('data', ondata)
      conn.off('close', onclose)
      conn.off('error', onerror)
      if (err) reject(err)
      else resolve(value)
    }

    const maybeAck = () => {
      if (!sentAck && gotHello && frames === BULK_FRAMES) {
        sentAck = true
        conn.write(frame(ACK, b4a.from(myHex)))
      }
      if (sentAck && gotAck) done(null, { ms: Date.now() - t0 })
    }

    const ondata = (data) => {
      // Hyperswarm sends an empty keep-alive on a connection it keeps after a duplicate
      // (sendKeepAlive). Protomux ignores empty frames, and so does this check.
      if (data.byteLength === 0) return
      const type = data[0]
      const body = data.subarray(1)
      if (type === HELLO) {
        gotHello = true
        onEvent('hello', b4a.toString(body).slice(0, 8))
      } else if (type === BULK) {
        const i = frames++
        if (!b4a.equals(body, bulkBody(i))) return done(new Error('bulk frame ' + i + ' corrupted'))
      } else if (type === ACK) {
        gotAck = true
        onEvent('ack')
      } else {
        return done(new Error('unknown frame ' + type))
      }
      maybeAck()
    }
    const onclose = () => done(new Error('closed after hello=' + gotHello + ' frames=' + frames + ' ack=' + gotAck))
    const onerror = (err) => onEvent('error', err && err.message)

    conn.on('data', ondata)
    conn.on('close', onclose)
    conn.on('error', onerror)

    conn.write(frame(HELLO, b4a.from(myHex)))
    for (let i = 0; i < BULK_FRAMES; i++) conn.write(frame(BULK, bulkBody(i)))
  })
}

module.exports = { exchange, BULK_FRAMES, BULK_SIZE }
