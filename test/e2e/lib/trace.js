'use strict'

// Logs every relay protocol message on one side (client or relay), with the aliases that
// route it, so a stalled run can be read message by message. Keys and payloads are reduced
// to lengths and short prefixes.

const b4a = require('b4a')

const NAMES = [
  'handshake', 'connect', 'connection', 'connected', 'incoming', 'deny', 'accept',
  'destroy', 'listen', 'listening', 'close', 'closed', 'open', 'end', 'data', 'result',
  'finished', 'lookup', 'announce', 'unannounce', 'signAnnounce', 'signUnannounce',
  'signature', 'noiseSend', 'noiseReceive', 'noiseReply'
]

function summarize (name, m) {
  if (!m || typeof m !== 'object') return ''
  const out = []
  for (const k of ['id', 'alias', 'remoteAlias', 'serverAlias', 'remoteStreamAlias', 'handshakeId', 'signee', 'paired', 'isInitiator', 'custodial', 'error']) {
    if (m[k] !== undefined && m[k] !== null) out.push(k + '=' + m[k])
  }
  if (name === 'data' && Array.isArray(m.data)) out.push('bytes=' + m.data.reduce((n, d) => n + d.byteLength, 0) + '/' + m.data.length)
  if (m.secretKey) out.push('SECRETKEY')
  if (m.remotePublicKey) out.push('rpk=' + b4a.toString(m.remotePublicKey, 'hex').slice(0, 8))
  return out.join(' ')
}

function traceProtocol (protocol, log) {
  for (const name of NAMES) {
    const msg = protocol[name]
    if (!msg) continue
    const recv = msg.onmessage
    msg.onmessage = function (m, session) {
      log('< ' + name + ' ' + summarize(name, m))
      return recv.call(this, m, session)
    }
    const send = msg.send.bind(msg)
    msg.send = function (m) {
      log('> ' + name + ' ' + summarize(name, m))
      return send(m)
    }
  }
}

module.exports = { traceProtocol }
