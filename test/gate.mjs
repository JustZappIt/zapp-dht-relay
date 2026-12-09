// Tests for bin.js admission (lib/gate.js): per-address cap, X-Forwarded-For trust, cleanup.

import test from 'brittle'
import http from 'http'
import { WebSocketServer, WebSocket } from 'ws'

import { Gate, parseOverrides, CLOSE_TRY_AGAIN } from '../lib/gate.js'

const req = (remoteAddress, xff) => ({
  socket: { remoteAddress },
  headers: xff === undefined ? {} : { 'x-forwarded-for': xff }
})

test('per-address cap, and entries are freed with their last client', (t) => {
  const gate = new Gate({ maxClients: 100, maxClientsPerIp: 2 })
  const a1 = gate.admit(req('203.0.113.1'))
  const a2 = gate.admit(req('::ffff:203.0.113.1')) // same address, IPv4-mapped
  const a3 = gate.admit(req('203.0.113.1'))
  t.ok(a1.release && a2.release, 'two clients admitted')
  t.is(a3.code, CLOSE_TRY_AGAIN, 'third refused with a close code')
  t.absent(/203\.0\.113/.test(a3.reason), 'the reason does not carry the address')

  const b = gate.admit(req('203.0.113.2'))
  t.ok(b.release, 'another address is not affected')
  t.is(gate.addresses, 2)

  a1.release()
  a1.release() // twice is harmless
  t.ok(gate.admit(req('203.0.113.1')).release, 'a slot frees when a client goes')
  t.is(gate.clients, 3)
})

test('entries are deleted when the last client goes', (t) => {
  const gate = new Gate({ maxClientsPerIp: 8 })
  const admitted = []
  for (let i = 0; i < 50; i++) admitted.push(gate.admit(req('198.51.100.' + (i % 10))))
  t.is(gate.addresses, 10)
  for (const a of admitted) a.release()
  t.is(gate.addresses, 0, 'no address left in memory')
  t.is(gate.clients, 0)
})

test('IPv6 clients count per /64', (t) => {
  const gate = new Gate({ maxClientsPerIp: 2 })
  t.ok(gate.admit(req('2001:db8:1:2::1')).release)
  t.ok(gate.admit(req('2001:db8:1:2:ffff::9')).release)
  t.is(gate.admit(req('2001:0db8:0001:0002:aaaa:bbbb:cccc:dddd')).code, CLOSE_TRY_AGAIN, 'same /64 refused')
  t.ok(gate.admit(req('2001:db8:1:3::1')).release, 'next /64 admitted')
})

test('total client cap', (t) => {
  const gate = new Gate({ maxClients: 2, maxClientsPerIp: 8 })
  gate.admit(req('192.0.2.1'))
  gate.admit(req('192.0.2.2'))
  const r = gate.admit(req('192.0.2.3'))
  t.is(r.code, CLOSE_TRY_AGAIN)
  t.is(r.reason, 'Relay full')
  t.is(gate.refused, 1)
})

test('X-Forwarded-For from an untrusted peer is ignored', (t) => {
  const gate = new Gate({ maxClientsPerIp: 1, trustedProxies: ['127.0.0.1'] })
  t.is(gate.clientAddress(req('203.0.113.7', '198.51.100.1')), '203.0.113.7')
  t.ok(gate.admit(req('203.0.113.7', '198.51.100.1')).release)
  t.is(gate.admit(req('203.0.113.7', '198.51.100.2')).code, CLOSE_TRY_AGAIN, 'a new forged header does not buy a new slot')
})

test('X-Forwarded-For from a trusted proxy: rightmost untrusted hop', (t) => {
  const gate = new Gate({ maxClientsPerIp: 1, trustedProxies: ['127.0.0.1', '::1', '10.0.0.2'] })
  // The client wrote the first hop itself; the proxy appended the real one.
  t.is(gate.clientAddress(req('127.0.0.1', '198.51.100.1, 203.0.113.9')), '203.0.113.9')
  t.is(gate.clientAddress(req('::1', '203.0.113.9, 10.0.0.2')), '203.0.113.9', 'trusted hops are skipped')
  t.is(gate.clientAddress(req('127.0.0.1')), '127.0.0.1', 'no header: the peer')
  t.is(gate.clientAddress(req('127.0.0.1', 'garbage')), '127.0.0.1', 'a non-address hop fails closed to the peer')
  t.is(gate.clientAddress(req('127.0.0.1', '[2001:db8::1]:443')), '2001:db8::1')

  t.ok(gate.admit(req('127.0.0.1', '198.51.100.1, 203.0.113.9')).release)
  t.is(gate.admit(req('127.0.0.1', '198.51.100.99, 203.0.113.9')).code, CLOSE_TRY_AGAIN, 'spoofed left hops do not buy a new slot')
  t.ok(gate.admit(req('127.0.0.1', '203.0.113.10')).release, 'another client behind the proxy is admitted')
})

test('options are validated', (t) => {
  // try/catch, not t.exception: its internal rejection trips zapp-fork.mjs's escape check.
  const thrown = (fn) => { try { fn() } catch (err) { return err.message } return null }
  t.ok(/positive integer/.test(thrown(() => new Gate({ maxClientsPerIp: 0 }))))
  t.ok(/IP address/.test(thrown(() => new Gate({ trustedProxies: ['not-an-ip'] }))))
})

test('over a WebSocket: refused with a close code, slot freed on close', async (t) => {
  const gate = new Gate({ maxClientsPerIp: 2 })
  const server = http.createServer()
  const wss = new WebSocketServer({ server })
  wss.on('connection', (socket, request) => {
    socket.on('error', () => {})
    const admitted = gate.admit(request)
    if (!admitted.release) return socket.close(admitted.code, admitted.reason)
    socket.on('close', admitted.release)
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const url = 'ws://127.0.0.1:' + server.address().port
  const open = () => new Promise((resolve) => {
    const ws = new WebSocket(url)
    ws.on('error', () => {})
    ws.once('open', () => setTimeout(() => resolve(ws), 50))
  })

  const one = await open()
  const two = await open()
  const three = new WebSocket(url)
  three.on('error', () => {})
  const code = await new Promise((resolve) => three.once('close', (c) => resolve(c)))
  t.is(code, CLOSE_TRY_AGAIN, 'third connection closed with 1013')

  one.close()
  two.close()
  await new Promise((resolve) => setTimeout(resolve, 200))
  t.is(gate.addresses, 0, 'entry freed after the last client closed')

  wss.close()
  server.close()
})

test('cap overrides: Nym exits get their own cap, counted per address', (t) => {
  const overrides = parseOverrides([
    '# Nym IPR exits, built from the published exit list',
    '203.0.113.5',
    '198.51.100.0/24 16   # a block with its own cap',
    '198.51.100.7 3',
    '2001:db8:5::/48'
  ].join('\n'))
  const gate = new Gate({ maxClients: 1000, maxClientsPerIp: 2, overrides })

  let n = 0
  while (gate.admit(req('203.0.113.5')).release) n++
  t.is(n, 256, 'a listed exit gets the default override cap of 256')
  t.is(gate.capFor('203.0.113.6'), 2, 'its neighbour does not')
  t.is(gate.capFor('198.51.100.40'), 16, 'CIDR entry')
  t.is(gate.capFor('198.51.100.7'), 3, 'the most specific entry wins')
  t.is(gate.capFor('2001:db8:5:ffff::1'), 256, 'IPv6 CIDR entry')

  // Counted per address, not per CIDR: two addresses in the block each get 16.
  for (let i = 0; i < 16; i++) gate.admit(req('198.51.100.40'))
  t.ok(gate.admit(req('198.51.100.41')).release, 'another address in the block has its own count')
})

test('cap overrides: listed addresses are flagged for the longer silence window', (t) => {
  const gate = new Gate({ maxClientsPerIp: 8, overrides: parseOverrides('203.0.113.5\n2001:db8:5::/48 64') })
  t.is(gate.admit(req('203.0.113.5')).listed, true, 'a listed exit')
  t.is(gate.admit(req('2001:db8:5:1::9')).listed, true, 'an address in a listed IPv6 block')
  t.is(gate.admit(req('203.0.113.6')).listed, false, 'an ordinary client')
  t.ok(gate.isListed('203.0.113.5') && !gate.isListed('198.51.100.1'))
  t.is(new Gate().admit(req('203.0.113.5')).listed, false, 'no list, nobody listed')
})

test('cap overrides: reload replaces the list; bad files are rejected by line number', (t) => {
  const gate = new Gate({ maxClientsPerIp: 1, overrides: parseOverrides('203.0.113.5 2') })
  t.ok(gate.admit(req('203.0.113.5')).release)
  t.ok(gate.admit(req('203.0.113.5')).release)
  gate.setOverrides(parseOverrides('203.0.113.5 3\n'))
  t.ok(gate.admit(req('203.0.113.5')).release, 'the reloaded cap applies to new clients')
  gate.setOverrides([])
  t.is(gate.capFor('203.0.113.5'), 1, 'an empty list removes the override')

  const thrown = (fn) => { try { fn() } catch (err) { return err.message } return null }
  t.is(thrown(() => parseOverrides('203.0.113.5\nnot-an-ip\n')), 'ip-cap-overrides line 2 is not "<ip or cidr> [cap]"')
  t.ok(thrown(() => parseOverrides('203.0.113.0/33')), 'prefix out of range')
  t.ok(thrown(() => parseOverrides('203.0.113.5 0')), 'zero cap')
  t.ok(thrown(() => parseOverrides('203.0.113.5 8 extra')), 'extra field')
  t.alike(parseOverrides('\n# only comments\n'), [], 'empty list')
})
