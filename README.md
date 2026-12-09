# Hyperswarm Relay (Zapp fork)

This is Zapp's fork of [`@hyperswarm/dht-relay`](https://github.com/holepunchto/hyperswarm-dht-relay) 0.4.3, which lets browsers use the Hyperswarm DHT over a WebSocket. Upstream's ISC licence and notices are kept (see `LICENSE`). Upstream calls itself experimental; this fork exists so Zapp's web app can run on it, and is tested for that.

## What the fork changes

- **The stall (R1).** Relayed connections that finished the Noise handshake and then carried no data had two causes:
  1. HyperDHT 6.33 itself, when the relay's node is firewalled. A freshly started firewalled server can abort its holepunch (NAT analysis "unstable") after the client has already won the LAN shortcut, which destroys the raw stream the client is writing into. Fixed upstream in hyperdht 6.35.1 (`lanPending`); this fork pins **hyperdht 6.36.0**. Run the relay on a host with a public address anyway: then no relayed connection needs a holepunch.
  2. This library dropped close and error signals on relayed streams. An error on an incoming stream crashed the relay (`destroy` sent without `paired`: "uint must be positive"), and a close without an error was never sent at all, so browsers kept dead connections. Both directions now always reach the other side.
- **Announce signing** works with current hyperdht (`sign(target, token, id, ann, keyPair)`), and the relay **verifies** every signature a client returns against the announced key. Before it listens on a key, the relay has the client sign a random challenge for it: hyperdht's `listen()` succeeds even when every announce signature fails, so otherwise anyone could hold anyone's key on the relay.
- **Non-custodial only.** The client never sends its secret key; `custodial: true` throws, and the relay disconnects any client that offers a secret key.
- **Error isolation.** Every relay-side handler runs under a guard: a bad message or a library error closes that one client, never the relay. Client-driven errors never reach `safety-catch` (it rethrows TypeError and RangeError, which ends the process), including protomux's decode errors for malformed frames. A key that already listens (`KEYPAIR_ALREADY_USED`) makes only the second `listen()` fail, with `RELAY_LISTEN_REFUSED`. Replies hyperdht sends without a token no longer crash the relay.
- **Limits per client** (`relay(dht, stream, opts)`, defaults in `lib/limits.js`): streams 64, listeners 8, concurrent queries 32, 32 opens per second (connect, listen, lookup, announce, unannounce; burst 128), 1 MiB/s each way with an 8 MiB burst, 15 s for Noise and signature round trips. At most 4 MiB (`max-queued-bytes`) is held for a client in each place memory can pile up: its data held back by the rate limit, data the client is not reading off its WebSocket, the relay's own replies such as pongs included (relayed streams are paused past a quarter of that; the cap is checked on every frame the client sends), data its peers send faster than it reads (UDX has no receive window, so a paused stream still buffers; the stream is closed), and its data its peers are not reading (the stream is closed). A client the relay hears nothing from for 45 s (`silenceTimeout`, `--silence-timeout`) is dropped (see "Liveness"). `bin.js` adds a client cap and logs aggregate counts only, never IP addresses.
- **Liveness.** Both ends drop the transport after 45 s with nothing received, but any frame now counts, not only ping and pong, and the client pings too (every 15 s). Upstream counted only pings and pongs. Over Nym (about 15 KiB/s) a 64 KiB Hypercore pull puts about 3 MiB in flight past the relay, so a ping waited minutes behind data and both ends closed a working transport at 45 s, with no error to the app (W0 re-run). A peer that sends nothing at all is still dropped at 45 s (`test/liveness.mjs`). Clients from an `--ip-cap-overrides` address (Nym exits) get a longer window on the relay side, `--listed-silence-timeout` (120 s by default): over Nym the client's upstream paused for about a minute under load (W0 re-run 2), while ordinary clients are still dropped after 45 s. The client's own window stays 45 s. A dropped client's `bin.js` slot is freed when its WebSocket closes: for a peer that never answers the close, that is up to 30 s later (ws's close timeout), so a dead slot lasts up to 75 s, or 150 s from a listed address.
- **Per-address cap** (`bin.js`, `lib/gate.js`): at most `--max-clients-per-ip` clients (default 8) per client address, IPv6 counted per /64; more are closed with code 1013. Listed addresses can have their own cap (see "Nym exits" below). The address is the socket's peer; `X-Forwarded-For` is read only when that peer is listed in `--trusted-proxy` (comma-separated IPs, e.g. `127.0.0.1,::1` for Caddy on the same host), and then the rightmost hop that is not a trusted proxy counts. Addresses live in memory only, as counts, are never logged or persisted, and are deleted when their last client goes.
- **Memory sizing.** One client can hold up to `max-queued-bytes` in each of four places (its data held back by the rate limit, data it has not read off its WebSocket, data its peers sent faster than it reads, data its peers have not read), plus one WebSocket frame being received. So client buffers need about `max-clients × (4 × max-queued-bytes + max-frame-bytes)`. With the defaults retuned from W0 (1 MiB/s, 8 MiB burst, 4 MiB per buffer, 1 MiB frames, 45 s ping drop): `4 × 4 MiB + 1 MiB = 17 MiB` per client, and `2048 MiB / 17 MiB ≈ 120`, so `--max-clients` defaults to 120 (`120 × 17 MiB = 2040 MiB`), the ~2 GB given to client buffers on a 4 GB host (Hetzner CX23); the rest is for the process, HyperDHT and per-connection overhead. A client message larger than `max-frame-bytes` closes that client. Peers sending more than `max-queued-bytes` beyond what a slow client has read get that stream closed with `RELAY_LIMIT` (UDX has no receive window, so the relay cannot slow them down).
- **Leaks**: handshakes and signature requests are forgotten when they end or time out.

Known limit, not fixed here: when two of HyperDHT's parallel connect attempts start within one browser round trip, the second goes out without a Noise message and fails locally (HyperDHT assumes the handshake is synchronous). The first attempt is unaffected; the connection only fails if that first route fails too.

## Tests

- `npm test`: lint and unit tests, including `test/zapp-fork.mjs` for the changes above.
- `node test/e2e/build.js && node test/e2e/run.js --runs 50`: real browsers (Playwright Chromium, Firefox, WebKit) against a native Node peer through a local relay and HyperDHT testnet. Scenarios are listed at the top of `test/e2e/run.js`. `E2E_RELAY_FIREWALLED=1` gives the relay a firewalled node, as in the spike; `E2E_DEBUG=1` adds HyperDHT connect and holepunch diagnostics to the trace that failing runs write to `test/e2e/out`.
- CI (`.github/workflows/e2e.yml`) runs 50 runs per engine; every run must be clean.

## Nym exits

Every user on the opt-in Nym route reaches the relay from one of a few shared Nym IPR exit addresses, so the flat per-address cap would lock them out. Give those addresses their own cap with `--ip-cap-overrides <file>`:

```
# <ip or cidr> [cap]   (cap defaults to 256; '#' starts a comment)
203.0.113.5
2001:db8:5::/48
198.51.100.0/24 64
```

Listed addresses also get the longer silence window, `--listed-silence-timeout` (ms, default 120000), instead of `--silence-timeout` (ms, default 45000). The most specific entry wins, and an override is still counted per address (IPv6 per /64), not per CIDR. Clients already connected keep their slots, and their silence window, when the list changes. `--max-clients` still applies to everyone, so one exit can take at most that many.

The relay never fetches the list. The operator builds it from Nym's published exit set: take the IP addresses of the nodes that currently declare the exit (IP packet router) role in the Nym API's node directory (the exact endpoint is UNVERIFIED; check Nym's docs), write one per line, and replace the file atomically (write a temporary file, then `mv`). Then send `SIGHUP` (`systemctl kill -s HUP <unit>` or `kill -HUP <pid>`): the relay reloads the file, logs only the number of entries, and keeps the previous list if the new one has a bad line (the log names the line number). Refresh it daily, for example from a timer.

## Deployment

Run `bin.js` behind TLS (`--cert`, `--key`, or a TLS proxy) on a host with a public IPv4 address and its UDP port open, so the HyperDHT node is not firewalled; `bin.js` warns after 30 s if it is.

---

## Upstream README

> :test_tube: This project is still experimental. **Do not use it in production**.

Relaying the Hyperswarm DHT over framed streams to bring decentralized networking to everyone.

## Installation

```sh
npm install @hyperswarm/dht-relay
```

## Usage

On the relaying side:

```js
import DHT from 'hyperdht'
import { relay } from '@hyperswarm/dht-relay'

relay(new DHT(), stream)
```

On the relayed side:

```js
import DHT from '@hyperswarm/dht-relay'

const dht = new DHT(stream)
```

From here, the API matches that of the Hyperswarm DHT: <https://github.com/holepunchto/hyperdht#api>

### Transports

As a convenience, we provide stream wrappers for common transport protocols. These may or may not be appropriate for your particular use case and so your mileage may vary.

<details>
<summary>TCP</summary>

The TCP wrapper is a re-export of <https://github.com/holepunchto/hyperswarm-secret-stream> which adds both framing and encryption.

On the relaying side:

```js
import net from 'net'

import DHT from 'hyperdht'
import { relay } from '@hyperswarm/dht-relay'
import Stream from '@hyperswarm/dht-relay/tcp'

const dht = new DHT()
const server = net.createServer().listen(8080)

server.on('connection', (socket) => {
  relay(dht, new Stream(false, socket))
})
```

On the relayed side:

```js
import net from 'net'

import DHT from '@hyperswarm/dht-relay'
import Stream from '@hyperswarm/dht-relay/tcp'

const socket = net.connect(8080)
const dht = new DHT(new Stream(true, socket))
```
</details>

<details>
<summary>WebSocket</summary>

The WebSocket wrapper is a simple `Duplex` stream that only adapts the interface of the WebSocket as the WebSocket API already provides its own framing and encryption.

On the relaying side:

```js
import { WebSocketServer } from 'ws'

import DHT from 'hyperdht'
import { relay } from '@hyperswarm/dht-relay'
import Stream from '@hyperswarm/dht-relay/ws'

const dht = new DHT()
const server = new WebSocketServer({ port: 8080 })

server.on('connection', (socket) => {
  relay(dht, new Stream(false, socket))
})
```

On the relayed side:

```js
import DHT from '@hyperswarm/dht-relay'
import Stream from '@hyperswarm/dht-relay/ws'

const socket = new WebSocket('ws://localhost:8080')
const dht = new DHT(new Stream(true, socket))
```
</details>

### CLI

You can start a DHT relay in the command line:

```sh
npm install -g @hyperswarm/dht-relay
```

Run a DHT relay server:
```sh
dht-relay # [--port 49443] [--host 0.0.0.0] [--cert <path fullchain.pem>] [--key <path privkey.pem>]
```

If running behind a proxy like NGINX then add `--behind-proxy` so logging info is correct.

## Protocol

A reference implementation of the relay protocol can be found in the [`lib/protocol.js`](lib/protocol.js) module. The protocol is versioned and built on top of <https://github.com/mafintosh/protomux>.

### Messages

All types are specified as their corresponding [compact-encoding](https://github.com/compact-encoding) codec.

#### `handshake` (`0`)

1.  `uint8` Flags
    - `custodial`: `1`
2.  `fixed(32)` The public key of the peer
3.  (if `custodial` is set) `fixed(64)` The secret key

#### `ping` (`1`)

_Empty_

#### `pong` (`2`)

_Empty_

#### `connect` (`3`)

1.  `uint8` Flags
    - `custodial`: `1`
2.  `uint32` The alias of the stream
3.  `fixed(32)` The public key of the peer
4.  (if `custodial` is set) `fixed(64)` The secret key
5.  `fixed(32)` The public key of the remote peer

#### `connection` (`4`)

1.  `uint8` Flags
    - `custodial`: `1`
2.  `uint32` The alias of the stream
3.  `uint32` The alias of the server
4.  `fixed(32)` The public key of the remote peer
5.  (if `custodial` is set) `fixed(64)` The Noise handshake hash
6.  (if `custodial` is not set) `uint32` The ID of the Noise handshake session

#### `connected` (`5`)

1.  `uint32` The alias of the stream
2.  `uint32` The remote alias of the stream

#### `incoming` (`6`)

1.  `uint32` The ID of the request
2.  `uint32` The alias of the server
3.  `fixed(32)` The public key of the remote peer
4.  `buffer` The Noise handshake payload

#### `deny` (`7`)

1.  `uint32` The ID of the request

#### `accept` (`8`)

1.  `uint32` The ID of the request

#### `destroy` (`9`)

1.  `uint8` Flags
    - `paired`: `1`
    - `error`: `2`
2.  (if `paired` is set) `uint32` The alias of the stream
2.  (if `paired` is not set) `uint32` The remote alias of the stream
3.  (if `error` is set) `string` The reason the stream was destroyed

#### `listen` (`10`)

1.  `uint8` Flags
    - `custodial`: `1`
2.  `uint32` The alias of the server
3.  `fixed(32)` The public key of the server
4.  (if `custodial` is set) `fixed(64)` The secret key

#### `listening` (`11`)

1.  `uint32` The alias of the server
2.  `uint32` The remote alias of the server
3.  [`ipv4Address`][ipv4address] The address of the server

#### `close` (`12`)

1.  `uint32` The alias of the server

#### `closed` (`13`)

1.  `uint32` The alias of the server

#### `open` (`14`)

1.  `uint8` Flags
    - `custodial`: `1`
2.  `uint32` The alias of the stream
3.  `uint32` The alias of the server
4.  (if `custodial` is set) `fixed(64)` The Noise handshake hash
5.  (if `custodial` is not set) `uint32` The ID of the Noise handshake session

#### `end` (`15`)

1.  `uint32` The alias of the stream

#### `data` (`16`)

1.  `uint32` The alias of the stream
2.  `array(buffer)` The data sent

#### `result` (`17`)

1.  `uint32` The query ID
2.  `buffer` The query specific data

#### `finished` (`18`)

1.  `uint32` The query ID

#### `lookup` (`19`)

1.  `uint32` The query ID
2.  `fixed(32)` The topic to look up

#### `announce` (`20`)

1.  `uint8` Flags
    - `custodial`: `1`
2.  `uint32` The query ID
3.  `fixed(32)` The topic to announce
4.  `fixed(32)` The public key to announce on
5.  (if `custodial` is set) `fixed(64)` The secret key

#### `unannounce` (`21`)

1.  `uint8` Flags
    - `custodial`: `1`
2.  `uint32` The query ID
3.  `fixed(32)` The topic to unannounce
4.  `fixed(32)` The public key that was announced on
5.  (if `custodial` is set) `fixed(64)` The secret key

#### `signAnnounce` (`22`)

1.  `uint32` The ID of the request
2.  `uint32` The alias of the signee
3.  `fixed(32)` The roundtrip token of the peer
4.  `buffer` The ID of the peer
5.  `array(`[`ipv4Address`][ipv4address]`)` The addresses that may relay messages

#### `signUnannounce` (`23`)

1.  `uint32` The ID of the request
2.  `uint32` The alias of the signee
3.  `fixed(32)` The roundtrip token of the peer
4.  `buffer` The ID of the peer
5.  `array(`[`ipv4Address`][ipv4address]`)` The addresses that may relay messages

#### `signature` (`24`)

1.  `uint32` The ID of the request
2.  `buffer` The signature

#### `noiseSend` (`25`)

1.  `uint8` Flags
    - `isInitiator`: `1`
2.  `uint32` The ID of the handshake session
3.  (if `isInitiator` is set) The alias of the remote stream
4.  `buffer` The Noise handshake payload

#### `noiseReceive` (`26`)

1.  `uint8` Flags
    - `isInitiator`: `1`
2.  `uint32` The ID of the handshake session
3.  (if `isInitiator` is not set) The alias of the server
4.  `buffer` The Noise handshake payload

#### `noiseReply` (`27`)

1.  `uint8` Flags
    - `isInitiator`: `1`
    - `complete`: `2`
2.  `uint32` The ID of the handshake session
3.  `buffer` The Noise handshake payload
4.  (if `isInitiator` and `complete` are not set) `fixed(32)` The public key of the remote peer
5.  (if `complete` is set) `fixed(32)` The ID of the remote stream
6.  (if `complete` is set) `fixed(32)` The holepunch secret

## License

ISC

[ipv4address]: https://github.com/compact-encoding/compact-encoding-net#ipv4address
