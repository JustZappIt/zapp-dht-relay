'use strict'
/* global e2e */

// Runs the relayed-connection scenarios in real browsers against a local relay and testnet.
// Every scenario writes immediately on connection, both ways, and needs every byte back.
//
//   node test/e2e/run.js [--runs 50] [--engines chromium,firefox,webkit] [--scenarios a,b]
//                        [--timeout 20000] [--out test/e2e/out]
//
// Scenarios (b = browser through the relay, n = native Node peer on UDP):
//   swarm-bb  two browsers join one Hyperswarm topic (client and server both)
//   swarm-nb  a native peer and a browser join one topic (native first, as in the spike)
//   dial-bn   the browser dials a native server
//   dial-nb   a native peer dials a browser server
//   dial-bb   a browser dials another browser's server
//   close-bn-n / close-bn-b   browser dials native; after the exchange the native (n) or
//             browser (b) side destroys the connection, and the other side must see it close
//   close-nb-n / close-nb-b   the same with the native peer dialling the browser
//   dup-listen  a second browser listens on a key already listening: it is refused, the
//             relay stays up, and the first listener still takes connections
// A run passes when every scenario passes; exit code 1 if any run failed. Failing runs leave
// both sides' event logs and the relay's message trace in --out.

const { spawn } = require('child_process')
const fs = require('fs')
const path = require('path')
const crypto = require('crypto')
const pw = require('playwright')

const args = parseArgs(process.argv.slice(2))
const RUNS = Number(args.runs || 1)
const ENGINES = (args.engines || 'chromium,firefox,webkit').split(',')
const ALL = 'swarm-bb,swarm-nb,dial-bn,dial-nb,dial-bb,close-bn-n,close-bn-b,close-nb-n,close-nb-b,dup-listen'
const SCENARIOS = (args.scenarios || ALL).split(',')
const CLOSE_MS = 3000
const TIMEOUT = Number(args.timeout || 20000)
const OUT = path.resolve(args.out || path.join(__dirname, 'out'))
const HTTP = Number(args.http || 47391)
const WS = Number(args.ws || 47392)
const base = `http://127.0.0.1:${HTTP}/`
const relayUrl = `ws://127.0.0.1:${WS}`

function parseArgs (argv) {
  const out = {}
  for (let i = 0; i < argv.length; i += 2) out[argv[i].replace(/^--/, '')] = argv[i + 1]
  return out
}

const seed = () => crypto.randomBytes(32).toString('hex')

async function api (p, q = {}) {
  const res = await fetch(base + p.replace(/^\//, '') + '?' + new URLSearchParams(q))
  if (!res.ok) throw new Error(p + ': ' + (await res.text()))
  return res.json()
}

function startServer () {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(__dirname, 'server.js'), String(HTTP), String(WS)], { stdio: ['ignore', 'pipe', 'inherit'] })
    const timer = setTimeout(() => reject(new Error('server did not start in 30 s')), 30000)
    child.stdout.on('data', (d) => {
      if (String(d).includes('ready')) { clearTimeout(timer); resolve(child) }
    })
    child.on('exit', (code) => reject(new Error('server exited ' + code)))
  })
}

async function browserPeer (browser, label, seedHex = seed()) {
  const ctx = await browser.newContext()
  const page = await ctx.newPage()
  const errors = []
  page.on('pageerror', (e) => errors.push(e.message))
  await page.goto(base)
  await page.waitForFunction(() => globalThis.e2eReady === true, null, { timeout: 15000 })
  const { publicKey } = await page.evaluate((o) => e2e.start(o), { relayUrl, seedHex, label })
  return {
    label,
    publicKey,
    join: (topicHex) => page.evaluate((o) => e2e.join(o), { topicHex }),
    listen: () => page.evaluate(() => e2e.listen()),
    connect: (remoteHex) => page.evaluate((o) => e2e.connect(o), { remoteHex }),
    wait: async () => ({ ...(await page.evaluate((o) => e2e.wait(o), { timeoutMs: TIMEOUT })), pageErrors: errors }),
    destroy: () => page.evaluate(() => e2e.destroyAll()),
    closed: () => page.evaluate((o) => e2e.waitClosed(o), { timeoutMs: CLOSE_MS }),
    close: async () => { await page.evaluate(() => e2e.stop()).catch(() => {}); await ctx.close().catch(() => {}) }
  }
}

async function nativePeer (label) {
  const { id, publicKey } = await api('/native/start', { seed: seed(), label })
  return {
    label,
    publicKey,
    join: (topic) => api('/native/join', { id, topic }),
    listen: () => api('/native/listen', { id }),
    connect: (remote) => api('/native/connect', { id, remote }),
    wait: () => api('/native/wait', { id, timeout: TIMEOUT }),
    destroy: () => api('/native/destroy', { id }),
    closed: () => api('/native/closed', { id, timeout: CLOSE_MS }),
    close: () => api('/native/stop', { id })
  }
}

async function scenario (browser, name) {
  const topic = crypto.randomBytes(32).toString('hex')
  const peers = []
  try {
    const make = async (kind, label, seedHex) => {
      const p = kind === 'b' ? await browserPeer(browser, label, seedHex) : await nativePeer(label)
      peers.push(p)
      return p
    }
    const t0 = Date.now()
    if (name === 'swarm-bb') {
      const a = await make('b', 'A')
      const b = await make('b', 'B')
      await Promise.all([a.join(topic), b.join(topic)])
    } else if (name === 'swarm-nb') {
      const n = await make('n', 'N')
      await n.join(topic)
      const b = await make('b', 'B')
      await b.join(topic)
    } else if (name === 'dial-bn') {
      const n = await make('n', 'N')
      await n.listen()
      const b = await make('b', 'B')
      await b.connect(n.publicKey)
    } else if (name === 'dial-nb') {
      const b = await make('b', 'B')
      await b.listen()
      const n = await make('n', 'N')
      await n.connect(b.publicKey)
    } else if (name === 'dial-bb') {
      const a = await make('b', 'A')
      await a.listen()
      const b = await make('b', 'B')
      await b.connect(a.publicKey)
    } else if (name.startsWith('close-')) {
      const [, dir, who] = name.split('-')
      const b = await make('b', 'B')
      const n = await make('n', 'N')
      if (dir === 'bn') {
        await n.listen()
        await b.connect(n.publicKey)
      } else {
        await b.listen()
        await n.connect(b.publicKey)
      }
      const statuses = await Promise.all(peers.map((p) => p.wait()))
      if (!statuses.every((s) => s.result && s.result.ok)) return { name, ok: false, error: 'exchange failed', statuses }
      const [killer, other] = who === 'n' ? [n, b] : [b, n]
      const t1 = Date.now()
      await killer.destroy()
      const seen = await other.closed()
      if (!seen.ok) return { name, ok: false, error: 'close did not reach ' + other.label + ' in ' + CLOSE_MS + ' ms', statuses: [seen] }
      return { name, ok: true, ms: Date.now() - t1, statuses }
    } else if (name === 'dup-listen') {
      const key = seed()
      const a = await make('b', 'A', key)
      const first = await a.listen()
      if (!first.ok) throw new Error('first listen failed: ' + first.error)
      const b = await make('b', 'B', key)
      const second = await b.listen()
      if (second.ok || !/RELAY_LISTEN_REFUSED/.test(second.error)) throw new Error('second listen on the same key was not refused: ' + JSON.stringify(second))
      peers.splice(peers.indexOf(b), 1)
      await b.close()
      const n = await make('n', 'N')
      await n.connect(a.publicKey)
    } else {
      throw new Error('unknown scenario ' + name)
    }
    const statuses = await Promise.all(peers.map((p) => p.wait()))
    const ok = statuses.every((s) => s.result && s.result.ok)
    return { name, ok, ms: Date.now() - t0, statuses }
  } catch (err) {
    return { name, ok: false, error: err.message, statuses: [] }
  } finally {
    await Promise.all(peers.map((p) => p.close().catch(() => {})))
  }
}

async function main () {
  fs.mkdirSync(OUT, { recursive: true })
  const server = await startServer()
  const summary = {}
  let failed = false
  try {
    for (const engine of ENGINES) {
      const browser = await pw[engine].launch()
      const counts = summary[engine] = { runs: 0, pass: 0, scenarios: {} }
      try {
        for (let run = 1; run <= RUNS; run++) {
          const results = []
          for (const name of SCENARIOS) {
            await api('/relay/reset')
            const r = await Promise.race([
              scenario(browser, name),
              new Promise((resolve) => setTimeout(resolve, TIMEOUT + 30000, { name, ok: false, error: 'scenario hung', statuses: [] }))
            ])
            const s = counts.scenarios[name] = counts.scenarios[name] || { pass: 0, fail: 0 }
            r.ok ? s.pass++ : s.fail++
            if (!r.ok) {
              const file = path.join(OUT, `${engine}-run${run}-${name}.json`)
              const relay = await api('/relay/trace').catch(() => ({}))
              fs.writeFileSync(file, JSON.stringify({ ...r, relayTrace: relay.trace }, null, 2))
            }
            results.push(r.ok ? `${name}:ok(${r.ms}ms)` : `${name}:FAIL${r.error ? '(' + r.error + ')' : ''}`)
          }
          const stats = await api('/relay/stats')
          const pass = results.every((x) => x.includes(':ok')) && stats.unhandled === 0 && stats.custodialHandshakes === 0
          counts.runs++
          if (pass) counts.pass++
          else failed = true
          console.log(`${engine} run ${run}/${RUNS} ${pass ? 'PASS' : 'FAIL'} ${results.join(' ')}${stats.unhandled ? ' relay-unhandled=' + stats.unhandledCodes.join(',') : ''}`)
        }
      } finally {
        await browser.close()
      }
    }
    const stats = await api('/relay/stats')
    console.log('relay:', JSON.stringify(stats))
    if (stats.custodialHandshakes > 0) { console.log('FAIL: a client sent its secret key to the relay'); failed = true }
    if (stats.unhandled > 0) { console.log('FAIL: relay had unhandled errors'); failed = true }
  } finally {
    server.kill('SIGTERM')
  }
  for (const [engine, c] of Object.entries(summary)) {
    console.log(`SUMMARY ${engine}: ${c.pass}/${c.runs} runs clean; ` + Object.entries(c.scenarios).map(([n, s]) => `${n} ${s.pass}/${s.pass + s.fail}`).join(', '))
  }
  if (failed) process.exitCode = 1
}

main().catch((err) => { console.error(err); process.exit(1) })
