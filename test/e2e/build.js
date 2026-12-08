'use strict'

// Bundles test/e2e/browser/peer.js for the browser with esbuild.
// Usage: node test/e2e/build.js

const path = require('path')
const esbuild = require('esbuild')

const here = __dirname
const shim = (f) => path.join(here, 'shim', f)

esbuild.build({
  entryPoints: [path.join(here, 'browser', 'peer.js')],
  bundle: true,
  platform: 'browser',
  format: 'iife',
  target: 'es2022',
  outfile: path.join(here, 'dist', 'peer.js'),
  alias: {
    'sodium-universal': shim('sodium.js'),
    'udx-native': shim('udx-native.js'),
    'graceful-goodbye': shim('empty.js')
  },
  inject: [shim('globals.js')],
  define: { global: 'globalThis', 'process.env.NODE_ENV': '"production"' },
  logLevel: 'warning'
}).then(() => console.log('built test/e2e/dist/peer.js'), (err) => { console.error(err); process.exit(1) })
