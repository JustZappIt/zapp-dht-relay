'use strict'
// Browsers have no UDP. Only satisfies hyperswarm's top-level require('hyperdht').
module.exports = class UDX {
  constructor () { throw new Error('udx-native is not available in a browser: use the relay') }
  static isIPv4 () { return true }
  static isIPv6 () { return false }
}
