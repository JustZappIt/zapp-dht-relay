// Node globals that Holepunch modules expect in a browser bundle.
import { Buffer } from 'buffer'
import process from 'process'
globalThis.Buffer = globalThis.Buffer || Buffer
globalThis.process = globalThis.process || process
export { Buffer, process }
