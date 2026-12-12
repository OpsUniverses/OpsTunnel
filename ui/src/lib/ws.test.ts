/// <reference lib="es2024.promise" />
import assert from 'node:assert/strict'
import test, { type TestContext } from 'node:test'
import { EventSocket } from './ws.ts'

class SocketTransport {
  static instances: SocketTransport[] = []
  readyState = 0
  onopen: (() => void) | null = null
  onclose: (() => void) | null = null
  onerror: (() => void) | null = null
  onmessage: ((event: { data: string }) => void) | null = null
  url: string
  protocols?: string | string[]

  constructor(url: string | URL, protocols?: string | string[]) {
    this.url = String(url)
    this.protocols = protocols
    SocketTransport.instances.push(this)
  }

  open() { this.readyState = 1; this.onopen?.() }
  close() { this.readyState = 3; this.onclose?.() }
  message(data: unknown) { this.onmessage?.({ data: JSON.stringify(data) }) }
}

function installTransport(t: TestContext) {
  const original = globalThis.WebSocket
  SocketTransport.instances = []
  globalThis.WebSocket = SocketTransport as unknown as typeof WebSocket
  t.mock.timers.enable({ apis: ['setTimeout'] })
  t.after(() => { globalThis.WebSocket = original })
  const socket = new EventSocket()
  socket.setUrl('wss://console.example/ws')
  t.after(() => socket.close())
  return socket
}

test('open subscriptions include the current connection and every reconnect, with unsubscribe and event delivery intact', async (t) => {
  const socket = installTransport(t)
  let opens = 0
  let lateOpens = 0
  const unsubscribe = socket.onOpen(() => { opens++ })
  const events: string[] = []
  socket.onEvent((event) => { events.push(event.message) })
  await socket.connect()
  SocketTransport.instances[0].open()
  socket.onOpen(() => { lateOpens++ })
  SocketTransport.instances[0].message({ type: 'tunnel.log', message: 'first', ts: '2026-12-10T12:00:00Z' })
  SocketTransport.instances[0].close()
  t.mock.timers.tick(1000)
  SocketTransport.instances[1].open()
  SocketTransport.instances[1].message({ type: 'tunnel.log', message: 'second', ts: '2026-12-10T12:00:01Z' })
  unsubscribe()
  SocketTransport.instances[1].close()
  t.mock.timers.tick(1000)
  SocketTransport.instances[2].open()
  assert.equal(opens, 2)
  assert.equal(lateOpens, 3)
  assert.deepEqual(events, ['first', 'second'])
})

test('bearer authentication exchanges an HTTP ticket at the direct desktop host and never puts credentials in the WebSocket URL', async (t) => {
  const socket = installTransport(t)
  socket.setUrl('ws://127.0.0.1:49876/ws')
  socket.setBearerToken('private-bearer')
  const requests: { url: string; init?: RequestInit }[] = []
  t.mock.method(globalThis, 'fetch', async (url: string | URL | Request, init?: RequestInit) => {
    requests.push({ url: String(url), init })
    return Response.json({ ticket: 'one-use-ticket', expiresAt: '2026-12-10T12:00:30Z' })
  })
  await socket.connect()
  assert.equal(requests[0].url, 'http://127.0.0.1:49876/api/v1/ws-ticket')
  assert.equal(requests[0].init?.method, 'POST')
  assert.equal(new Headers(requests[0].init?.headers).get('Authorization'), 'Bearer private-bearer')
  assert.equal(SocketTransport.instances[0].url, 'ws://127.0.0.1:49876/ws')
  assert.deepEqual(SocketTransport.instances[0].protocols, ['ops-tunnel', 'ticket.one-use-ticket'])
})

test('explicit close aborts a pending ticket and a late response cannot open or retry a WebSocket', async (t) => {
  const socket = installTransport(t)
  socket.setBearerToken('private-bearer')
  let signal: AbortSignal | null | undefined
  const pendingTicket = Promise.withResolvers<Response>()
  t.mock.method(globalThis, 'fetch', (_url: string | URL | Request, init?: RequestInit) => {
    signal = init?.signal
    return pendingTicket.promise
  })
  const pending = socket.connect()
  socket.close()
  pendingTicket.resolve(Response.json({ ticket: 'too-late', expiresAt: '2026-12-10T12:00:30Z' }))
  await pending
  t.mock.timers.tick(60_000)
  assert.equal(signal?.aborted, true)
  assert.deepEqual(SocketTransport.instances, [])
})

test('explicit close cancels scheduled reconnects and stale socket callbacks', async (t) => {
  const socket = installTransport(t)
  let opens = 0
  socket.onOpen(() => { opens++ })
  await socket.connect()
  const transport = SocketTransport.instances[0]
  transport.close()
  socket.close()
  transport.open()
  t.mock.timers.tick(60_000)
  assert.equal(opens, 0)
  assert.equal(SocketTransport.instances.length, 1)
})

test('an explicit connect after login replaces a failed socket immediately rather than waiting for backoff', async (t) => {
  const socket = installTransport(t)
  let opens = 0
  socket.onOpen(() => { opens++ })
  await socket.connect()
  SocketTransport.instances[0].close()
  await socket.connect()
  SocketTransport.instances[1].open()
  t.mock.timers.tick(60_000)
  assert.equal(opens, 1)
  assert.equal(SocketTransport.instances.length, 2)
})

test('ticket failures cannot fall back to an unauthenticated WebSocket', async (t) => {
  const socket = installTransport(t)
  socket.setBearerToken('private-bearer')
  t.mock.method(globalThis, 'fetch', async () => new Response(null, { status: 401 }))
  await socket.connect()
  assert.deepEqual(SocketTransport.instances, [])
  socket.close()
  t.mock.timers.tick(60_000)
  assert.deepEqual(SocketTransport.instances, [])
})
