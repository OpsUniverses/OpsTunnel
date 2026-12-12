import type { TunnelEvent } from '@/types/api'

type EventCallback = (event: TunnelEvent) => void

const MAX_BUFFER = 200

export class EventSocket {
  private ws: WebSocket | null = null
  private listeners = new Set<EventCallback>()
  private openListeners = new Set<() => void>()
  private buffer: TunnelEvent[] = []
  private reconnectDelay = 1000
  private closed = true
  private reconnectTimer: ReturnType<typeof setTimeout> | undefined
  private wsUrl: string | null = null
  private bearerToken: string | null = null
  private ticketAbort: AbortController | null = null
  private generation = 0

  /** Set a direct WebSocket URL (used in desktop mode to bypass Wails asset server). */
  setUrl(url: string): void {
    this.wsUrl = url
  }

  setBearerToken(token: string | null): void {
    if (this.bearerToken === token) return
    this.bearerToken = token
    if (!this.closed) void this.connect()
  }

  connect(): Promise<void> {
    this.close()
    this.closed = false
    return this.open(this.generation)
  }

  private async open(generation: number): Promise<void> {
    const url = this.wsUrl ?? `${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}/ws`
    let ticketAbort: AbortController | null = null
    try {
      let protocols: string[] | undefined
      if (this.bearerToken) {
        const ticketUrl = new URL(url)
        ticketUrl.protocol = ticketUrl.protocol === 'wss:' ? 'https:' : 'http:'
        ticketUrl.pathname = '/api/v1/ws-ticket'
        ticketUrl.search = ''
        ticketUrl.hash = ''
        ticketAbort = new AbortController()
        this.ticketAbort = ticketAbort
        const response = await fetch(ticketUrl.toString(), {
          method: 'POST', headers: { Authorization: `Bearer ${this.bearerToken}` },
          credentials: 'omit', cache: 'no-store', signal: ticketAbort.signal,
        })
        if (!response.ok) throw new Error('WebSocket authentication failed')
        const { ticket } = await response.json() as { ticket: string }
        protocols = ['ops-tunnel', `ticket.${ticket}`]
      }
      if (this.closed || generation !== this.generation) return
      const ws = protocols ? new WebSocket(url, protocols) : new WebSocket(url)
      this.ws = ws
      this.buffer = []

      ws.onopen = () => {
        if (this.closed || generation !== this.generation || this.ws !== ws) return
        this.reconnectDelay = 1000
        this.openListeners.forEach((listener) => listener())
      }

      ws.onmessage = (message) => {
        if (this.closed || generation !== this.generation || this.ws !== ws) return
        try {
          const event: TunnelEvent = JSON.parse(message.data)
          this.buffer.push(event)
          if (this.buffer.length > MAX_BUFFER) this.buffer.splice(0, this.buffer.length - MAX_BUFFER)
          this.listeners.forEach((listener) => listener(event))
        } catch {
          // Ignore non-JSON messages.
        }
      }

      ws.onclose = () => {
        if (this.closed || generation !== this.generation || this.ws !== ws) return
        this.ws = null
        this.scheduleReconnect(generation)
      }

      ws.onerror = () => {
        if (this.ws === ws) ws.close()
      }
    } catch {
      this.scheduleReconnect(generation)
    } finally {
      if (this.ticketAbort === ticketAbort) this.ticketAbort = null
    }
  }

  private scheduleReconnect(generation: number): void {
    if (this.closed || generation !== this.generation || this.reconnectTimer !== undefined) return
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined
      void this.open(generation)
    }, this.reconnectDelay)
    this.reconnectDelay = Math.min(this.reconnectDelay * 2, 8000)
  }

  onOpen(listener: () => void): () => void {
    this.openListeners.add(listener)
    if (this.ws?.readyState === 1) listener()
    return () => { this.openListeners.delete(listener) }
  }

  onEvent(cb: EventCallback): () => void {
    this.listeners.add(cb)
    for (const event of this.buffer) cb(event)
    return () => { this.listeners.delete(cb) }
  }

  close(): void {
    this.closed = true
    this.generation++
    clearTimeout(this.reconnectTimer)
    this.reconnectTimer = undefined
    this.ticketAbort?.abort()
    this.ticketAbort = null
    const ws = this.ws
    this.ws = null
    ws?.close()
    this.buffer = []
  }
}

export const eventSocket = new EventSocket()
