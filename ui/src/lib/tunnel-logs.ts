import { ApiError } from './api.ts'
import type { TunnelEvent, TunnelLogPage, TunnelLogQuery, TunnelLogRecord, TunnelLogStatus } from '../types/api.ts'

export type TunnelLogFilters = Pick<TunnelLogQuery, 'level' | 'from' | 'to'>
export type TunnelLogQueryFn = (query: TunnelLogQuery, signal: AbortSignal) => Promise<TunnelLogPage>

type ViewRequest = 'latest' | 'older' | 'newer'

export interface TunnelLogState {
  entries: readonly TunnelLogRecord[]
  cursor: string | null
  hasOlder: boolean
  hasNewer: boolean
  following: boolean
  loading: ViewRequest | null
  catchingUp: boolean
  error: boolean
  status?: TunnelLogStatus
}

const WINDOW_SIZE = 600
const logTypes: Record<string, true | undefined> = {
  'tunnel.log': true, 'tunnel.stateChanged': true, 'tunnel.forwardListening': true,
  'tunnel.forwardError': true, 'tunnel.chainConnected': true, 'tunnel.chainError': true,
}

function compareIDs(a: string, b: string) {
  const left = BigInt(a)
  const right = BigInt(b)
  return left < right ? -1 : left > right ? 1 : 0
}

function mergeEntries(current: readonly TunnelLogRecord[], incoming: readonly TunnelLogRecord[], keep: 'oldest' | 'newest') {
  const reverse = keep === 'newest'
  const step = reverse ? -1 : 1
  let a = reverse ? current.length - 1 : 0
  let b = reverse ? incoming.length - 1 : 0
  const entries: TunnelLogRecord[] = []
  const hasA = () => a >= 0 && a < current.length
  const hasB = () => b >= 0 && b < incoming.length
  while (entries.length < WINDOW_SIZE && (hasA() || hasB())) {
    const order = !hasA() ? 1 : !hasB() ? -1 : compareIDs(current[a].logId, incoming[b].logId) * step
    if (order < 0) {
      entries.push(current[a])
      a += step
    } else {
      entries.push(incoming[b])
      b += step
      if (order === 0) a += step
    }
  }
  if (reverse) entries.reverse()
  return { entries, trimmed: hasA() || hasB() }
}

export class TunnelLogSession {
  private tunnelId: string
  private filters: TunnelLogFilters
  private query: TunnelLogQueryFn
  private from: number
  private to: number
  private listeners = new Set<() => void>()
  private controller = new AbortController()
  private generation = 0
  private healthRevision = 0
  private closed = true
  private catchupWanted = false
  private catchupTask: Promise<void> | null = null
  private liveHigh: string | null = null
  private failedRequest: ViewRequest | 'catchup' = 'latest'
  private state: TunnelLogState = {
    entries: [], cursor: null, hasOlder: false, hasNewer: false,
    following: true, loading: null, catchingUp: false, error: false,
  }

  constructor(tunnelId: string, filters: TunnelLogFilters, query: TunnelLogQueryFn) {
    this.tunnelId = tunnelId
    this.filters = filters
    this.query = query
    this.from = filters.from ? Date.parse(filters.from) : -Infinity
    this.to = filters.to ? Date.parse(filters.to) : Infinity
  }

  getSnapshot = () => this.state

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener)
    return () => { this.listeners.delete(listener) }
  }

  start() {
    this.closed = false
    return this.latest()
  }

  async latest() {
    if (this.closed) return
    this.controller.abort()
    this.controller = new AbortController()
    const generation = ++this.generation
    const signal = this.controller.signal
    this.catchupTask = null
    this.catchupWanted = false
    this.update({ cursor: null, following: true, loading: 'latest', catchingUp: false, hasNewer: false, error: false })
    const healthRevision = this.healthRevision
    try {
      const page = await this.query({ limit: 200, ...this.filters }, signal)
      if (!this.active(generation)) return
      const first = page.entries[0]?.logId
      const live = first ? this.state.entries.filter((entry) => compareIDs(entry.logId, first) >= 0) : this.state.entries
      const merged = mergeEntries(page.entries, live, 'newest')
      this.update({ entries: merged.entries, cursor: page.cursor, hasOlder: page.hasMore || merged.trimmed, loading: null, ...this.requestStatus(page.status, healthRevision), error: false })
      if (this.catchupWanted) await this.catchUp()
    } catch (error) {
      if (this.active(generation)) this.fail(error, 'latest', healthRevision)
    }
  }

  receive(event: TunnelEvent) {
    if (this.closed) return
    if (event.type === 'core.health') {
      const status = event.fields?.logPersistence as TunnelLogStatus | undefined
      if (status) {
        this.healthRevision++
        this.update({ status })
      }
      return
    }
    if (!this.matches(event)) return
    if (!this.liveHigh || compareIDs(event.logId, this.liveHigh) > 0) this.liveHigh = event.logId
    this.update(this.mergeIncoming([event]))
  }

  pause() {
    if (!this.closed && this.state.following) this.update({ following: false })
  }

  catchUp(): Promise<void> {
    if (this.closed) return Promise.resolve()
    this.catchupWanted = true
    if (this.state.cursor === null) {
      return this.state.loading === 'latest' ? Promise.resolve() : this.latest()
    }
    if (this.catchupTask) return this.catchupTask
    const task = this.runCatchUp(this.generation, this.controller.signal)
    this.catchupTask = task
    void task.finally(() => {
      if (this.catchupTask === task) this.catchupTask = null
    })
    return task
  }

  private async runCatchUp(generation: number, signal: AbortSignal) {
    this.update({ catchingUp: true })
    let healthRevision = this.healthRevision
    try {
      while (this.catchupWanted && this.active(generation)) {
        this.catchupWanted = false
        let hasMore = true
        while (hasMore && this.active(generation)) {
          healthRevision = this.healthRevision
          const page = await this.query({ limit: 200, ...this.filters, after: this.state.cursor! }, signal)
          if (!this.active(generation)) return
          // Only DB responses confirm progress; live IDs and rendered-window trimming never do.
          this.update({ ...this.mergeIncoming(page.entries), cursor: page.hasMore ? page.nextAfter! : page.cursor, ...this.requestStatus(page.status, healthRevision), error: false })
          hasMore = page.hasMore
        }
      }
    } catch (error) {
      if (this.active(generation)) this.fail(error, 'catchup', healthRevision)
    } finally {
      if (this.active(generation)) this.update({ catchingUp: false })
    }
  }

  async older() {
    if (this.closed || this.state.loading || !this.state.hasOlder || !this.state.entries.length) return
    const before = this.state.entries[0].logId
    const generation = this.generation
    this.update({ following: false, loading: 'older', error: false })
    const healthRevision = this.healthRevision
    try {
      const page = await this.query({ limit: 200, ...this.filters, before }, this.controller.signal)
      if (!this.active(generation)) return
      const merged = mergeEntries(this.state.entries, page.entries, 'oldest')
      this.update({ entries: merged.entries, hasOlder: page.hasMore, hasNewer: this.state.hasNewer || merged.trimmed, loading: null, ...this.requestStatus(page.status, healthRevision), error: false })
    } catch (error) {
      if (this.active(generation)) this.fail(error, 'older', healthRevision)
    }
  }

  async newer() {
    if (this.closed || this.state.loading || !this.state.hasNewer || !this.state.entries.length) return
    const after = this.state.entries[this.state.entries.length - 1].logId
    const generation = this.generation
    this.update({ following: false, loading: 'newer', error: false })
    const healthRevision = this.healthRevision
    try {
      const page = await this.query({ limit: 200, ...this.filters, after }, this.controller.signal)
      if (!this.active(generation)) return
      const merged = mergeEntries(this.state.entries, page.entries, 'newest')
      this.update({
        entries: merged.entries, hasOlder: this.state.hasOlder || merged.trimmed,
        hasNewer: page.hasMore || (this.liveHigh !== null && compareIDs(this.liveHigh, page.cursor) > 0)
          || (this.state.cursor !== null && compareIDs(this.state.cursor, page.cursor) > 0),
        loading: null, ...this.requestStatus(page.status, healthRevision), error: false,
      })
    } catch (error) {
      if (this.active(generation)) this.fail(error, 'newer', healthRevision)
    }
  }

  retry() {
    if (this.failedRequest === 'older') return this.older()
    if (this.failedRequest === 'newer') return this.newer()
    return this.failedRequest === 'latest' ? this.latest() : this.catchUp()
  }

  close() {
    this.closed = true
    this.generation++
    this.catchupWanted = false
    this.controller.abort()
  }

  private active(generation: number) {
    return !this.closed && this.generation === generation
  }

  private matches(event: TunnelEvent): event is TunnelLogRecord {
    if (typeof event.logId !== 'string' || event.tunnelId !== this.tunnelId || logTypes[event.type] !== true
      || (this.filters.level && (event.level ?? 'info') !== this.filters.level)) return false
    const timestamp = Date.parse(event.ts)
    return timestamp >= this.from && timestamp < this.to
  }

  private mergeIncoming(incoming: readonly TunnelLogRecord[]): Partial<TunnelLogState> {
    if (!incoming.length) return {}
    if (this.state.following) {
      const merged = mergeEntries(this.state.entries, incoming, 'newest')
      return { entries: merged.entries, hasOlder: this.state.hasOlder || merged.trimmed }
    }
    const first = this.state.entries[0]?.logId
    const last = this.state.entries[this.state.entries.length - 1]?.logId
    const visible = first && last ? incoming.filter((entry) => compareIDs(entry.logId, first) >= 0 && compareIDs(entry.logId, last) <= 0) : []
    const merged = visible.length ? mergeEntries(this.state.entries, visible, 'oldest') : null
    return {
      ...(merged ? { entries: merged.entries } : {}),
      hasNewer: this.state.hasNewer || !!merged?.trimmed || !last || compareIDs(incoming[incoming.length - 1].logId, last) > 0,
    }
  }

  private requestStatus(status: TunnelLogStatus | undefined, healthRevision: number): Pick<TunnelLogState, 'status'> {
    return status && healthRevision === this.healthRevision ? { status } : {}
  }

  private fail(error: unknown, request: ViewRequest | 'catchup', healthRevision: number) {
    this.failedRequest = request
    const status = error instanceof ApiError ? error.body.status : undefined
    const unavailable = error instanceof ApiError && error.body.error === 'logs_unavailable'
    this.update({
      error: true, ...(request !== 'catchup' ? { loading: null } : {}),
      ...this.requestStatus(status ?? (unavailable ? { available: false, dropped: this.state.status?.dropped ?? 0 } : undefined), healthRevision),
    })
  }

  private update(patch: Partial<TunnelLogState>) {
    for (const key in patch) {
      const field = key as keyof TunnelLogState
      if (this.state[field] === patch[field]) continue
      this.state = { ...this.state, ...patch }
      this.listeners.forEach((listener) => listener())
      return
    }
  }
}
