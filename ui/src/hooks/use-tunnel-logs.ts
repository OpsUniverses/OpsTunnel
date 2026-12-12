import { useEffect, useMemo, useSyncExternalStore } from 'react'
import { api } from '@/lib/api'
import { eventSocket } from '@/lib/ws'
import { TunnelLogSession } from '@/lib/tunnel-logs'
import type { TunnelLogFilters } from '@/lib/tunnel-logs'
import type { TunnelLogPage, TunnelLogQuery } from '@/types/api'

export function useTunnelLogs(tunnelId: string, filters: TunnelLogFilters, enabled = true) {
  const { level, from, to } = filters
  const session = useMemo(() => new TunnelLogSession(tunnelId, { level, from, to }, async (query: TunnelLogQuery, signal: AbortSignal) => {
    const params = new URLSearchParams()
    for (const [key, value] of Object.entries(query)) {
      if (value !== undefined) params.set(key, String(value))
    }
    const response = await api.get<{ data: TunnelLogPage }>(`/tunnels/${encodeURIComponent(tunnelId)}/logs?${params}`, { signal })
    return response.data
  }), [tunnelId, level, from, to, enabled])
  const state = useSyncExternalStore(session.subscribe, session.getSnapshot)

  useEffect(() => {
    if (!enabled) return
    void session.start()
    const unsubscribe = eventSocket.onEvent((event) => session.receive(event))
    const unsubscribeOpen = eventSocket.onOpen(() => { void session.catchUp() })
    return () => {
      unsubscribe()
      unsubscribeOpen()
      session.close()
    }
  }, [session, enabled])

  return { state, session }
}
