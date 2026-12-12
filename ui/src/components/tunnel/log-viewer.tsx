import { useState, useRef, useEffect, useId } from 'react'
import { useTranslation } from 'react-i18next'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { useTunnelLogs } from '@/hooks/use-tunnel-logs'
import { cn } from '@/lib/utils'
import type { TunnelLogLevel } from '@/types/api'

const levelColors: Record<string, string> = {
  debug: 'text-gray-400',
  info: 'text-blue-400',
  warn: 'text-yellow-400',
  error: 'text-red-400',
}

interface LogViewerProps {
  tunnelId: string
}

export function LogViewer({ tunnelId }: LogViewerProps) {
  const { t } = useTranslation()
  const id = useId()
  const [levelFilter, setLevelFilter] = useState<TunnelLogLevel | 'all'>('all')
  const [fromInput, setFromInput] = useState('')
  const [toInput, setToInput] = useState('')
  const fromDate = fromInput ? new Date(fromInput) : null
  const toDate = toInput ? new Date(toInput) : null
  const invalidRange = (fromDate !== null && !Number.isFinite(fromDate.getTime()))
    || (toDate !== null && !Number.isFinite(toDate.getTime()))
    || (fromDate !== null && toDate !== null && fromDate >= toDate)
  const { state, session } = useTunnelLogs(tunnelId, {
    level: levelFilter === 'all' ? undefined : levelFilter,
    from: fromDate && !invalidRange ? fromDate.toISOString() : undefined,
    to: toDate && !invalidRange ? toDate.toISOString() : undefined,
  }, !invalidRange)
  const containerRef = useRef<HTMLDivElement>(null)
  const autoScrollRef = useRef(true)
  const navigationScrollRef = useRef<'top' | 'bottom' | null>(null)
  const scopeRef = useRef(session)

  useEffect(() => {
    if (scopeRef.current !== session) {
      scopeRef.current = session
      autoScrollRef.current = true
      navigationScrollRef.current = null
    }
    const el = containerRef.current
    if (!el || state.loading) return
    if (navigationScrollRef.current) {
      el.scrollTop = navigationScrollRef.current === 'top' ? 0 : el.scrollHeight
      navigationScrollRef.current = null
    } else if (autoScrollRef.current && state.following) {
      el.scrollTop = el.scrollHeight
    }
  }, [session, state.entries, state.loading, state.following])

  const handleScroll = () => {
    const el = containerRef.current
    if (!el) return
    const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 30
    autoScrollRef.current = atBottom
    if (!atBottom) session.pause()
  }

  const unavailable = state.status?.available === false

  return (
    <div className="flex h-full min-h-0 flex-col rounded-lg border bg-card">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b px-3 py-2">
        <span className="text-sm font-medium">{t('log.recentLogs')}</span>
        <select
          aria-label={t('log.level')}
          className="h-8 rounded-md border border-input bg-background px-2 text-xs outline-none focus-visible:border-ring focus-visible:ring-2 focus-visible:ring-ring/50"
          value={levelFilter}
          onChange={(event) => setLevelFilter(event.target.value as TunnelLogLevel | 'all')}
        >
          <option value="all">{t('log.filterAll')}</option>
          <option value="debug">{t('log.filterDebug')}</option>
          <option value="info">{t('log.filterInfo')}</option>
          <option value="warn">{t('log.filterWarn')}</option>
          <option value="error">{t('log.filterError')}</option>
        </select>
      </div>
      <div className="flex flex-wrap gap-3 border-b px-3 py-2">
        <div className="grid min-w-0 flex-1 basis-44 gap-1">
          <Label htmlFor={`${id}-from`} className="text-xs">{t('log.from')}</Label>
          <Input id={`${id}-from`} type="datetime-local" className="text-xs md:text-xs" value={fromInput} onChange={(event) => setFromInput(event.target.value)} aria-invalid={invalidRange} aria-describedby={invalidRange ? `${id}-range-error` : undefined} />
        </div>
        <div className="grid min-w-0 flex-1 basis-44 gap-1">
          <Label htmlFor={`${id}-to`} className="text-xs">{t('log.to')}</Label>
          <Input id={`${id}-to`} type="datetime-local" className="text-xs md:text-xs" value={toInput} onChange={(event) => setToInput(event.target.value)} aria-invalid={invalidRange} aria-describedby={invalidRange ? `${id}-range-error` : undefined} />
        </div>
      </div>
      {invalidRange && <div id={`${id}-range-error`} role="alert" className="px-3 py-2 text-xs text-destructive">{t('log.invalidRange')}</div>}
      {(unavailable || state.error) && (
        <div role="alert" className="flex flex-wrap items-center justify-between gap-2 border-b px-3 py-2 text-xs text-destructive">
          <span>{t(unavailable ? 'log.unavailable' : 'log.loadFailed')}</span>
          <Button variant="outline" className="h-8" disabled={!!state.loading || state.catchingUp || invalidRange} onClick={() => { void session.retry() }}>{t('log.retry')}</Button>
        </div>
      )}
      {!!state.status?.dropped && <div role="status" className="border-b px-3 py-2 text-xs text-yellow-600 dark:text-yellow-400">{t('log.dropped', { count: state.status.dropped })}</div>}
      <div className="flex flex-wrap items-center gap-2 border-b px-3 py-2">
        <Button variant="outline" className="h-8" disabled={!state.hasOlder || !!state.loading || invalidRange} onClick={() => {
          autoScrollRef.current = false
          navigationScrollRef.current = 'top'
          void session.older()
        }}>{t('log.older')}</Button>
        <Button variant="outline" className="h-8" disabled={!state.hasNewer || !!state.loading || invalidRange} onClick={() => {
          autoScrollRef.current = false
          navigationScrollRef.current = 'bottom'
          void session.newer()
        }}>{t('log.newer')}</Button>
        <Button variant={state.following ? 'ghost' : 'outline'} className="h-8" disabled={state.loading === 'latest' || invalidRange} onClick={() => {
          autoScrollRef.current = true
          navigationScrollRef.current = 'bottom'
          void session.latest()
        }}>{t(state.following ? 'log.live' : 'log.latest')}</Button>
        <span role="status" className="ml-auto text-xs text-muted-foreground">{state.loading ? t('common.loading') : state.catchingUp ? t('log.catchingUp') : ''}</span>
      </div>
      <div
        ref={containerRef}
        onScroll={handleScroll}
        aria-busy={!!state.loading}
        className="min-h-32 flex-1 overflow-y-auto rounded-b-lg bg-[#0f0f0f] p-3 font-mono text-[11px] leading-relaxed text-gray-300"
      >
        {!state.entries.length && !state.loading && !state.error && !invalidRange && <div className="text-gray-600">{t('log.noEntries')}</div>}
        {state.entries.map((entry) => {
          const date = new Date(entry.ts)
          const level = entry.level ?? 'info'
          return (
            <div key={entry.logId} className="mb-0.5 break-words [overflow-wrap:anywhere]">
              <time dateTime={entry.ts} title={date.toLocaleString()} className="text-gray-600">{date.toLocaleString()}</time>{' '}
              <span className={cn(levelColors[level] ?? 'text-gray-400')}>{level}</span>{' '}
              <span>{entry.message || entry.type}</span>
            </div>
          )
        })}
      </div>
    </div>
  )
}
