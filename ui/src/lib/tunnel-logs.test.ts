/// <reference lib="es2024.promise" />
import assert from 'node:assert/strict'
import test from 'node:test'
import { ApiError } from './api.ts'
import { TunnelLogSession } from './tunnel-logs.ts'
import type { TunnelEvent, TunnelLogPage, TunnelLogQuery, TunnelLogRecord, TunnelLogStatus } from '../types/api.ts'

function entry(logId: string, overrides: Partial<TunnelEvent> = {}): TunnelLogRecord {
  return { type: 'tunnel.log', tunnelId: 'one', level: 'info', ts: '2026-12-10T12:00:00Z', message: `Log ${logId}`, ...overrides, logId }
}

function records(first: number, last: number) {
  return Array.from({ length: last - first + 1 }, (_, i) => entry(String(first + i)))
}

function page(entries: TunnelLogRecord[], cursor: string, hasMore = false): TunnelLogPage {
  return {
    entries, cursor, hasMore,
    nextBefore: entries[0]?.logId ?? null,
    nextAfter: entries[entries.length - 1]?.logId ?? null,
    status: { available: true, dropped: 0 },
  }
}


function ids(session: TunnelLogSession) {
  return session.getSnapshot().entries.map((record) => record.logId)
}

test('initial history overlaps live events once and preserves precise numeric string ID order', async () => {
  const initial = Promise.withResolvers<TunnelLogPage>()
  const session = new TunnelLogSession('one', {}, () => initial.promise)
  const loading = session.start()
  session.receive(entry('9007199254740995'))
  session.receive(entry('9007199254740994'))
  session.receive(entry('2'))
  initial.resolve(page([entry('10'), entry('9007199254740993'), entry('9007199254740995')], '9007199254740995', true))
  await loading
  assert.deepEqual(ids(session), ['10', '9007199254740993', '9007199254740994', '9007199254740995'])
  assert.equal(session.getSnapshot().hasOlder, true)
  session.close()
})

test('empty initial history confirms its DB cursor instead of advancing to a live ID', async () => {
  const queries: TunnelLogQuery[] = []
  const session = new TunnelLogSession('one', {}, async (query) => {
    queries.push(query)
    if (query.after === '999') return page([entry('1000'), entry('1300')], '1400')
    return page([], query.after ?? '999')
  })
  await session.start()
  session.receive(entry('1300'))
  await session.catchUp()
  await session.catchUp()
  assert.deepEqual(queries.map((query) => query.after), [undefined, '999', '1400'])
  assert.deepEqual(ids(session), ['1000', '1300'])
  assert.equal(session.getSnapshot().cursor, '1400')
  session.close()
})

test('reconnect drains more than 200 missed logs without using realtime max or the render bound as a cursor', async () => {
  const after: (string | undefined)[] = []
  const session = new TunnelLogSession('one', {}, async (query) => {
    after.push(query.after)
    if (query.after === undefined) return page([entry('1')], '1')
    const first = Number(query.after) + 1
    const last = Math.min(first + 199, 1005)
    return page(records(first, last), '2000', last < 1005)
  })
  await session.start()
  session.receive(entry('1005'))
  await session.catchUp()
  assert.deepEqual(after, [undefined, '1', '201', '401', '601', '801', '1001'])
  assert.equal(session.getSnapshot().cursor, '2000')
  assert.deepEqual(ids(session), records(406, 1005).map((record) => record.logId))
  assert.equal(session.getSnapshot().hasOlder, true)
  session.close()
})

test('an open during the initial request catches the gap after that request confirms a cursor', async () => {
  const initial = Promise.withResolvers<TunnelLogPage>()
  const queries: (string | undefined)[] = []
  const session = new TunnelLogSession('one', {}, (query) => {
    queries.push(query.after)
    return query.after === undefined ? initial.promise : Promise.resolve(page([entry('2'), entry('3')], '3'))
  })
  const loading = session.start()
  session.receive(entry('3'))
  void session.catchUp()
  initial.resolve(page([entry('1')], '1'))
  await loading
  assert.deepEqual(queries, [undefined, '1'])
  assert.deepEqual(ids(session), ['1', '2', '3'])
  session.close()
})

test('older and newer navigation preserve the chosen window while live and catchup continue', async () => {
  const queries: TunnelLogQuery[] = []
  const session = new TunnelLogSession('one', {}, async (query) => {
    queries.push(query)
    if (query.before === '801') return page(records(601, 800), '1100', true)
    if (query.before === '601') return page(records(401, 600), '1100', true)
    if (query.before === '401') return page(records(201, 400), '1100', true)
    if (query.after === '1000') return page(records(1001, 1200), '1200')
    if (query.after === '800') return page(records(801, 1000), '1200', true)
    return page(records(801, 1000), '1000', true)
  })
  await session.start()
  await session.older()
  await session.older()
  await session.older()
  for (const record of records(1001, 1200)) session.receive(record)
  await session.catchUp()
  assert.deepEqual(ids(session), records(201, 800).map((record) => record.logId))
  assert.equal(session.getSnapshot().hasNewer, true)
  assert.equal(session.getSnapshot().cursor, '1200')
  await session.newer()
  assert.deepEqual(ids(session), records(401, 1000).map((record) => record.logId))
  assert.equal(session.getSnapshot().cursor, '1200')
  assert.equal(session.getSnapshot().hasOlder, true)
  assert.deepEqual(queries.map(({ before, after }) => [before, after]), [
    [undefined, undefined], ['801', undefined], ['601', undefined], ['401', undefined], [undefined, '1000'], [undefined, '800'],
  ])
  session.close()
})

test('changing tunnel or filters aborts the prior query and late responses cannot repopulate the view', async () => {
  const oldPage = Promise.withResolvers<TunnelLogPage>()
  let oldSignal: AbortSignal | undefined
  const old = new TunnelLogSession('one', { level: 'info' }, (_query, signal) => {
    oldSignal = signal
    return oldPage.promise
  })
  const pending = old.start()
  old.close()
  let newQuery: TunnelLogQuery | undefined
  const current = new TunnelLogSession('two', { level: 'debug', from: '2026-12-10T11:00:00Z', to: '2026-12-10T13:00:00Z' }, async (query) => {
    newQuery = query
    return page([entry('12', { tunnelId: 'two', level: 'debug' })], '12')
  })
  await current.start()
  oldPage.resolve(page([entry('99')], '99'))
  await pending
  old.receive(entry('100'))
  current.receive(entry('13', { level: 'debug' }))
  assert.equal(oldSignal?.aborted, true)
  assert.deepEqual(ids(old), [])
  assert.deepEqual(ids(current), ['12'])
  assert.deepEqual(newQuery, { limit: 200, level: 'debug', from: '2026-12-10T11:00:00Z', to: '2026-12-10T13:00:00Z' })
  current.close()
})

test('latest navigation cancels an old history response without losing the new view', async () => {
  const older = Promise.withResolvers<TunnelLogPage>()
  let latestCalls = 0
  const session = new TunnelLogSession('one', {}, async (query) => {
    if (query.before) return older.promise
    latestCalls++
    return latestCalls === 1 ? page([entry('20')], '20', true) : page([entry('30')], '30', true)
  })
  await session.start()
  const pending = session.older()
  await session.latest()
  older.resolve(page([entry('10')], '20'))
  await pending
  assert.deepEqual(ids(session), ['30'])
  assert.equal(session.getSnapshot().cursor, '30')
  assert.equal(session.getSnapshot().following, true)
  session.close()
})

test('live debug and time filters use the same half-open interval as history and require persistent IDs', async () => {
  const session = new TunnelLogSession('one', { level: 'debug', from: '2026-12-10T12:00:00Z', to: '2026-12-10T12:01:00Z' }, async () => page([], '0'))
  await session.start()
  session.receive(entry('1', { level: 'debug', ts: '2026-12-10T11:59:59Z' }))
  session.receive(entry('2', { level: 'debug', ts: '2026-12-10T12:00:00Z' }))
  session.receive(entry('3', { level: 'debug', ts: '2026-12-10T12:01:00Z' }))
  session.receive(entry('4', { level: 'info' }))
  session.receive({ type: 'tunnel.log', tunnelId: 'one', level: 'debug', ts: '2026-12-10T12:00:00Z', message: 'Not persisted' })
  session.receive(entry('5', { type: 'settings.changed', level: 'debug' }))
  assert.deepEqual(ids(session), ['2'])
  assert.equal(session.getSnapshot().cursor, '0')
  session.close()
})

test('unavailable history exposes drop status while realtime remains visible and a retry can recover', async () => {
  let unavailable = true
  const session = new TunnelLogSession('one', {}, async () => {
    if (unavailable) throw new ApiError(503, { error: 'logs_unavailable', status: { available: false, dropped: 12, error: 'Log storage unavailable' } })
    return page([entry('2')], '2')
  })
  await session.start()
  session.receive(entry('2'))
  assert.deepEqual(ids(session), ['2'])
  assert.equal(session.getSnapshot().error, true)
  assert.deepEqual(session.getSnapshot().status, { available: false, dropped: 12, error: 'Log storage unavailable' })
  unavailable = false
  await session.retry()
  assert.equal(session.getSnapshot().error, false)
  assert.equal(session.getSnapshot().status?.available, true)
  assert.deepEqual(ids(session), ['2'])
  session.close()
})

test('a failed catchup resumes from its last complete page, including an empty initial cursor of zero', async () => {
  let failSecondPage = true
  const queries: (string | undefined)[] = []
  const session = new TunnelLogSession('one', {}, async (query) => {
    queries.push(query.after)
    if (query.after === undefined) return page([], '0')
    if (query.after === '0') return page(records(1, 200), '1000', true)
    if (query.after === '200') {
      if (failSecondPage) throw new ApiError(500, { error: 'logs_unavailable' })
      return page(records(201, 400), '1000', true)
    }
    return page([entry('401')], '1000')
  })
  await session.start()
  session.receive(entry('401'))
  await session.catchUp()
  assert.equal(session.getSnapshot().cursor, '200')
  assert.equal(session.getSnapshot().error, true)
  failSecondPage = false
  await session.retry()
  assert.deepEqual(queries, [undefined, '0', '200', '200', '400'])
  assert.equal(session.getSnapshot().cursor, '1000')
  assert.equal(session.getSnapshot().error, false)
  assert.deepEqual(ids(session), records(1, 401).map((record) => record.logId))
  session.close()
})

test('another open while catchup is in flight schedules a second settled snapshot', async () => {
  const firstCatchup = Promise.withResolvers<TunnelLogPage>()
  const queries: (string | undefined)[] = []
  const session = new TunnelLogSession('one', {}, (query) => {
    queries.push(query.after)
    if (query.after === undefined) return Promise.resolve(page([entry('1')], '1'))
    if (query.after === '1') return firstCatchup.promise
    return Promise.resolve(page([entry('3')], '3'))
  })
  await session.start()
  const catchingUp = session.catchUp()
  session.receive(entry('3'))
  void session.catchUp()
  firstCatchup.resolve(page([entry('2')], '2'))
  await catchingUp
  assert.deepEqual(queries, [undefined, '1', '2'])
  assert.equal(session.getSnapshot().cursor, '3')
  assert.deepEqual(ids(session), ['1', '2', '3'])
  session.close()
})

test('live persistence health updates warnings without changing tunnel logs or the confirmed cursor', async () => {
  const session = new TunnelLogSession('one', {}, async () => page([entry('1')], '1'))
  await session.start()
  assert.deepEqual(session.getSnapshot().status, { available: true, dropped: 0 })
  const health: TunnelEvent = {
    type: 'core.health', ts: '2026-12-10T12:00:01Z', message: 'tunnel log persistence status',
    fields: { logPersistence: { available: false, dropped: 9, error: 'Log storage unavailable' } },
  }
  session.receive(health)
  assert.deepEqual(session.getSnapshot().status, { available: false, dropped: 9, error: 'Log storage unavailable' })
  assert.deepEqual(ids(session), ['1'])
  assert.equal(session.getSnapshot().cursor, '1')
  const warning = session.getSnapshot()
  session.receive({ ...health, type: 'settings.changed', fields: { logPersistence: { available: true, dropped: 0 } } })
  session.receive({ ...health, fields: {} })
  assert.equal(session.getSnapshot(), warning)
  session.receive({ ...health, fields: { logPersistence: { available: true, dropped: 9 } } })
  assert.deepEqual(session.getSnapshot().status, { available: true, dropped: 9 })
  assert.deepEqual(ids(session), ['1'])
  session.close()
  session.receive(health)
  assert.deepEqual(session.getSnapshot().status, { available: true, dropped: 9 })
})

test('a delayed newer page preserves navigation to records recovered only by HTTP catchup', async () => {
  const delayed = Promise.withResolvers<TunnelLogPage>()
  const session = new TunnelLogSession('one', {}, async (query) => {
    if (query.before === '801') return page(records(601, 800), '1000', true)
    if (query.before === '601') return page(records(401, 600), '1000', true)
    if (query.before === '401') return page(records(201, 400), '1000', true)
    if (query.after === '800') return delayed.promise
    if (query.after === '1000') return page(records(1001, 1200), '1200')
    return page(records(801, 1000), '1000', true)
  })
  await session.start()
  await session.older()
  await session.older()
  await session.older()
  const newer = session.newer()
  await session.catchUp()
  assert.equal(session.getSnapshot().cursor, '1200')
  delayed.resolve(page(records(801, 1000), '1000'))
  await newer
  assert.deepEqual(ids(session), records(401, 1000).map((record) => record.logId))
  assert.equal(session.getSnapshot().hasNewer, true)
  await session.newer()
  assert.deepEqual(ids(session), records(601, 1200).map((record) => record.logId))
  assert.equal(session.getSnapshot().hasNewer, false)
  session.close()
})

function persistenceHealth(status: TunnelLogStatus): TunnelEvent {
  return { type: 'core.health', ts: '2026-12-10T12:00:01Z', message: 'tunnel log persistence status', fields: { logPersistence: status } }
}

for (const request of ['latest', 'older', 'newer', 'catchUp'] as const) {
  for (const response of ['page', 'error', 'unavailable'] as const) {
    test(`${request}: a delayed HTTP ${response} cannot roll back newer persistence health`, async () => {
      const delayed = Promise.withResolvers<TunnelLogPage>()
      let pending = false
      const session = new TunnelLogSession('one', {}, async (query) => {
        if (pending) return delayed.promise
        return query.after ? page([entry('21')], '21') : page([entry('20')], '20', true)
      })
      await session.start()
      if (request === 'newer') {
        session.pause()
        await session.catchUp()
      }
      if (response !== 'page') session.receive(persistenceHealth({ available: false, dropped: 9 }))
      pending = true
      const loading = session[request]()
      if (response === 'page') {
        session.receive(persistenceHealth({ available: false, dropped: 7, error: 'Log storage unavailable' }))
        const entries = request === 'older' ? [entry('10')] : request === 'latest' ? [entry('30')] : [entry('21')]
        delayed.resolve(page(entries, '30'))
      } else {
        session.receive(persistenceHealth({ available: true, dropped: 12 }))
        delayed.reject(new ApiError(503, {
          error: 'logs_unavailable',
          ...(response === 'error' ? { status: { available: false, dropped: 1, error: 'Log storage unavailable' } } : {}),
        }))
      }
      await loading
      assert.deepEqual(session.getSnapshot().status, response === 'page'
        ? { available: false, dropped: 7, error: 'Log storage unavailable' }
        : { available: true, dropped: 12 })
      assert.equal(session.getSnapshot().error, response !== 'page')
      session.close()
    })
  }
}

test('each catchup page captures its own health revision instead of freezing the revision for the entire recovery', async () => {
  const firstPage = Promise.withResolvers<TunnelLogPage>()
  const session = new TunnelLogSession('one', {}, async (query) => {
    if (query.after === undefined) return page([entry('20')], '20')
    if (query.after === '20') return firstPage.promise
    return { ...page([entry('22')], '22'), status: { available: true, dropped: 11 } }
  })
  await session.start()
  const recovering = session.catchUp()
  session.receive(persistenceHealth({ available: false, dropped: 10 }))
  firstPage.resolve(page([entry('21')], '22', true))
  await recovering
  assert.deepEqual(session.getSnapshot().status, { available: true, dropped: 11 })
  assert.deepEqual(ids(session), ['20', '21', '22'])
  session.close()
})
