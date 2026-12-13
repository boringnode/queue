import { setTimeout } from 'node:timers/promises'
import { test } from '@japa/runner'
import { fake } from '../src/drivers/fake_adapter.js'
import { JobPool } from '../src/job_pool.js'
import {
  WorkerSession,
  type JobExecutor,
  type WorkerSessionOptions,
  type WorkerSessionSettings,
} from '../src/worker_session.js'
import { ControllableAdapter } from './_mocks/controllable_adapter.js'
import { trackPromise } from './_utils/track_promise.js'
import { MemoryLogger } from './_mocks/memory_logger.js'
import type { WorkWatcher } from '../src/contracts/adapter.js'
import { WorkerWakeup } from '../src/drivers/worker_wakeup.js'

type SessionOverrides = Partial<Omit<WorkerSessionOptions, 'settings' | 'jobExecutionRuntime'>> & {
  jobExecutionRuntime?: Partial<JobExecutor>
  settings?: Partial<WorkerSessionSettings>
}

function createSession(overrides: SessionOverrides = {}): WorkerSession {
  const { settings, jobExecutionRuntime, ...options } = overrides

  return new WorkerSession({
    workerId: 'test-worker',
    queues: ['default'],
    adapter: fake()(),
    jobExecutionRuntime: {
      execute: async () => ({ type: 'completed' as const }),
      failStalled: async () => ({
        type: 'failed' as const,
        reason: 'stalled' as const,
        error: new Error('stalled'),
      }),
      ...jobExecutionRuntime,
    },
    scheduleDispatcher: {
      dispatch: async () => ({ jobId: 'scheduled-job' }),
    },
    wrapInternal: (operation) => operation(),
    logger: new MemoryLogger(),
    settings: {
      concurrency: 1,
      idleDelay: 10,
      stalledInterval: 30_000,
      stalledThreshold: 30_000,
      maxStalledCount: 1,
      unknownJobRetries: 10,
      ...settings,
    },
    ...options,
  })
}

test.group('WorkerSession', () => {
  test('returns an idle cycle when no work is available', async ({ assert, cleanup }) => {
    const session = createSession()

    cleanup(() => session.stop())

    const cycle = await session.processCycle()

    assert.deepEqual(cycle, { type: 'idle', suggestedDelay: 10 })
  })

  test('checks each queue only once when a high-concurrency worker is idle', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new ControllableAdapter()
    const session = createSession({
      adapter,
      queues: ['critical', 'default', 'low'],
      settings: { concurrency: 50 },
    })

    cleanup(() => session.stop())

    const cycle = await session.processCycle()

    assert.deepEqual(cycle, { type: 'idle', suggestedDelay: 10 })
    assert.deepEqual(adapter.polledQueues, ['critical', 'default', 'low'])
  })

  test('acquires one job at a time until the pool is full', async ({ assert, cleanup }) => {
    const adapter = new ControllableAdapter()
    const executionGate = Promise.withResolvers<void>()
    const session = createSession({
      adapter,
      jobExecutionRuntime: {
        async execute() {
          await executionGate.promise
          return { type: 'completed' }
        },
      },
      settings: { concurrency: 3 },
    })

    cleanup(async () => {
      executionGate.resolve()
      await session.stop()
    })

    for (let index = 1; index <= 4; index++) {
      await adapter.pushOn('default', {
        id: `backlog-job-${index}`,
        name: 'TestJob',
        payload: {},
        attempts: 0,
        priority: 0,
      })
    }

    assert.equal((await session.processCycle())?.type, 'started')
    assert.equal(adapter.acquisitions.calls, 3, 'stops once the pool is full')
  })

  test('uses one acquisition per empty tick after processing one job', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new ControllableAdapter()
    const session = createSession({ adapter, settings: { concurrency: 10 } })

    cleanup(() => session.stop())

    await adapter.pushOn('default', {
      id: 'only-job',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    assert.equal((await session.processCycle())?.type, 'started')
    assert.equal(adapter.acquisitions.calls, 2, 'stops at the first empty acquisition')
    assert.equal((await session.processCycle())?.type, 'completed')

    assert.equal((await session.processCycle())?.type, 'idle')
    assert.equal(adapter.acquisitions.calls, 3)

    assert.equal((await session.processCycle())?.type, 'idle')
    assert.equal(adapter.acquisitions.calls, 4)
  })

  test('reuses one completion wait across idle ticks and observes a later job', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new ControllableAdapter()
    const longExecution = Promise.withResolvers<void>()
    const originalWaitForNextCompletion = JobPool.prototype.waitForNextCompletion
    let completionWaits = 0
    let completionObservers = 0

    JobPool.prototype.waitForNextCompletion = function () {
      completionWaits++
      const operation = originalWaitForNextCompletion.call(this)
      return {
        then(onFulfilled, onRejected) {
          completionObservers++
          return operation.then(onFulfilled, onRejected)
        },
      } as Promise<Awaited<typeof operation>>
    }

    const session = createSession({
      adapter,
      jobExecutionRuntime: {
        async execute(job) {
          if (job.id === 'long-running') {
            await longExecution.promise
          }
          return { type: 'completed' }
        },
      },
      settings: { concurrency: 2, idleDelay: 1 },
    })

    cleanup(async () => {
      JobPool.prototype.waitForNextCompletion = originalWaitForNextCompletion
      longExecution.resolve()
      await session.stop()
    })

    await adapter.pushOn('default', {
      id: 'long-running',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    assert.equal((await session.processCycle())?.type, 'started')

    const laterCycle = session.processCycle()
    await adapter.acquisitions.waitForStarted(8)
    assert.equal(completionWaits, 1)
    assert.equal(completionObservers, 1)

    await adapter.pushOn('default', {
      id: 'later-short-job',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    const started = await laterCycle
    assert.equal(started?.type, 'started')
    if (started?.type === 'started') {
      assert.equal(started.job.id, 'later-short-job')
    }

    const completed = await session.processCycle()
    assert.equal(completed?.type, 'completed')
    if (completed?.type === 'completed') {
      assert.equal(completed.job.id, 'later-short-job')
    }
    assert.equal(completionWaits, 1)
    assert.equal(completionObservers, 1)
  })

  test('reports the last completion before idle when it arrives during a poll', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new ControllableAdapter()
    const session = createSession({ adapter, settings: { concurrency: 2, idleDelay: 1 } })
    adapter.finalizations.block(1)
    // The initial fill finds one job and one empty slot. Hold the next poll.
    adapter.acquisitions.block(3)
    cleanup(async () => {
      adapter.releaseAll()
      await session.stop()
    })

    await adapter.pushOn('default', {
      id: 'last-job',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    assert.equal((await session.processCycle())?.type, 'started')
    const next = session.processCycle()
    await adapter.acquisitions.waitForStarted(3)
    adapter.finalizations.release(1)
    await adapter.finalizations.waitForSettled(1)
    await setTimeout(0)
    adapter.acquisitions.release(3)

    assert.equal((await next)?.type, 'completed')
    assert.equal((await session.processCycle())?.type, 'idle')
  })

  test('stops cleanly with a completion wait pending', async ({ assert, cleanup }) => {
    const adapter = new ControllableAdapter()
    const execution = Promise.withResolvers<void>()
    const session = createSession({
      adapter,
      jobExecutionRuntime: {
        async execute() {
          await execution.promise
          return { type: 'completed' }
        },
      },
      settings: { concurrency: 2, idleDelay: 60_000 },
    })

    cleanup(async () => {
      execution.resolve()
      await session.stop()
    })

    await adapter.pushOn('default', {
      id: 'pending-completion',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    assert.equal((await session.processCycle())?.type, 'started')
    const pendingCycle = trackPromise(session.processCycle())
    await setTimeout(0)

    const stop = trackPromise(session.stop())
    await setTimeout(0)

    assert.isTrue(pendingCycle.settled)
    assert.isFalse(stop.settled)

    execution.resolve()
    await Promise.all([pendingCycle.promise, stop.promise])

    assert.isTrue(stop.settled)
    assert.isNull(await session.processCycle())
  })

  test('start() resolves only once stop() has finalized every job', async ({ assert, cleanup }) => {
    const adapter = new ControllableAdapter()
    const executionStarted = Promise.withResolvers<void>()
    adapter.finalizations.block(1)
    const session = createSession({
      adapter,
      jobExecutionRuntime: {
        async execute() {
          executionStarted.resolve()
          return { type: 'completed' }
        },
      },
    })

    cleanup(async () => {
      adapter.releaseAll()
      await session.stop()
    })

    await adapter.pushOn('default', {
      id: 'finalized-before-start-resolves',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    const start = trackPromise(session.start())
    await executionStarted.promise
    void session.stop()
    await adapter.finalizations.waitForStarted()
    await setTimeout(10)

    assert.isFalse(start.settled, 'start() must wait for the finalization stop() drains')

    adapter.finalizations.release(1)
    await start.promise
    assert.isNull(await adapter.getJob('finalized-before-start-resolves', 'default'))
  })

  test('surfaces an initial probe failure without starting fan-out acquisitions', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new ControllableAdapter()
    const acquisitionError = new Error('Failed to acquire initial job')
    adapter.acquisitions.fail(1, acquisitionError)
    const session = createSession({ adapter, settings: { concurrency: 10 } })

    cleanup(() => session.stop())

    const cycle = await session.processCycle()

    assert.equal(cycle?.type, 'error')
    if (cycle?.type === 'error') {
      assert.strictEqual(cycle.error, acquisitionError)
    }
    assert.equal(adapter.acquisitions.calls, 1)
  })

  test('rejects continuous processing after manual processing has started', async ({
    assert,
    cleanup,
  }) => {
    const session = createSession()

    cleanup(() => session.stop())
    await session.processCycle()

    await assert.rejects(
      () => session.start(),
      'Configuration error. Reason: Cannot use continuous processing during a manual WorkerSession'
    )
  })

  test('rejects start when process already owns the continuous consumer', async ({
    assert,
    cleanup,
  }) => {
    const session = createSession()
    cleanup(() => session.stop())

    session.process()
    await assert.rejects(
      () => session.start(),
      'Configuration error. Reason: WorkerSession already has an active cycle consumer'
    )
  })

  test('does not probe another queue after stopping during an empty pop', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new ControllableAdapter()
    const session = createSession({ adapter, queues: ['critical', 'default'] })
    adapter.acquisitions.block(1)
    cleanup(async () => {
      adapter.releaseAll()
      await session.stop()
    })

    const start = session.start()
    await adapter.acquisitions.waitForStarted()
    const stop = session.stop()
    adapter.acquisitions.release(1)
    await Promise.all([stop, start])

    assert.deepEqual(adapter.polledQueues, ['critical'])
  })

  test('waits for an in-flight probe and its job without starting fan-out after stopping', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new ControllableAdapter()
    const executionGate = Promise.withResolvers<void>()
    const executionStarted = Promise.withResolvers<void>()
    let executionsCompleted = 0
    adapter.acquisitions.block(1)

    const session = createSession({
      adapter,
      jobExecutionRuntime: {
        async execute() {
          executionStarted.resolve()
          await executionGate.promise
          executionsCompleted++
          return { type: 'completed' }
        },
      },
      settings: { concurrency: 2 },
    })

    cleanup(async () => {
      adapter.releaseAll()
      executionGate.resolve()
      await session.stop()
    })

    await adapter.pushOn('default', {
      id: 'late-job-1',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    const start = session.start()
    await adapter.acquisitions.waitForStarted(1)

    const stop = trackPromise(session.stop())
    assert.isFalse(stop.settled, 'Session must wait for acquisitions already in flight')

    adapter.acquisitions.release(1)
    await executionStarted.promise
    await setTimeout(0)
    assert.equal(adapter.acquisitions.calls, 1, 'Session must not fan out after stopping')
    assert.isFalse(stop.settled, 'Session must wait for acquired jobs')

    executionGate.resolve()
    await Promise.all([stop.promise, start])

    assert.equal(executionsCompleted, 1)
    assert.isNull(await adapter.getJob('late-job-1', 'default'))
  })

  test('does not report or fail an unknown job whose lease was lost', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new ControllableAdapter()
    const logger = new MemoryLogger()
    let failed = false
    adapter.retryJob = async () => false
    adapter.failJob = async () => {
      failed = true
      return true
    }
    const session = createSession({
      adapter,
      logger,
      jobExecutionRuntime: {
        execute: async () => ({
          type: 'retry' as const,
          retryAt: new Date(Date.now() + 30_000),
          jobNotFound: true as const,
        }),
      },
    })

    cleanup(() => session.stop())

    await adapter.pushOn('default', {
      id: 'lost-unknown-job',
      name: 'UnknownJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    assert.equal((await session.processCycle())?.type, 'started')
    assert.equal((await session.processCycle())?.type, 'completed')

    // The job was acquired again elsewhere: no warning about a return that did not happen.
    assert.deepEqual(
      logger.logs.filter((entry) => entry.level === 'warn'),
      []
    )
    assert.isFalse(failed)
  })

  test('cannot restart after reaching quiescence', async ({ assert }) => {
    const session = createSession()

    await session.processCycle()
    await session.stop()

    assert.isNull(await session.processCycle())
    await session.start()
    assert.isNull(await session.processCycle())
  })

  test('does not claim another Schedule after stopping', async ({ assert, cleanup }) => {
    const adapter = new ControllableAdapter()
    const dispatches: string[] = []
    adapter.scheduleClaims.block(1)

    const session = createSession({
      adapter,
      scheduleDispatcher: {
        async dispatch(request) {
          dispatches.push(request.name)
          return { jobId: 'scheduled-job' }
        },
      },
    })

    cleanup(async () => {
      adapter.releaseAll()
      await session.stop()
    })

    await adapter.upsertSchedule({
      id: 'due-schedule',
      name: 'ScheduledJob',
      payload: {},
      everyMs: 60_000,
      timezone: 'UTC',
    })
    await adapter.updateSchedule('due-schedule', {
      nextRunAt: new Date(Date.now() - 1_000),
    })

    const cycle = session.processCycle()
    await adapter.scheduleClaims.waitForStarted()
    const stop = session.stop()
    adapter.scheduleClaims.release(1)
    await Promise.all([cycle, stop])

    assert.equal(adapter.scheduleClaims.calls, 1)
    assert.deepEqual(dispatches, ['ScheduledJob'])
  })

  test('owns an acquired job while a sibling acquisition is still pending', async ({ cleanup }) => {
    const adapter = new ControllableAdapter()
    const executionStarted = Promise.withResolvers<void>()
    adapter.acquisitions.block(2)

    const session = createSession({
      adapter,
      jobExecutionRuntime: {
        async execute() {
          executionStarted.resolve()
          return { type: 'completed' }
        },
      },
      settings: { concurrency: 2 },
    })

    cleanup(async () => {
      adapter.releaseAll()
      await session.stop()
    })

    await adapter.pushOn('default', {
      id: 'immediately-owned-job',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    const start = session.start()
    await adapter.acquisitions.waitForStarted(2)
    await executionStarted.promise

    adapter.acquisitions.release(2)
    await session.stop()
    await start
  })

  test('interrupts the idle delay when stopping', async ({ assert, cleanup }) => {
    const adapter = new ControllableAdapter()
    const session = createSession({ adapter, settings: { idleDelay: 60_000 } })
    cleanup(() => session.stop())

    const start = trackPromise(session.start())
    await adapter.acquisitions.waitForSettled(1)
    await setTimeout(0)
    await session.stop()
    await setTimeout(0)

    assert.isTrue(start.settled)
  })

  test('interrupts the error delay when stopping', async ({ assert, cleanup }) => {
    const adapter = new ControllableAdapter()
    adapter.acquisitions.fail(1, new Error('Failed to acquire job'))
    const session = createSession({ adapter })
    cleanup(() => session.stop())

    const start = trackPromise(session.start())
    await adapter.acquisitions.waitForSettled(1)
    await setTimeout(0)
    await session.stop()
    await setTimeout(0)

    assert.isTrue(start.settled)
  })

  test('logs a failed cycle through the logger', async ({ assert, cleanup }) => {
    const adapter = new ControllableAdapter()
    const error = new Error('Failed to acquire job')
    adapter.acquisitions.fail(1, error)
    const logger = new MemoryLogger()
    const session = createSession({ adapter, logger })
    cleanup(() => session.stop())

    const start = session.start()
    await adapter.acquisitions.waitForSettled(1)
    await setTimeout(0)
    await session.stop()
    await start

    const errors = logger.logs.filter((entry) => entry.level === 'error')
    assert.lengthOf(errors, 1)
    assert.strictEqual(errors[0].obj?.err, error)
    assert.equal(errors[0].obj?.workerId, 'test-worker')
    assert.equal(errors[0].message, 'Worker cycle failed, next attempt in 5000ms')
  })

  test('suppresses an acquired cycle after stopping', async ({ assert, cleanup }) => {
    const adapter = new ControllableAdapter()
    adapter.acquisitions.block(1)
    const session = createSession({ adapter })
    cleanup(async () => {
      adapter.releaseAll()
      await session.stop()
    })

    await adapter.pushOn('default', {
      id: 'stopped-cycle-job',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    const cycle = session.processCycle()
    await adapter.acquisitions.waitForStarted()
    const stop = session.stop()
    adapter.acquisitions.release(1)

    assert.isNull(await cycle)
    await stop
  })

  test('waits for stalled jobs recovered while stopping to be failed', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new ControllableAdapter()
    const hookStarted = Promise.withResolvers<void>()
    const hookGate = Promise.withResolvers<void>()

    adapter.setWorkerId('crashed-worker')
    await adapter.pushOn('default', {
      id: 'stalled-job',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      stalledCount: 1,
    })
    await adapter.popFrom('default')
    await setTimeout(20)

    adapter.stalledChecks.block(1)
    const session = createSession({
      adapter,
      jobExecutionRuntime: {
        async failStalled() {
          hookStarted.resolve()
          await hookGate.promise
          return { type: 'failed', reason: 'stalled', error: new Error('stalled') }
        },
      },
      settings: { stalledThreshold: 10 },
    })
    cleanup(async () => {
      hookGate.resolve()
      adapter.releaseAll()
      await session.stop()
    })

    const cycle = session.processCycle()
    await adapter.stalledChecks.waitForStarted()
    const stop = trackPromise(session.stop())
    adapter.stalledChecks.release(1)

    await hookStarted.promise
    await setTimeout(20)
    assert.isFalse(stop.settled)

    hookGate.resolve()
    await stop.promise
    assert.isNull(await cycle)
    assert.isNull(await adapter.getJob('stalled-job', 'default'))
  })

  test('fails at most as many stalled jobs as there are free slots', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new ControllableAdapter()
    const hookGate = Promise.withResolvers<void>()
    const firstHookStarted = Promise.withResolvers<void>()
    const failed: string[] = []

    adapter.setWorkerId('crashed-worker')
    for (const id of ['stalled-1', 'stalled-2']) {
      await adapter.pushOn('default', {
        id,
        name: 'TestJob',
        payload: {},
        attempts: 0,
        stalledCount: 1,
      })
      await adapter.popFrom('default')
    }
    await setTimeout(20)

    const session = createSession({
      adapter,
      jobExecutionRuntime: {
        async failStalled(job) {
          failed.push(job.id)
          firstHookStarted.resolve()
          await hookGate.promise
          return { type: 'failed', reason: 'stalled', error: new Error('stalled') }
        },
      },
      settings: { concurrency: 1, stalledThreshold: 10 },
    })
    cleanup(async () => {
      hookGate.resolve()
      await session.stop()
    })

    void session.processCycle()
    await firstHookStarted.promise
    await setTimeout(20)

    assert.lengthOf(failed, 1)
    const [other] = ['stalled-1', 'stalled-2'].filter((id) => id !== failed[0])
    assert.equal((await adapter.getJob(other, 'default'))!.status, 'active')
  })

  test('suppresses a stalled-check error after stopping', async ({ assert, cleanup }) => {
    const adapter = new ControllableAdapter()
    adapter.stalledChecks.block(1).fail(1, new Error('Failed to recover stalled jobs'))
    const session = createSession({ adapter })
    cleanup(async () => {
      adapter.releaseAll()
      await session.stop()
    })

    const cycle = session.processCycle()
    await adapter.stalledChecks.waitForStarted()
    const stop = session.stop()
    adapter.stalledChecks.release(1)

    assert.isNull(await cycle)
    await stop
  })

  test('keeps renewing a late-acquired job while stopping', async ({ cleanup }) => {
    const adapter = new ControllableAdapter()
    const executionStarted = Promise.withResolvers<void>()
    const executionGate = Promise.withResolvers<void>()
    adapter.acquisitions.block(1)

    const session = createSession({
      adapter,
      jobExecutionRuntime: {
        async execute() {
          executionStarted.resolve()
          await executionGate.promise
          return { type: 'completed' }
        },
      },
      settings: { stalledThreshold: 20 },
    })

    cleanup(async () => {
      executionGate.resolve()
      adapter.releaseAll()
      await session.stop()
    })

    await adapter.pushOn('default', {
      id: 'renewed-during-stop',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    const start = session.start()
    await adapter.acquisitions.waitForStarted()
    const stop = session.stop()
    adapter.acquisitions.release(1)
    await executionStarted.promise
    await adapter.renewals.waitForStarted()

    executionGate.resolve()
    await Promise.all([stop, start])
  })

  test('emits a started job before a later acquisition error', async ({ assert, cleanup }) => {
    const adapter = new ControllableAdapter()
    adapter.acquisitions.fail(2, new Error('Failed to acquire the next job'))
    const session = createSession({ adapter, settings: { concurrency: 2 } })
    cleanup(() => session.stop())

    await adapter.pushOn('default', {
      id: 'success-before-error',
      name: 'TestJob',
      payload: {},
      attempts: 0,
      priority: 0,
    })

    const startedCycle = await session.processCycle()
    const errorCycle = await session.processCycle()

    assert.equal(startedCycle?.type, 'started')
    assert.equal(errorCycle?.type, 'error')
  })
})

/** Hands the watcher of `watch` to the test: `notify` wakes it. */
class WatchableAdapter extends ControllableAdapter {
  wakeup?: WorkerWakeup
  watchError?: Error
  /** The cooldown of each wait. */
  cooldowns: number[] = []

  async watch(_queues: readonly string[], _signal?: AbortSignal): Promise<WorkWatcher> {
    if (this.watchError) throw this.watchError
    const wakeup = new WorkerWakeup()
    this.wakeup = wakeup
    return {
      reset: () => wakeup.reset(),
      wait: (maxDelay, signal, cooldown) => {
        this.cooldowns.push(cooldown)
        return wakeup.wait(maxDelay, signal, cooldown)
      },
      close: async () => {
        this.wakeup = undefined
      },
    }
  }
}

const job = (id: string) => ({ id, name: 'TestJob', payload: {}, attempts: 0 })

test.group('WorkerSession | work watcher', () => {
  test('sleeps until a wake signal instead of polling every idleDelay', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new WatchableAdapter()
    const executed = Promise.withResolvers<void>()
    const session = createSession({
      adapter,
      settings: { idleDelay: 10 },
      jobExecutionRuntime: {
        async execute() {
          executed.resolve()
          return { type: 'completed' }
        },
      },
    })
    cleanup(() => session.stop())

    const start = session.start()
    await adapter.acquisitions.waitForSettled(1)
    await setTimeout(100)
    assert.equal(adapter.acquisitions.calls, 1)

    await adapter.pushOn('default', job('woken'))
    adapter.wakeup!.notify(Date.now())
    await executed.promise

    await session.stop()
    await start
    assert.isUndefined(adapter.wakeup, 'stopping closes the watcher')
  })

  test('wakes when a due time is reached', async ({ assert, cleanup }) => {
    const adapter = new WatchableAdapter()
    const session = createSession({ adapter })
    cleanup(() => session.stop())

    void session.start()
    await adapter.acquisitions.waitForSettled(1)
    adapter.wakeup!.notify(Date.now() + 150)

    await setTimeout(75)
    assert.equal(adapter.acquisitions.calls, 1)
    await setTimeout(150)
    assert.equal(adapter.acquisitions.calls, 2)
  })

  test('keeps a wake received while looking for work', async ({ cleanup }) => {
    const adapter = new WatchableAdapter()
    adapter.acquisitions.block(1)
    const session = createSession({ adapter })
    cleanup(async () => {
      adapter.acquisitions.releaseAll()
      await session.stop()
    })

    void session.start()
    await adapter.acquisitions.waitForStarted(1)
    adapter.wakeup!.notify(Date.now())
    adapter.acquisitions.release(1)

    // Lost, the signal would leave the session asleep until the stalled check.
    await adapter.acquisitions.waitForStarted(2)
  })

  test('polls and stops while the watcher is not ready', async ({ assert }) => {
    const adapter = new WatchableAdapter()
    let aborted = false
    adapter.watch = (_queues, signal) =>
      new Promise<WorkWatcher>((_resolve, reject) => {
        signal?.addEventListener('abort', () => {
          aborted = true
          reject(signal.reason)
        })
      })
    const logger = new MemoryLogger()
    const session = createSession({ adapter, logger, settings: { idleDelay: 10 } })

    const start = session.start()
    await adapter.acquisitions.waitForStarted(3)
    await session.stop()
    await start

    assert.isTrue(aborted, 'stopping aborts the pending watch')
    assert.deepEqual(logger.logs, [], 'an aborted watch is not an error')
  })

  test('follows the wakes of a watcher that gets ready while polling', async ({
    assert,
    cleanup,
  }) => {
    const adapter = new WatchableAdapter()
    const ready = Promise.withResolvers<void>()
    const watch = adapter.watch.bind(adapter)
    adapter.watch = async (queues, signal) => {
      await ready.promise
      return watch(queues, signal)
    }
    const session = createSession({ adapter, settings: { idleDelay: 60_000 } })
    cleanup(() => session.stop())

    void session.start()
    await adapter.acquisitions.waitForSettled(1)
    await setTimeout(20) // the session now sleeps for idleDelay
    ready.resolve()
    while (!adapter.wakeup) await setTimeout(1)
    adapter.wakeup.notify(Date.now() + 100)

    // Without it, the first poll would wait for idleDelay.
    await setTimeout(200)
    assert.isAtLeast(adapter.acquisitions.calls, 2)
  })

  test('polls every idleDelay when watching fails', async ({ assert, cleanup }) => {
    const adapter = new WatchableAdapter()
    adapter.watchError = new Error('LISTEN is not supported')
    const logger = new MemoryLogger()
    const session = createSession({ adapter, logger, settings: { idleDelay: 10 } })
    cleanup(() => session.stop())

    void session.start()
    await adapter.acquisitions.waitForStarted(3)

    const errors = logger.logs.filter((entry) => entry.level === 'error')
    assert.equal(errors[0].message, 'Failed to watch for work, polling instead')
    assert.strictEqual(errors[0].obj?.err, adapter.watchError)
  })

  test('cools down for idleDelay after a wake that found no work', async ({ assert, cleanup }) => {
    const adapter = new WatchableAdapter()
    const session = createSession({ adapter, settings: { idleDelay: 50 } })
    cleanup(() => session.stop())

    void session.start()
    while (adapter.cooldowns.length === 0) await setTimeout(1)

    // Another worker took the job: this wake finds nothing.
    adapter.wakeup!.notify(Date.now())
    while (adapter.cooldowns.length < 2) await setTimeout(1)
    assert.equal(adapter.cooldowns[1], 50)

    // A wake that finds a job: no cooldown once it is done.
    await adapter.pushOn('default', job('found'))
    adapter.wakeup!.notify(Date.now())
    while (adapter.cooldowns.length < 3) await setTimeout(1)
    assert.deepEqual(adapter.cooldowns, [0, 50, 0])
  })
})
