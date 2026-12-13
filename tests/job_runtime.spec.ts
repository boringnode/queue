import { test } from '@japa/runner'
import { Job } from '../src/job.js'
import { JobExecutionRuntime } from '../src/job_runtime.js'
import { QueueConfigResolver } from '../src/queue_config_resolver.js'
import { executeChannel } from '../src/tracing_channels.js'
import { fixedBackoff } from '../src/strategies/backoff_strategy.js'
import * as errors from '../src/exceptions.js'
import type { AcquiredJob } from '../src/contracts/adapter.js'
import type { JobExecuteMessage } from '../src/types/tracing_channels.js'

const acquiredJob = (overrides: Partial<AcquiredJob> = {}): AcquiredJob => ({
  id: 'job-1',
  name: 'TestJob',
  payload: { value: 42 },
  attempts: 0,
  priority: 2,
  stalledCount: 1,
  acquiredAt: Date.parse('2026-07-09T12:00:00.000Z'),
  leaseToken: 'worker:lease',
  ...overrides,
})

test.group('JobExecutionRuntime', () => {
  test('executes the complete in-process lifecycle through one interface', async ({ assert }) => {
    let receivedPayload: unknown
    let receivedContext: Job['context'] | undefined
    let wrappedJob: AcquiredJob | undefined
    let wrappedQueue: string | undefined

    class TestJob extends Job {
      static options = { removeOnComplete: { age: '1h' } }

      async execute() {
        receivedPayload = this.payload
        receivedContext = this.context
      }
    }

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => TestJob,
      configResolver: new QueueConfigResolver({}),
      executionWrapper: async (run, job, queue) => {
        wrappedJob = job
        wrappedQueue = queue
        return run()
      },
    })
    const job = acquiredJob()

    const outcome = await runtime.execute(job, 'emails')

    assert.deepEqual(outcome, {
      type: 'completed',
      removeOnComplete: { age: '1h' },
    })
    assert.deepEqual(receivedPayload, { value: 42 })
    assert.deepEqual(receivedContext, {
      jobId: 'job-1',
      name: 'TestJob',
      attempt: 1,
      queue: 'emails',
      priority: 2,
      acquiredAt: new Date('2026-07-09T12:00:00.000Z'),
      stalledCount: 1,
    })
    assert.strictEqual(wrappedJob, job)
    assert.equal(wrappedQueue, 'emails')
  })

  test('classifies a retry and publishes its execution metadata', async ({ assert, cleanup }) => {
    const executionError = new Error('transient failure')
    let traceMessage: JobExecuteMessage | undefined
    const captureTrace = (message: unknown) => {
      traceMessage = { ...(message as JobExecuteMessage) }
    }

    executeChannel.asyncEnd.subscribe(captureTrace)
    cleanup(() => executeChannel.asyncEnd.unsubscribe(captureTrace))

    class RetryingJob extends Job {
      async execute() {
        throw executionError
      }
    }

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => RetryingJob,
      configResolver: new QueueConfigResolver({
        globalRetryConfig: { maxRetries: 2, backoff: fixedBackoff('1s') },
      }),
    })
    const beforeExecution = Date.now()

    const outcome = await runtime.execute(acquiredJob(), 'default')

    assert.equal(outcome.type, 'retry')
    if (outcome.type !== 'retry') return

    assert.instanceOf(outcome.retryAt, Date)
    assert.isAtLeast(outcome.retryAt!.getTime(), beforeExecution + 1_000)
    assert.equal(traceMessage?.status, 'retrying')
    assert.strictEqual(traceMessage?.error, executionError)
    assert.deepEqual(traceMessage?.nextRetryAt, outcome.retryAt)
    assert.isNumber(traceMessage?.duration)
  })

  test('invokes failed() after retry exhaustion and preserves a hook error', async ({ assert }) => {
    const executionError = new Error('still failing')
    const failedHookError = new Error('failed hook exploded')
    let hookError: Error | undefined

    class ExhaustedJob extends Job {
      static options = { removeOnFail: false }

      async execute() {
        throw executionError
      }

      async failed(error: Error) {
        hookError = error
        throw failedHookError
      }
    }

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => ExhaustedJob,
      configResolver: new QueueConfigResolver({ globalRetryConfig: { maxRetries: 2 } }),
    })

    const outcome = await runtime.execute(acquiredJob({ attempts: 2 }), 'default')

    assert.equal(outcome.type, 'failed')
    if (outcome.type !== 'failed') return

    assert.equal(outcome.reason, 'max-attempts')
    assert.strictEqual(outcome.error, executionError)
    assert.isFalse(outcome.removeOnFail)
    assert.strictEqual(outcome.failedHookError, failedHookError)
    assert.instanceOf(hookError, errors.E_JOB_MAX_ATTEMPTS_REACHED)
    assert.strictEqual(hookError?.cause, executionError)
  })

  test('returns initialization-failed without applying Job-level policy', async ({ assert }) => {
    const initializationError = new Error('constructor failed')

    class BrokenJob extends Job {
      static options = { removeOnFail: { count: 1 } }

      async execute() {}
    }

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => BrokenJob,
      jobFactory: async () => {
        throw initializationError
      },
      configResolver: new QueueConfigResolver({ globalJobOptions: { removeOnFail: false } }),
    })

    const outcome = await runtime.execute(acquiredJob(), 'default')

    assert.deepEqual(outcome, {
      type: 'initialization-failed',
      error: initializationError,
      removeOnFail: false,
    })
  })

  test('wraps and traces initialization failures as part of the attempt', async ({
    assert,
    cleanup,
  }) => {
    const initializationError = new Error('factory unavailable')
    const events: string[] = []
    let traceMessage: JobExecuteMessage | undefined
    const captureTrace = (message: unknown) => {
      events.push('trace-end')
      traceMessage = { ...(message as JobExecuteMessage) }
    }

    executeChannel.asyncEnd.subscribe(captureTrace)
    cleanup(() => executeChannel.asyncEnd.unsubscribe(captureTrace))

    class UninitializedJob extends Job {
      async execute() {}
    }

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => {
        events.push('resolve')
        return UninitializedJob
      },
      jobFactory: async () => {
        events.push('factory')
        throw initializationError
      },
      configResolver: new QueueConfigResolver({}),
      executionWrapper: async (run) => {
        events.push('wrapper-start')
        const outcome = await run()
        events.push('wrapper-end')
        return outcome
      },
    })

    const outcome = await runtime.execute(acquiredJob(), 'default')

    assert.equal(outcome.type, 'initialization-failed')
    assert.deepEqual(events, ['wrapper-start', 'resolve', 'factory', 'trace-end', 'wrapper-end'])
    assert.equal(traceMessage?.status, 'failed')
    assert.strictEqual(traceMessage?.error, initializationError)
    assert.isNumber(traceMessage?.duration)
  })

  test('fails a stalled Job through failed() without executing or tracing it', async ({
    assert,
    cleanup,
  }) => {
    let executed = false
    let traced = false
    let hookError: Error | undefined
    let hookPayload: unknown
    let hookContext: Job['context'] | undefined
    const captureTrace = () => {
      traced = true
    }

    executeChannel.start.subscribe(captureTrace)
    cleanup(() => executeChannel.start.unsubscribe(captureTrace))

    class StalledJob extends Job {
      static options = { removeOnFail: { count: 5 } }

      async execute() {
        executed = true
      }

      async failed(error: Error) {
        hookError = error
        hookPayload = this.payload
        hookContext = this.context
      }
    }

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => StalledJob,
      configResolver: new QueueConfigResolver({ globalJobOptions: { removeOnFail: false } }),
      executionWrapper: async () => {
        throw new Error('the execution wrapper must not run')
      },
    })

    const outcome = await runtime.failStalled(acquiredJob(), 'default', 1)

    assert.isFalse(executed)
    assert.isFalse(traced)
    assert.equal(outcome.type, 'failed')
    if (outcome.type !== 'failed') return

    assert.equal(outcome.reason, 'stalled')
    assert.instanceOf(outcome.error, errors.E_JOB_STALLED)
    assert.equal(outcome.error.message, 'The job "TestJob" stalled more than the allowed 1 time(s)')
    assert.deepEqual(outcome.removeOnFail, { count: 5 })
    assert.isUndefined(outcome.failedHookError)
    assert.strictEqual(hookError, outcome.error)
    assert.deepEqual(hookPayload, { value: 42 })
    assert.equal(hookContext?.jobId, 'job-1')
    assert.equal(hookContext?.stalledCount, 1)
  })

  test('keeps the stalled failure when failed() throws', async ({ assert }) => {
    const hookFailure = new Error('hook failed')

    class StalledJob extends Job {
      async execute() {}

      async failed() {
        throw hookFailure
      }
    }

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => StalledJob,
      configResolver: new QueueConfigResolver({}),
    })

    const outcome = await runtime.failStalled(acquiredJob(), 'default', 1)

    assert.equal(outcome.type, 'failed')
    if (outcome.type !== 'failed') return

    assert.instanceOf(outcome.error, errors.E_JOB_STALLED)
    assert.strictEqual(outcome.failedHookError, hookFailure)
  })

  test('retries a job name with no registered class within unknownJobRetries', async ({
    assert,
  }) => {
    const runtime = new JobExecutionRuntime({
      resolveJob: async () => undefined,
      configResolver: new QueueConfigResolver({}),
    })

    const outcome = await runtime.execute(acquiredJob(), 'default', { unknownJobRetries: 1 })

    assert.equal(outcome.type, 'retry')
    if (outcome.type !== 'retry') return
    assert.isTrue(outcome.jobNotFound)
    assert.approximately(outcome.retryAt!.getTime(), Date.now() + 30_000, 1_000)
  })

  test('fails a job name with no registered class past unknownJobRetries', async ({ assert }) => {
    const runtime = new JobExecutionRuntime({
      resolveJob: async () => undefined,
      configResolver: new QueueConfigResolver({}),
    })

    const outcome = await runtime.execute({ ...acquiredJob(), attempts: 1 }, 'default', {
      unknownJobRetries: 1,
    })

    assert.equal(outcome.type, 'initialization-failed')
    if (outcome.type !== 'initialization-failed') return
    assert.instanceOf(outcome.error, errors.E_JOB_NOT_FOUND)
    assert.equal(outcome.error.message, 'Requested job "TestJob" is not registered')
  })

  test('does not retry an E_JOB_NOT_FOUND thrown by a registered job', async ({ assert }) => {
    class MissingDependencyJob extends Job {
      constructor() {
        super()
        throw new errors.E_JOB_NOT_FOUND(['OtherJob'])
      }

      async execute() {}
    }

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => MissingDependencyJob,
      configResolver: new QueueConfigResolver({}),
    })

    const outcome = await runtime.execute(acquiredJob(), 'default', { unknownJobRetries: 10 })

    assert.equal(outcome.type, 'initialization-failed')
    if (outcome.type !== 'initialization-failed') return
    assert.instanceOf(outcome.error, errors.E_JOB_NOT_FOUND)
  })

  test('fails an unknown stalled job for good', async ({ assert }) => {
    const runtime = new JobExecutionRuntime({
      resolveJob: async () => undefined,
      configResolver: new QueueConfigResolver({}),
    })

    const outcome = await runtime.failStalled(acquiredJob(), 'default', 1)

    assert.equal(outcome.type, 'initialization-failed')
  })

  test('returns initialization-failed when a stalled Job cannot be instantiated', async ({
    assert,
  }) => {
    const initializationError = new Error('unknown job')

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => {
        throw initializationError
      },
      configResolver: new QueueConfigResolver({ globalJobOptions: { removeOnFail: false } }),
    })

    const outcome = await runtime.failStalled(acquiredJob(), 'default', 1)

    assert.deepEqual(outcome, {
      type: 'initialization-failed',
      error: initializationError,
      removeOnFail: false,
    })
  })

  test('fails a Job with an invalid timeout without running or retrying it', async ({ assert }) => {
    for (const timeout of ['30d', 0.5, 1.5]) {
      let executed = false

      class InvalidTimeoutJob extends Job {
        static options = { timeout, maxRetries: 3, removeOnFail: false }

        async execute() {
          executed = true
        }
      }

      const runtime = new JobExecutionRuntime({
        resolveJob: async () => InvalidTimeoutJob,
        configResolver: new QueueConfigResolver({}),
      })
      const outcome = await runtime.execute(acquiredJob(), 'default')

      assert.equal(outcome.type, 'initialization-failed', `timeout ${timeout}`)
      if (outcome.type !== 'initialization-failed') return
      assert.instanceOf(outcome.error, errors.E_INVALID_TIMEOUT)
      assert.isFalse(outcome.removeOnFail)
      assert.isFalse(executed)
    }
  })

  test('handles a synchronous throw from a Job with a timeout', async ({ assert, cleanup }) => {
    const unhandled: unknown[] = []
    const onUnhandled = (reason: unknown) => unhandled.push(reason)
    process.on('unhandledRejection', onUnhandled)
    cleanup(() => {
      process.off('unhandledRejection', onUnhandled)
    })

    const error = new Error('invalid payload')

    class SyncThrowingJob extends Job {
      static options = { timeout: 20 }

      // A non-async implementation can throw before returning a promise.
      execute(): Promise<void> {
        throw error
      }
    }

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => SyncThrowingJob,
      configResolver: new QueueConfigResolver({}),
    })
    const outcome = await runtime.execute(acquiredJob(), 'default')

    assert.equal(outcome.type, 'failed')
    if (outcome.type !== 'failed') return
    assert.strictEqual(outcome.error, error)
    assert.notProperty(outcome, 'timedOutExecution')

    // Wait past the timeout: its listener must be gone.
    await new Promise((resolve) => setTimeout(resolve, 60))
    assert.deepEqual(unhandled, [])
  })

  for (const source of ['backoff', 'executionWrapper']) {
    test(`waits for a timed out handler before propagating ${source} errors`, async ({
      assert,
    }) => {
      const failure = new Error(source)
      const handler = Promise.withResolvers<void>()
      const events: string[] = []

      function fail(): never {
        setImmediate(handler.resolve)
        throw failure
      }

      class TimedOutJob extends Job {
        static options = { timeout: 1, maxRetries: 1 }

        async execute() {
          await handler.promise
          events.push('handler settled')
          throw new Error('late handler failure')
        }
      }

      const runtime = new JobExecutionRuntime({
        resolveJob: async () => TimedOutJob,
        configResolver: new QueueConfigResolver({
          globalRetryConfig: { backoff: source === 'backoff' ? fail : undefined },
        }),
        executionWrapper: async (run) => {
          const outcome = await run()
          if (source === 'executionWrapper') fail()
          return outcome
        },
      })

      const result = await runtime.execute(acquiredJob(), 'default').catch((error) => {
        events.push('runtime rejected')
        return error
      })

      assert.deepEqual(events, ['handler settled', 'runtime rejected'])
      assert.strictEqual(result, failure)
    })
  }

  test('aborts timed out Jobs and removes the abort listener', async ({ assert, cleanup }) => {
    const controller = new AbortController()
    const originalTimeout = AbortSignal.timeout
    const originalAddEventListener = controller.signal.addEventListener.bind(controller.signal)
    const originalRemoveEventListener = controller.signal.removeEventListener.bind(
      controller.signal
    )
    let addedAbortListeners = 0
    let removedAbortListeners = 0
    let failedError: Error | undefined

    controller.signal.addEventListener = ((type: string, listener: any, options: any) => {
      if (type === 'abort') addedAbortListeners++
      return originalAddEventListener(type, listener, options)
    }) as AbortSignal['addEventListener']
    controller.signal.removeEventListener = ((type: string, listener: any, options: any) => {
      if (type === 'abort') removedAbortListeners++
      return originalRemoveEventListener(type, listener, options)
    }) as AbortSignal['removeEventListener']
    AbortSignal.timeout = (() => controller.signal) as typeof AbortSignal.timeout
    cleanup(() => {
      AbortSignal.timeout = originalTimeout
    })

    class TimedOutJob extends Job {
      static options = { timeout: '1s', failOnTimeout: true }

      async execute() {
        await new Promise(() => {})
      }

      async failed(error: Error) {
        failedError = error
      }
    }

    const runtime = new JobExecutionRuntime({
      resolveJob: async () => TimedOutJob,
      configResolver: new QueueConfigResolver({}),
    })
    const execution = runtime.execute(acquiredJob(), 'default')
    // Let the runtime resolve the Job and register its abort listener before aborting.
    await new Promise((resolve) => setImmediate(resolve))

    controller.abort()
    const outcome = await execution

    assert.equal(outcome.type, 'failed')
    if (outcome.type !== 'failed') return

    assert.equal(outcome.reason, 'timeout')
    assert.instanceOf(outcome.error, errors.E_JOB_TIMEOUT)
    assert.strictEqual(failedError, outcome.error)
    assert.equal(addedAbortListeners, 1)
    assert.equal(removedAbortListeners, 1)
  })
})
