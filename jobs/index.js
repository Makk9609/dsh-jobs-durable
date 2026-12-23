/**
 * 持久作业注册表（`ctx.jobs`）。
 *
 * 与 `dsh-jobs-local` 的差别只在三处：作业记录落在磁盘、`bash` 作业的进程由
 * 持久执行器接管（因此不随 harness 退出而死）、开机时把仍在运行的记录认领
 * 回来。身份、输出偏移、游标、事件与会话语义全部按 `@deepseek-ai/dsh-jobs`
 * 的接缝契约实现。
 */

import { randomUUID } from 'node:crypto'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { dshImport } from '../lib/runtime.js'
import { configureStore, runInJob } from '../lib/store.js'
import { isAlive, killGroup, matchesIdentity } from '../lib/spawn.js'

// 宿主安装里的同一份实现：Service 基类与接缝类型必须与运行时一致。
const { JobError, JobId, JobRegistry } = await dshImport('@deepseek-ai/dsh-jobs')
const { default: z } = await dshImport('@deepseek-ai/schemastery')
const { AnonymousEntries, ScopedLayers, scopeOf } = await dshImport('@deepseek-ai/dsh-scope')

/** 默认作业根目录。 */
const DEFAULT_ROOT = join(process.env.DSH_HOME ?? join(homedir(), '.dsh'), 'storages', 'jobs')
/** 默认每 owner 并发上限。 */
const DEFAULT_MAX_JOBS = 10
/** 默认输出轮询间隔。 */
const DEFAULT_LOG_POLL_MS = 200
/** 默认终态记录保留时长。 */
const DEFAULT_RECORD_RETENTION = 7 * 24 * 60 * 60 * 1000
/** 默认 SIGTERM→SIGKILL 宽限。 */
const DEFAULT_GRACE_MS = 3_000
/** agent 与界面单次可读的最近输出窗口。 */
export const JOB_OUTPUT_WINDOW_BYTES = 256 * 1024

/** 作业状态是否已终态。 */
function isTerminal(status) {
  return status === 'completed' || status === 'killed' || status === 'failed'
}

/** 等待被调用方中止时使用的具名错误。 */
function waitAborted() {
  const error = new Error('wait aborted')
  error.name = 'AbortError'
  return error
}

/** 一个 scope 层：控制器与 `{owners:'scope'}` 订阅。 */
class JobLayer {
  /** 从该 scope 注册的控制器令牌。 */
  controllers = new AnonymousEntries()
  /** 从该 scope 注册的 scope 订阅。 */
  scoped = new AnonymousEntries()
  /** 该层是否没有任何贡献。 */
  isEmpty() {
    return this.controllers.isEmpty() && this.scoped.isEmpty()
  }
}

/** 事件路由：把每条提交投递给匹配的订阅，监听器异常被包含。 */
class JobEventHub {
  /** 不带 scope 的订阅（`{owner}` 与 `{owners:'all'}`）。 */
  unscoped = new Set()

  constructor(layers, warn) {
    this.layers = layers
    this.warn = warn
  }

  /** 注册一条订阅，订阅本身是该 context 的 effect。 */
  subscribe(ctx, filter, listener) {
    const subscription = { filter, listener }
    if ('owners' in filter && filter.owners === 'scope') {
      return this.layers.effect(ctx, layer => layer.scoped.append(subscription), { label: 'jobs.events.subscribe()' })
    }
    return ctx.effect(() => {
      this.unscoped.add(subscription)
      return () => { this.unscoped.delete(subscription) }
    }, 'jobs.events.subscribe()')
  }

  /** 投递一条事件。 */
  emit(event, owner) {
    const ownerId = owner?.id
    for (const subscription of this.unscoped) {
      const { filter } = subscription
      if ('owner' in filter && ownerId !== undefined && ownerId !== filter.owner) continue
      this.deliver(subscription, event)
    }
    for (const subscription of this.layers.global.scoped.values()) this.deliver(subscription, event)
    const scope = owner === undefined ? undefined : scopeOf(owner.ctx)
    for (const layer of this.layers.chainLayers(scope)) {
      for (const subscription of layer.scoped.values()) this.deliver(subscription, event)
    }
  }

  deliver(subscription, event) {
    try {
      subscription.listener(event)
    } catch (error) {
      this.warn(`dsh-jobs-durable: event listener threw on ${event.type}: ${String(error)}`)
    }
  }
}

/**
 * 持久作业注册表。
 *
 * 进程型作业（`kind === 'bash'` 且执行器接管了进程）不随 owner 或服务销毁
 * 取消：它们的进程组在 harness 之外继续运行，下次启动由本注册表认领。
 */
export class DurableJobRegistry extends JobRegistry {
  static Config = z.object({
    root: z.string().default(DEFAULT_ROOT),
    maxConcurrentJobsPerOwner: z.number()
      .step(1)
      .min(1)
      .max(Number.MAX_SAFE_INTEGER)
      .default(DEFAULT_MAX_JOBS),
    logPollMs: z.number()
      .step(1)
      .min(20)
      .max(Number.MAX_SAFE_INTEGER)
      .default(DEFAULT_LOG_POLL_MS),
    recordRetentionMs: z.number()
      .step(1)
      .min(0)
      .max(Number.MAX_SAFE_INTEGER)
      .default(DEFAULT_RECORD_RETENTION),
    graceMs: z.number()
      .step(1)
      .min(0)
      .max(2_147_483_647)
      .default(DEFAULT_GRACE_MS),
  })

  constructor(ctx, config) {
    super(ctx)
    const resolved = config
    this.selfCtx = ctx
    this.store = configureStore(resolved.root)
    this.maxConcurrentJobsPerOwner = resolved.maxConcurrentJobsPerOwner
    this.logPollMs = resolved.logPollMs
    this.recordRetentionMs = resolved.recordRetentionMs
    this.graceMs = resolved.graceMs
    this.records = new Map()
    this.ownerCleanups = new Map()
    this.layers = new ScopedLayers(() => new JobLayer(), () => {})
    this.hub = new JobEventHub(this.layers, message => { ctx.logger.warn(message) })
    ctx.effect(() => () => this.disposeAll(), 'durable jobs teardown')
    this.restore()
    ctx.on('agent/created', ({ agent }) => { this.flushPending(agent) })
    setTimeout(() => {
      const agents = this.selfCtx.get('agents')
      for (const agent of agents?.list?.() ?? []) this.flushPending(agent)
    }, 0).unref?.()
    this.timer = setInterval(() => { this.poll() }, this.logPollMs)
    this.timer.unref?.()
  }

  /** 为恢复后才出现的 owner 补投一次终态事件，避免轮询等待。 */
  flushPending(agent) {
    for (const job of this.records.values()) {
      if (job.ownerId !== agent.id || job.announced || !isTerminal(job.status)) continue
      this.emit({
        type: 'settled',
        job: this.view(job),
        cause: job.settleCause ?? 'producer',
        awaited: false,
      }, agent)
      job.announced = true
      this.persist(job)
    }
  }

  /** 订阅入口：绑定访问方的 context，`{owners:'scope'}` 指向它所在的 scope。 */
  get events() {
    const registrar = this.ctx
    return { subscribe: (filter, listener) => this.hub.subscribe(registrar, filter, listener) }
  }

  start(spec) {
    const owner = this.resolveOwner(spec.owner)
    if (!this.servesOwner(owner)) {
      throw new JobError(
        'background jobs unavailable: no job controller serves this agent (load @deepseek-ai/dsh-tool-jobs in its composition)',
        'JOB_CONTROLLER_UNAVAILABLE',
      )
    }
    if (spec.kind.length === 0) throw new Error('invalid job kind: expected a non-empty string')
    if (spec.label.length === 0) throw new Error('invalid job label: expected a non-empty string')
    if (spec.outputLimitBytes !== undefined
      && (!Number.isSafeInteger(spec.outputLimitBytes) || spec.outputLimitBytes <= 0)) {
      throw new Error(`invalid outputLimitBytes: expected a positive safe integer, got ${JSON.stringify(spec.outputLimitBytes)}`)
    }
    if (owner !== undefined) this.ensureOwnerCleanup(owner)
    if (this.activeJobCount(owner) >= this.maxConcurrentJobsPerOwner) {
      throw new JobError(
        `background job limit reached for this owner (limit: ${this.maxConcurrentJobsPerOwner}); use job_kill to stop an unneeded job, wait for it to finish, then retry`,
        'JOB_LIMIT_REACHED',
      )
    }

    let id
    do {
      id = JobId(`${spec.kind}-${randomUUID().replaceAll('-', '').slice(0, 16)}`)
    } while (this.records.has(id) || this.store.has(id))

    const startedAt = Date.now()
    this.store.begin(id, {
      version: 1,
      id,
      kind: spec.kind,
      label: spec.label,
      ...owner !== undefined ? { owner: owner.id } : {},
      ...spec.toolCall !== undefined ? { toolCall: { ...spec.toolCall } } : {},
      ...spec.outputLimitBytes !== undefined ? { outputLimitBytes: spec.outputLimitBytes } : {},
      status: 'running',
      startedAt,
      cursor: 0,
      resultDelivered: false,
      announced: false,
    })

    const output = this.store.output(id)
    const job = {
      id,
      kind: spec.kind,
      label: spec.label,
      ownerId: owner?.id,
      ownerAgent: owner,
      outputLimitBytes: spec.outputLimitBytes,
      toolCall: spec.toolCall === undefined ? undefined : { ...spec.toolCall },
      status: 'running',
      progress: undefined,
      detail: undefined,
      result: undefined,
      resultDelivered: false,
      announced: false,
      killReason: undefined,
      settleCause: undefined,
      startedAt,
      finishedAt: undefined,
      cursor: 0,
      box: { jobId: id, directWrite: false, proc: undefined },
      output,
      total: 0,
      proc: undefined,
      cancel: undefined,
      waiters: new Set(),
      missed: 0,
      pump: undefined,
      settled: undefined,
      markSettled: undefined,
    }
    job.settled = new Promise((resolve) => { job.markSettled = resolve })

    const handle = {
      id,
      append: (text, options) => { this.append(job, text, options) },
      updateProgress: (line) => { this.updateProgress(job, line) },
    }
    let hooks
    try {
      hooks = runInJob(job.box, () => spec.run(handle))
    } catch (error) {
      this.store.discard(id)
      throw error
    }
    job.cancel = hooks.cancel.bind(hooks)

    this.records.set(id, job)
    this.recordSessionEvent(job)
    this.emit({ type: 'registered', job: this.view(job) }, owner)

    const producerDone = hooks.done.then(
      outcome => ({ outcome, producerReported: true }),
      (error) => {
        this.selfCtx.logger.warn(`dsh-jobs-durable: job ${id} producer done promise rejected (producer contract violation): ${String(error)}`)
        return { outcome: { status: 'failed', detail: String(error) }, producerReported: false }
      },
    )
    if (spec.output !== undefined && spec.output.length > 0 && spec.kind !== 'bash') {
      // bash 作业的输出由持久执行器直接写入文件，pump 会重复写入同一份字节。
      job.pump = this.startPump(job, spec.output, producerDone)
    }
    void producerDone.then(async ({ outcome, producerReported }) => {
      if (job.pump !== undefined) await job.pump.done
      this.settle(job, outcome, job.settleCause ?? 'producer', producerReported)
    })
    return id
  }

  list(caller) {
    return [...this.records.values()]
      .filter(job => job.ownerId === undefined || job.ownerId === caller)
      .map(job => this.view(job))
  }

  get(id, caller) {
    return this.view(this.expect(id, caller))
  }

  read(id, caller) {
    const job = this.expect(id, caller)
    job.output.sync()
    const read = job.output.readWindow(job.cursor, JOB_OUTPUT_WINDOW_BYTES)
    job.cursor = read.next
    job.total = read.next
    const result = isTerminal(job.status) && !job.resultDelivered ? job.result : undefined
    if (result !== undefined) job.resultDelivered = true
    this.persist(job)
    return { chunks: read.chunks, lossy: read.lossy, ...result !== undefined ? { result } : {}, job: this.view(job) }
  }

  readAt(id, from, caller) {
    const job = this.expect(id, caller)
    if (!Number.isSafeInteger(from) || from < 0) {
      throw new Error(`invalid output read offset: expected a non-negative safe integer, got ${JSON.stringify(from)}`)
    }
    job.output.sync()
    job.total = job.output.total
    return job.output.readWindow(from, JOB_OUTPUT_WINDOW_BYTES)
  }

  kill(id, caller, reason) {
    const job = this.expect(id, caller)
    if (isTerminal(job.status)) return 'already-finished'
    if (job.cancel !== undefined) job.cancel(reason)
    else if (job.proc !== undefined) killGroup(job.proc, this.graceMs)
    job.status = 'stopping'
    if (reason !== undefined) job.killReason = reason
    job.settleCause = 'kill'
    this.emit({ type: 'stopping', job: this.view(job) }, this.liveOwnerOf(job))
    return 'requested'
  }

  async wait(id, timeoutMs, caller, signal) {
    const job = this.expect(id, caller)
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new Error(`invalid wait timeout: expected a positive number of milliseconds, got ${JSON.stringify(timeoutMs)}`)
    }
    if (!isTerminal(job.status)) {
      if (signal?.aborted) throw waitAborted()
      await new Promise((resolve, reject) => {
        let done = false
        let timer
        const cleanup = () => {
          clearTimeout(timer)
          signal?.removeEventListener('abort', onAbort)
          job.waiters.delete(onSettled)
        }
        const onSettled = () => {
          if (done) return
          done = true
          cleanup()
          resolve()
        }
        const onAbort = () => {
          if (done) return
          done = true
          cleanup()
          reject(waitAborted())
        }
        timer = setTimeout(() => {
          if (done) return
          done = true
          cleanup()
          resolve()
        }, timeoutMs)
        job.waiters.add(onSettled)
        signal?.addEventListener('abort', onAbort, { once: true })
      })
    }
    return this.view(job)
  }

  remove(id, caller) {
    const job = this.expect(id, caller)
    if (!isTerminal(job.status)) {
      throw new Error(`job ${id} is still ${job.status}; kill it and wait for settlement before removing it`)
    }
    this.drop([job])
  }

  attachController(name) {
    const token = Symbol(name)
    return this.layers.effect(this.ctx, layer => layer.controllers.append(token), { label: 'jobs.attachController()' })
  }

  /** 解包 owner session 到活 Agent。 */
  resolveOwner(session) {
    if (session === undefined) return undefined
    const agents = this.selfCtx.get('agents')
    if (agents === undefined) {
      throw new JobError('background job ownership requires the agent registry (load @deepseek-ai/dsh-agent)', 'JOB_OWNER_REGISTRY_UNAVAILABLE')
    }
    const owner = agents.get(session)
    if (owner === undefined) {
      throw new JobError(`session "${session}" has no live agent (background job owner must be live)`, 'JOB_OWNER_NOT_LIVE')
    }
    return owner
  }

  /** 是否有已挂载的控制器能服务这个 owner。 */
  servesOwner(owner) {
    if (!this.layers.global.controllers.isEmpty()) return true
    return this.layers.chainLayers(owner === undefined ? undefined : scopeOf(owner.ctx))
      .some(layer => !layer.controllers.isEmpty())
  }

  /** 某个 owner 名下仍在运行的作业数。 */
  activeJobCount(owner) {
    let count = 0
    for (const job of this.records.values()) {
      if (job.ownerId === owner?.id && (job.status === 'running' || job.status === 'stopping')) count += 1
    }
    return count
  }

  /** 查一个作业并做访问围栏。 */
  expect(id, caller) {
    const job = this.records.get(id)
    if (job === undefined) throw new JobError(`unknown job ${id}`, 'JOB_NOT_FOUND')
    if (job.ownerId !== undefined && job.ownerId !== caller) {
      throw new JobError(`job ${job.id} belongs to another session`, 'JOB_FOREIGN_SESSION')
    }
    return job
  }

  /** 投影一份只读视图。 */
  view(job) {
    const paths = this.store.paths(job.id)
    return {
      id: job.id,
      kind: job.kind,
      label: job.label,
      ...job.ownerId !== undefined ? { owner: job.ownerId } : {},
      ...job.outputLimitBytes !== undefined ? { outputLimitBytes: job.outputLimitBytes } : {},
      status: job.status,
      ...job.progress !== undefined ? { progress: job.progress } : {},
      ...job.detail !== undefined ? { detail: job.detail } : {},
      startedAt: job.startedAt,
      ...job.finishedAt !== undefined ? { finishedAt: job.finishedAt } : {},
      output: {
        total: job.total,
        earliest: job.output.windowStart(JOB_OUTPUT_WINDOW_BYTES),
        spillPaths: [paths.o, paths.e],
      },
    }
  }

  /** 事件投递使用的活 Agent：恢复后的记录按 ownerId 现场解析。 */
  liveOwnerOf(job) {
    if (job.ownerAgent !== undefined) return job.ownerAgent
    if (job.ownerId === undefined) return undefined
    return this.selfCtx.get('agents')?.get(job.ownerId)
  }

  /** 向订阅者广播一条事件。 */
  emit(event, owner) {
    this.hub.emit(event, owner)
  }

  /** 广播输出推进。 */
  emitOutput(job) {
    this.emit({
      type: 'output',
      id: job.id,
      ...job.ownerId !== undefined ? { owner: job.ownerId } : {},
      total: job.total,
    }, this.liveOwnerOf(job))
  }

  /** 同步记录作业生命周期事件；失败只告警。 */
  recordSessionEvent(job, settlement) {
    const agent = this.liveOwnerOf(job)
    if (agent === undefined) return
    const data = {
      jobId: job.id,
      owner: job.ownerId,
      kind: job.kind,
      label: job.label,
      startedAt: job.startedAt,
      ...job.toolCall !== undefined ? { toolCall: job.toolCall } : {},
    }
    try {
      if (settlement === undefined) agent.session.append('job/registered', data)
      else agent.session.append('job/settled', { ...data, ...settlement })
    } catch (error) {
      this.selfCtx.logger.warn(`dsh-jobs-durable: failed to record lifecycle for ${job.id}: ${String(error)}`)
    }
  }

  /** 写入磁盘元数据。 */
  persist(job) {
    try {
      this.store.writeMeta(job.id, {
        version: 1,
        id: job.id,
        kind: job.kind,
        label: job.label,
        ...job.ownerId !== undefined ? { owner: job.ownerId } : {},
        ...job.toolCall !== undefined ? { toolCall: job.toolCall } : {},
        ...job.outputLimitBytes !== undefined ? { outputLimitBytes: job.outputLimitBytes } : {},
        status: job.status,
        ...job.progress !== undefined ? { progress: job.progress } : {},
        ...job.detail !== undefined ? { detail: job.detail } : {},
        startedAt: job.startedAt,
        ...job.finishedAt !== undefined ? { finishedAt: job.finishedAt } : {},
        cursor: job.cursor,
        ...job.result !== undefined ? { result: job.result } : {},
        resultDelivered: job.resultDelivered,
        announced: job.announced === true,
        ...job.killReason !== undefined ? { killReason: job.killReason } : {},
        ...job.settleCause !== undefined ? { settleCause: job.settleCause } : {},
      })
    } catch (error) {
      this.selfCtx.logger.warn(`dsh-jobs-durable: failed to persist ${job.id}: ${String(error)}`)
    }
  }

  /** producer 面：追加一段输出。 */
  append(job, text, options) {
    if (isTerminal(job.status)) {
      this.selfCtx.logger.warn(`dsh-jobs-durable: append to settled job ${job.id} dropped`)
      return
    }
    if (text.length === 0) return
    const bytes = job.output.appendText(options?.channel, text, options?.gapBefore === true)
    if (bytes === 0) return
    job.total = job.output.total
    if (this.records.has(job.id)) this.emitOutput(job)
  }

  /** producer 面：更新进度行。 */
  updateProgress(job, line) {
    if (isTerminal(job.status)) {
      this.selfCtx.logger.warn(`dsh-jobs-durable: progress update on settled job ${job.id} dropped`)
      return
    }
    job.progress = line
    if (this.records.has(job.id)) this.emit({ type: 'progress', job: this.view(job) }, job.ownerAgent)
  }

  /** 启动一个把 pull source 写进文件输出的泵。 */
  startPump(job, sources, until) {
    const states = sources.map(source => ({ source, cursor: 0 }))
    const drain = () => {
      if (job.box.directWrite) return
      for (const state of states) {
        if (state.failed) continue
        let read
        try {
          read = state.source.read(state.cursor)
        } catch (error) {
          this.selfCtx.logger.warn(`dsh-jobs-durable: output source for ${job.id} failed; its stream stops here: ${String(error)}`)
          state.failed = true
          continue
        }
        state.cursor = read.nextOffset
        if (read.text.length === 0) continue
        this.append(job, read.text, {
          ...state.source.channel !== undefined ? { channel: state.source.channel } : {},
          ...read.lossy ? { gapBefore: true } : {},
        })
      }
    }
    const done = (async () => {
      let settled = false
      let timer
      let wake
      const finish = () => {
        settled = true
        clearTimeout(timer)
        wake?.()
      }
      void until.then(finish, finish)
      while (!settled) {
        drain()
        await new Promise((resolve) => {
          wake = resolve
          timer = setTimeout(resolve, this.logPollMs)
          timer.unref?.()
        })
        wake = undefined
        timer = undefined
      }
      drain()
    })()
    return { done }
  }

  /** 记录一次结算并持久化。 */
  settle(job, outcome, cause, producerReported) {
    if (isTerminal(job.status)) return
    job.status = outcome.status
    if (outcome.status === 'killed' && job.killReason !== undefined) {
      job.detail = outcome.detail !== undefined ? `${outcome.detail}; ${job.killReason}` : job.killReason
    } else if (outcome.detail !== undefined) {
      job.detail = outcome.detail
    }
    job.progress = undefined
    job.result = outcome.result
    job.finishedAt = Date.now()
    job.output.sync()
    job.total = job.output.total
    this.recordSessionEvent(job, {
      finishedAt: job.finishedAt,
      status: outcome.status,
      cause,
      producerReported,
      ...job.detail !== undefined ? { detail: job.detail } : {},
    })
    const waiters = [...job.waiters]
    const awaited = waiters.length > 0
    const owner = this.liveOwnerOf(job)
    job.announced = false
    this.persist(job)
    job.waiters.clear()
    for (const resolveWait of waiters) resolveWait()
    job.markSettled()
    this.emit({ type: 'settled', job: this.view(job), cause, awaited }, owner)
    if (owner !== undefined) {
      job.announced = true
      this.persist(job)
    }
    this.emitOutput(job)
  }

  /** 从记录集中移除并删除磁盘目录。 */
  drop(jobs) {
    for (const job of jobs) {
      this.records.delete(job.id)
      this.store.discard(job.id)
      this.emit({ type: 'removed', job: this.view(job) }, job.ownerAgent)
    }
  }

  /** 挂上 owner 生命期清理。 */
  ensureOwnerCleanup(owner) {
    if (this.ownerCleanups.has(owner)) return
    const detach = owner.ctx.effect(() => async () => {
      this.ownerCleanups.delete(owner)
      await this.disposeOwned(owner)
    }, 'jobs.ownerCleanup()')
    this.ownerCleanups.set(owner, detach)
  }

  /** owner 销毁：临时作业照旧取消并丢弃，进程型作业留下继续运行。 */
  async disposeOwned(owner) {
    const owned = [...this.records.values()].filter(job => job.ownerAgent === owner)
    const ephemeral = owned.filter(job => !this.isDurable(job))
    this.cancelForTeardown(ephemeral, 'owner disposed')
    await Promise.all(ephemeral.map(job => job.settled))
    this.drop(ephemeral)
    for (const job of owned) {
      if (this.isDurable(job) && !isTerminal(job.status)) job.ownerAgent = undefined
    }
  }

  /** 服务销毁：停表、取消临时作业，进程型作业留在原处等待下次认领。 */
  async disposeAll() {
    clearInterval(this.timer)
    const all = [...this.records.values()]
    const ephemeral = all.filter(job => !this.isDurable(job))
    this.cancelForTeardown(ephemeral, 'jobs service disposed')
    await Promise.all(ephemeral.map(job => job.settled))
    // 只持久化会跨重启的记录；临时作业的目录随着 drop 一起删除。
    for (const job of all) {
      if (this.isDurable(job)) this.persist(job)
    }
    this.drop(ephemeral)
    const cleanups = [...this.ownerCleanups.values()]
    this.ownerCleanups.clear()
    await Promise.all(cleanups.map(cleanup => Promise.resolve(cleanup())))
  }

  /** 销毁期取消：逐条包含异常。 */
  cancelForTeardown(jobs, reason) {
    for (const job of jobs) {
      if (isTerminal(job.status)) continue
      job.settleCause = 'teardown'
      try {
        job.cancel?.(reason)
        job.status = 'stopping'
        this.emit({ type: 'stopping', job: this.view(job) }, this.liveOwnerOf(job))
      } catch (error) {
        const detail = `cancel threw during teardown; work may be orphaned: ${String(error)}`
        this.selfCtx.logger.warn(`dsh-jobs-durable: cancel of ${job.id} threw during teardown; record forced failed: ${String(error)}`)
        this.settle(job, { status: 'failed', detail }, 'teardown', false)
      }
    }
  }

  /** 作业是否由持久执行器接管了独立进程。 */
  isDurable(job) {
    if (job.proc === undefined && job.box.proc !== undefined) job.proc = job.box.proc
    return job.kind === 'bash' && job.proc !== undefined
  }

  /** 定时器：推进输出偏移并判定进程存活。 */
  poll() {
    for (const job of this.records.values()) {
      if (isTerminal(job.status)) continue
      if (job.kind !== 'bash') continue
      if (job.proc === undefined && job.box.proc !== undefined) job.proc = job.box.proc
      if (job.proc === undefined) continue
      job.output.sync()
      const total = job.output.total
      if (total > job.total) {
        job.total = total
        this.emitOutput(job)
      }
      if (isAlive(job.proc.pid)) {
        job.missed = 0
      } else if (++job.missed >= 2) {
        this.settleFromExit(job, job.proc)
      }
    }
  }

  /** 进程已消失：用退出记录结算，并保留「本次启动期间被请求终止」的事实。 */
  settleFromExit(job, proc) {
    const exit = this.store.readExit(job.id)
    const killed = job.settleCause === 'kill' || job.settleCause === 'teardown'
    if (exit !== undefined && Number.isFinite(exit.code)) {
      const code = exit.code
      const signalled = code > 128
      this.settle(job, {
        status: signalled || killed ? 'killed' : 'completed',
        detail: signalled ? `exit code: ${code} (signal ${code - 128})` : `exit code: ${code}`,
      }, job.settleCause ?? 'producer', false)
      return
    }
    if (killed) {
      this.settle(job, { status: 'killed', detail: 'signal: SIGTERM' }, job.settleCause ?? 'kill', false)
      return
    }
    this.settle(
      job,
      { status: 'failed', detail: `process ended while the harness was down${proc !== undefined ? '' : ' (no process record)'}` },
      job.settleCause ?? 'producer',
      false,
    )
  }

  /** 开机认领：运行中的进程作业接回；已终态的进程作业保留记录；其余丢弃。 */
  restore() {
    for (const id of this.store.listIds()) {
      const meta = this.store.readMeta(id)
      if (meta === undefined) {
        this.store.discard(id)
        continue
      }
      const proc = this.store.readProc(id)
      if (meta.kind !== 'bash' || proc === undefined) {
        this.store.discard(id)
        continue
      }
      if (meta.status === 'running') {
        const job = this.restoredRecord(meta, proc, false)
        this.records.set(id, job)
        if (!matchesIdentity(proc)) this.settleFromExit(job, proc)
        continue
      }
      const age = Date.now() - (meta.finishedAt ?? meta.startedAt ?? 0)
      if (age > this.recordRetentionMs) {
        this.store.discard(id)
        continue
      }
      this.records.set(id, this.restoredRecord(meta, proc, true))
    }
  }

  /** 由磁盘事实重建一条记录；终态记录直接置为已结算。 */
  restoredRecord(meta, proc, terminal) {
    const output = this.store.output(meta.id)
    const job = {
      id: meta.id,
      kind: meta.kind,
      label: meta.label,
      ownerId: meta.owner,
      ownerAgent: undefined,
      outputLimitBytes: meta.outputLimitBytes,
      toolCall: meta.toolCall,
      status: terminal ? meta.status : 'running',
      progress: undefined,
      detail: meta.detail,
      result: meta.result,
      resultDelivered: meta.resultDelivered === true,
      announced: terminal ? meta.announced !== false : false,
      killReason: meta.killReason,
      settleCause: meta.settleCause,
      startedAt: meta.startedAt,
      finishedAt: terminal ? meta.finishedAt : undefined,
      cursor: meta.cursor ?? 0,
      box: { jobId: meta.id, directWrite: true, proc },
      output,
      total: output.total,
      proc,
      cancel: undefined,
      waiters: new Set(),
      missed: 0,
      pump: undefined,
      settled: undefined,
      markSettled: undefined,
    }
    job.settled = new Promise((resolve) => { job.markSettled = resolve })
    if (terminal) job.markSettled()
    return job
  }
}

export default DurableJobRegistry
