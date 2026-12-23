/**
 * 持久 bash 执行器（`ctx.shell`）。
 *
 * 在作业启动栈内的调用改为由插件自己拉起 detached 进程：stdout 与 stderr 分别
 * 写入作业目录的两个文件，进程组独立于 harness，harness 退出不会波及它。前台
 * 调用与普通上下文完全交给 `SandboxBashExecutor`，沙箱、超时、spill、结果映射
 * 保持原样。
 */

import { closeSync, openSync, readFileSync, statSync } from 'node:fs'
import { dshImport } from '../lib/runtime.js'
import { currentJob, getStore } from '../lib/store.js'
import { killGroup, spawnDetached } from '../lib/spawn.js'

// 宿主安装里的同一份实现，避免出现第二份执行器基类。
const { default: SandboxBashExecutor } = await dshImport('@deepseek-ai/dsh-bash-sandbox')
const { ENV_OVERRIDES } = await dshImport('@deepseek-ai/dsh-bash-local')
const { scrubbedParentEnv } = await dshImport('@deepseek-ai/dsh-subprocess')
const { classifyRunnerFailure, matchesSignature } = await dshImport('@deepseek-ai/dsh-sandbox')

/**
 * 读取一个文件尾部并解码；文件不存在时返回空。
 * @param {string} path 文件路径。
 * @param {number} maxBytes 保留的尾部上限。
 * @returns {{text: string, truncated: boolean}}
 */
function tailOf(path, maxBytes) {
  const stat = statSync(path, { throwIfNoEntry: false })
  if (stat === undefined || stat.size === 0) return { text: '', truncated: false }
  const buffer = readFileSync(path)
  const truncated = buffer.length > maxBytes
  const slice = truncated ? buffer.subarray(buffer.length - maxBytes) : buffer
  return { text: slice.toString('utf8'), truncated }
}

/**
 * 从文件偏移开始读取到文件末尾（非消费型观察读取）。
 * @param {string} path 文件路径。
 * @param {number} from 文件内字节偏移。
 * @returns {{text: string, nextOffset: number, lossy: boolean}}
 */
function readFrom(path, from) {
  const stat = statSync(path, { throwIfNoEntry: false })
  if (stat === undefined) return { text: '', nextOffset: from, lossy: false }
  if (from >= stat.size) return { text: '', nextOffset: stat.size, lossy: false }
  const buffer = readFileSync(path).subarray(from)
  return { text: buffer.toString('utf8'), nextOffset: stat.size, lossy: false }
}

/**
 * 在作业上下文中把命令交给 detached runner。
 *
 * @param {import('@deepseek-ai/dsh-shell').ShellExecutor} executor 执行器实例。
 * @param {import('@deepseek-ai/dsh-shell').ShellExecSpec} spec 已解析的执行规格。
 * @param {{jobId: string, directWrite: boolean, proc?: object}} box 作业上下文。
 * @returns {Promise<import('@deepseek-ai/dsh-shell').ShellExecution>}
 */
async function runDurable(executor, spec, box) {
  const store = getStore()
  const jobId = box.jobId
  const policy = spec.sandboxPolicy
  const plainArgv = ['bash', '-c', spec.command]
  let confined
  if (policy !== undefined && policy.mode !== 'danger-full-access') {
    confined = await executor.ctx.sandbox.confine(plainArgv, { ...policy, mode: policy.mode }, spec.signal)
    spec.signal?.throwIfAborted()
  }
  const argv = confined?.argv ?? plainArgv
  const env = { ...scrubbedParentEnv(), ...ENV_OVERRIDES, ...spec.env, ...spec.dshEnv }
  const outPath = store.outPath(jobId)
  const errPath = store.errPath(jobId)
  const exitPath = store.exitPath(jobId)
  const outFd = openSync(outPath, 'a')
  const errFd = openSync(errPath, 'a')
  let spawned
  try {
    spawned = spawnDetached({ argv, cwd: spec.workdir, env, outFd, errFd, exitPath })
  } finally {
    closeSync(outFd)
    closeSync(errFd)
  }
  const proc = { pid: spawned.pid, start: spawned.start, exitPath }
  // 进程不参与宿主的事件循环引用计数：任务结束后 harness 立即退出，作业继续跑。
  spawned.child.unref()
  box.proc = proc
  box.directWrite = true
  try {
    store.writeProc(jobId, proc)
  } catch (error) {
    executor.ctx.logger.warn(`dsh-jobs-durable: failed to record the process of ${jobId}: ${String(error)}`)
  }

  const child = spawned.child
  const stdoutLimit = spec.stdoutMaxBytes
  const stderrLimit = executor.config.maxOutputBytes.get()
  let consumeStdout = 0
  let consumeStderr = 0
  let resultPromise
  let finalStdout = { text: '', truncated: false }
  let finalStderr = { text: '', truncated: false }
  let resolveDone
  const done = new Promise((resolve) => { resolveDone = resolve })
  const procHandle = {
    status: 'running',
    exitCode: null,
    signal: null,
    done,
    observed: {
      stdout: { readFrom: from => readFrom(outPath, from) },
      stderr: { readFrom: from => readFrom(errPath, from) },
    },
    readOutput: () => {
      const out = readFrom(outPath, consumeStdout)
      consumeStdout = out.nextOffset
      const err = readFrom(errPath, consumeStderr)
      consumeStderr = err.nextOffset
      const separator = out.text.length > 0 && !out.text.endsWith('\n') ? '\n' : ''
      return {
        delta: out.text + (err.text.length > 0 ? `${separator}[stderr]\n${err.text}` : ''),
        lossy: out.lossy || err.lossy,
      }
    },
    kill: () => {
      if (procHandle.status !== 'running') return false
      return killGroup(proc, executor.config.graceMs.get())
    },
    result: () => {
      resultPromise ??= done.then(() => ({
        exitCode: procHandle.exitCode,
        signal: procHandle.signal,
        timedOut: false,
        aborted: spec.signal?.aborted === true,
        timeoutMs: spec.timeoutMs,
        stdout: finalStdout,
        stderr: finalStderr,
        ...procHandle.sandbox !== undefined ? { sandbox: procHandle.sandbox } : {},
      }))
      return resultPromise
    },
  }

  const onAbort = () => { procHandle.kill() }
  spec.signal?.addEventListener('abort', onAbort, { once: true })

  child.on('error', (error) => {
    executor.ctx.logger.warn(`dsh-jobs-durable: job ${jobId} runner failed: ${String(error)}`)
    procHandle.status = 'killed'
    resolveDone()
  })
  child.on('close', (code, signal) => {
    spec.signal?.removeEventListener('abort', onAbort)
    // 记录可能在结果被读取前就被移除（前台调用不把 id 交给模型），
    // 因此退出时的两条流快照是唯一可靠来源。
    finalStdout = tailOf(outPath, stdoutLimit)
    finalStderr = tailOf(errPath, stderrLimit)
    procHandle.status = signal !== null || spec.signal?.aborted === true ? 'killed' : 'completed'
    procHandle.exitCode = code
    procHandle.signal = signal
    if (confined !== undefined) {
      const stderrTail = finalStderr.text.length > 8192 ? finalStderr.text.slice(-8192) : finalStderr.text
      const runnerFailed = classifyRunnerFailure(code, stderrTail, confined.runnerFailureRules) !== undefined
      procHandle.sandbox = {
        mode: policy.mode,
        denied: !runnerFailed && matchesSignature(code, stderrTail, confined.denialSignatures),
        enforcement: confined.enforcement,
        ...runnerFailed ? { runnerFailed } : {},
      }
    }
    resolveDone()
  })

  return procHandle
}

/** 持久 bash 执行器：只在作业启动栈内接管进程。 */
export class DurableBashExecutor extends SandboxBashExecutor {
  async execute(spec) {
    const box = currentJob()
    if (box === undefined || spec.onExpiry !== 'none' || spec.stdin !== undefined) {
      return super.execute(spec)
    }
    spec.signal?.throwIfAborted()
    return runDurable(this, spec, box)
  }
}

export default DurableBashExecutor
