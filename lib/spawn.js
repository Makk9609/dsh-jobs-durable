/**
 * detached 进程的启动与身份校验。
 *
 * 进程由 `/bin/sh` 作为 runner 拉起：runner 属于独立进程组（`detached`），
 * 因此 harness 退出时不会被其 teardown 波及；runner 在命令结束后把退出码写入
 * `exit.json`，于是 harness 不在场时结束的作业仍能读到退出状态。
 */

import { execFileSync, spawn } from 'node:child_process'
import { readFileSync } from 'node:fs'

/** runner 源码：`$0` 是退出码文件，`$@` 是被拉起的 argv。 */
const RUNNER = 'rc=0; "$@" || rc=$?; printf \'{"code":%s}\' "$rc" > "$0"; exit "$rc"'

/**
 * 读取进程启动时间，用作 PID 复用判据。
 *
 * Linux 读 `/proc/<pid>/stat`，其他平台问 `ps`；两者都不可用时返回 undefined，
 * 身份校验退化为「确认被信号目标仍然存活」。
 * @param {number} pid 进程号。
 * @returns {string|undefined} 同一进程始终相同的启动时间串。
 */
function processStart(pid) {
  if (process.platform === 'linux') {
    try {
      const stat = readFileSync(`/proc/${pid}/stat`, 'utf8')
      // 第 22 个字段是启动时刻；进程名可能含空格，从最后一个 ')' 之后开始数。
      const fields = stat.slice(stat.lastIndexOf(')') + 2).split(' ')
      return `proc:${fields[19]}`
    } catch {
      return undefined
    }
  }
  try {
    const out = execFileSync('ps', ['-p', String(pid), '-o', 'lstart='], {
      encoding: 'utf8',
      env: { ...process.env, LC_ALL: 'C' },
    })
    const text = out.trim()
    return text.length === 0 ? undefined : `ps:${text}`
  } catch {
    return undefined
  }
}

/**
 * 进程是否仍存活（只看 PID；发给它信号之前必须再比对启动时间）。
 * @param {number} pid 进程号。
 * @returns {boolean}
 */
export function isAlive(pid) {
  try {
    process.kill(pid, 0)
    return true
  } catch (error) {
    return error?.code === 'EPERM'
  }
}

/**
 * 进程身份是否仍是当初被记录的那个。启动时间不可观测时只确认存活。
 * @param {{pid: number, start?: string|null}} proc 记录下来的进程事实。
 * @returns {boolean}
 */
export function matchesIdentity(proc) {
  if (!isAlive(proc.pid)) return false
  if (proc.start === undefined || proc.start === null) return true
  return processStart(proc.pid) === proc.start
}

/**
 * 启动一个 detached 作业进程。
 * @param {object} options
 * @param {readonly string[]} options.argv 真正要执行的 argv（可能已被沙箱包装）。
 * @param {string} options.cwd 工作目录。
 * @param {NodeJS.ProcessEnv} options.env 子进程环境。
 * @param {number} options.outFd 已打开的 stdout 文件描述符。
 * @param {number} options.errFd 已打开的 stderr 文件描述符。
 * @param {string} options.exitPath 退出码文件路径。
 * @returns {{child: import('node:child_process').ChildProcess, pid: number, start: string|null}}
 */
export function spawnDetached({ argv, cwd, env, outFd, errFd, exitPath }) {
  const child = spawn('/bin/sh', ['-c', RUNNER, exitPath, ...argv], {
    cwd,
    env,
    detached: true,
    stdio: ['ignore', outFd, errFd],
    windowsHide: true,
  })
  if (child.pid === undefined) throw new Error('dsh-jobs-durable: the runner produced no pid')
  return { child, pid: child.pid, start: processStart(child.pid) ?? null }
}

/**
 * 结束整个进程组；身份不符时绝不发信号。
 * @param {{pid: number, start?: string|null}} proc 记录的进程事实。
 * @param {number} graceMs SIGTERM 到 SIGKILL 的宽限。
 * @returns {boolean} 是否发出了终止信号。
 */
export function killGroup(proc, graceMs) {
  if (!matchesIdentity(proc)) return false
  try {
    process.kill(-proc.pid, 'SIGTERM')
  } catch {
    return false
  }
  const timer = setTimeout(() => {
    if (!isAlive(proc.pid)) return
    try {
      process.kill(-proc.pid, 'SIGKILL')
    } catch {
      // 进程组已经消失。
    }
  }, graceMs)
  timer.unref?.()
  return true
}
