/**
 * 持久作业存储：作业目录、原子 meta、分块输出索引，以及注册表与执行器之间的
 * 作业上下文（AsyncLocalStorage）。
 *
 * stdout、stderr、log 三种流各写一个文件；`index.jsonl` 按到达顺序记录每个分块
 * 的绝对偏移、所属文件、文件内偏移、长度与通道。绝对偏移是模型游标的唯一坐标，
 * 跨重启不变；读取窗口在读取时计算，不改写文件，已发出的偏移永不改变。
 */

import { AsyncLocalStorage } from 'node:async_hooks'
import {
  appendFileSync, closeSync, existsSync, mkdirSync, openSync, readFileSync, readSync, readdirSync, renameSync,
  rmSync, statSync, writeFileSync,
} from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'

/** 作业上下文：`jobId` 固定，`directWrite` 由持久执行器接管进程后置位。 */
const jobScope = new AsyncLocalStorage()

/** 流键到通道名的映射；stdout 不带通道字段，与出厂的 chunk 形状一致。 */
const CHANNELS = { o: undefined, e: 'stderr', l: 'log' }

/**
 * 在作业上下文中同步执行一条 producer 启动函数。上下文对象对生产者可见，
 * 执行器在其中登记接管事实（`directWrite`、`proc`）。
 * @param {{jobId: string}} box 注册表创建的上下文对象。
 * @param {() => unknown} fn producer 的启动函数。
 * @returns 启动函数的返回值。
 */
export function runInJob(box, fn) {
  return jobScope.run(box, fn)
}

/** 当前异步上下文所属的作业，未处于作业启动栈内时为 undefined。 */
export function currentJob() {
  return jobScope.getStore()
}

/**
 * 文件末尾若不完整 UTF-8 序列，返回可安全解码的长度。
 * @param {string} file 文件路径。
 * @param {number} size 文件字节数。
 * @returns {number} 可索引的末尾偏移。
 */
function safeEnd(file, size) {
  if (size === 0) return 0
  const width = Math.min(4, size)
  const tail = Buffer.alloc(width)
  const fd = openSync(file, 'r')
  try {
    readSync(fd, tail, 0, width, size - width)
  } finally {
    closeSync(fd)
  }
  let index = width - 1
  let continuations = 0
  while (index >= 0 && (tail[index] & 0xC0) === 0x80) {
    index -= 1
    continuations += 1
  }
  if (index < 0) return size
  const lead = tail[index]
  const expected = lead >= 0xF0 ? 4 : lead >= 0xE0 ? 3 : lead >= 0xC0 ? 2 : 1
  const start = size - (1 + continuations)
  return expected > 1 + continuations ? Math.max(0, start) : size
}

/**
 * 一个作业的输出：三种流的物理文件加上一条持久化分块索引。
 *
 * 分块在每次同步时按流追加，因此同一轮同步内的跨流顺序是"先出现的流先入索引"，
 * 与出厂拉取式 pump 的跨源重排界限一致。索引行形如
 * `{"a":绝对偏移,"f":"o|e|l","o":文件偏移,"n":长度,"c":通道,"g":断档}`。
 */
class ChunkedOutput {
  /**
   * @param {{o: string, e: string, l: string, index: string}} paths 四个文件路径。
   */
  constructor(paths) {
    this.paths = paths
    /** @type {Array<{a: number, f: 'o'|'e'|'l', o: number, n: number, c?: string, g?: true}>} */
    this.entries = []
    this.total = 0
    this.earliest = 0
    this.loaded = false
  }

  /** 读取分块索引；缺失或末行损坏时从已解析的前缀继续。 */
  load() {
    if (this.loaded) return this
    this.loaded = true
    let raw
    try {
      raw = readFileSync(this.paths.index, 'utf8')
    } catch (error) {
      if (error?.code === 'ENOENT') return this
      throw error
    }
    for (const line of raw.split('\n')) {
      if (line.length === 0) continue
      let entry
      try {
        entry = JSON.parse(line)
      } catch {
        // 崩溃可能留下半行；前面的索引行仍然有效。
        break
      }
      this.entries.push(entry)
      this.total = entry.a + entry.n
    }
    this.earliest = this.entries[0]?.a ?? this.total
    return this
  }

  /** 某个流已被索引的字节数。 */
  covered(key) {
    let covered = 0
    for (const entry of this.entries) {
      if (entry.f !== key) continue
      const end = entry.o + entry.n
      if (end > covered) covered = end
    }
    return covered
  }

  /** 文件当前字节数。 */
  fileSize(key) {
    const stat = statSync(this.paths[key], { throwIfNoEntry: false })
    return stat === undefined ? 0 : stat.size
  }

  /**
   * 把三个流中尚未索引的尾部追加进索引。子进程直接写文件，因此这里只处理
   * 已落盘且以完整 UTF-8 序列结尾的部分。
   * @returns {boolean} 索引是否增长。
   */
  sync() {
    let changed = false
    for (const key of /** @type {const} */ (['o', 'e', 'l'])) {
      const size = safeEnd(this.paths[key], this.fileSize(key))
      const covered = this.covered(key)
      if (size <= covered) continue
      this.#appendEntry(key, covered, size - covered)
      changed = true
    }
    return changed
  }

  /**
   * 追加一段由 pump 写出的文本（非进程作业的路径）。
   * @param {string|undefined} channel 通道：undefined=stdout，'stderr'，'log'。
   * @param {string} text 追加内容。
   * @param {boolean} gapBefore 前一段是否被源端丢弃。
   * @returns {number} 写入字节数。
   */
  appendText(channel, text, gapBefore = false) {
    if (text.length === 0) return 0
    const key = channel === 'stderr' ? 'e' : channel === 'log' ? 'l' : 'o'
    const bytes = Buffer.from(text, 'utf8')
    const offset = this.fileSize(key)
    appendFileSync(this.paths[key], bytes)
    this.#appendEntry(key, offset, bytes.length, gapBefore)
    return bytes.length
  }

  /**
   * 当前可见窗口的起点：读取时只暴露最近 `windowBytes` 字节，文件本身不裁剪。
   * 起点落在 UTF-8 字符中间时前移到下一个字符起点，保证窗口不超过上限。
   * @param {number} windowBytes 可见窗口上限。
   * @returns {number} 可见窗口的绝对起点。
   */
  windowStart(windowBytes) {
    if (windowBytes <= 0) return this.total
    const cut = Math.max(this.earliest, this.total - windowBytes)
    if (cut >= this.total) return this.total
    const entry = this.entries.find(item => item.a + item.n > cut)
    if (entry === undefined) return cut
    return entry.a + this.#skipContinuations(entry, Math.max(0, cut - entry.a))
  }

  /**
   * 读取最近 `windowBytes` 字节内的输出；不推进游标、不改写文件。
   * `from` 早于窗口起点时返回窗口内全部内容并标记 lossy。
   * @param {number} from 绝对字节偏移。
   * @param {number} windowBytes 可见窗口上限。
   * @returns {{chunks: Array<{at: number, text: string, channel?: string, gapBefore?: true}>, next: number, lossy: boolean}}
   */
  readWindow(from, windowBytes) {
    const windowStart = this.windowStart(windowBytes)
    const start = Math.max(from, windowStart)
    const chunks = []
    if (start < this.total) {
      for (const entry of this.entries) {
        if (entry.a + entry.n <= start) continue
        let skip = Math.max(0, start - entry.a)
        if (skip > 0) skip = this.#skipContinuations(entry, skip)
        if (skip >= entry.n) continue
        const text = this.#readEntryRange(entry, skip, entry.n - skip)
        if (text.length === 0) continue
        chunks.push({
          at: entry.a + skip,
          text,
          ...entry.c !== undefined ? { channel: entry.c } : {},
          ...entry.g !== undefined && skip === 0 ? { gapBefore: true } : {},
        })
      }
    }
    return { chunks, next: this.total, lossy: from < windowStart }
  }

  /** 在文件内把偏移前移到同一字符的下一个 UTF-8 字符起点。 */
  #skipContinuations(entry, skip) {
    if (skip <= 0 || skip >= entry.n) return Math.max(0, Math.min(skip, entry.n))
    let at = skip
    const probe = Buffer.alloc(Math.min(4, entry.n - at))
    const fd = openSync(this.paths[entry.f], 'r')
    try {
      readSync(fd, probe, 0, probe.length, entry.o + at)
    } finally {
      closeSync(fd)
    }
    let index = 0
    while (index < probe.length && (probe[index] & 0xC0) === 0x80) {
      at += 1
      index += 1
    }
    return at
  }

  /** 读取一个分块中 `[skip, skip + length)` 的文本。 */
  #readEntryRange(entry, skip, length) {
    const buffer = Buffer.alloc(length)
    const fd = openSync(this.paths[entry.f], 'r')
    try {
      readSync(fd, buffer, 0, length, entry.o + skip)
    } finally {
      closeSync(fd)
    }
    return buffer.toString('utf8')
  }

  /** 追加一条索引并原子落盘。 */
  #appendEntry(key, offset, length, gapBefore = false) {
    const entry = {
      a: this.total,
      f: key,
      o: offset,
      n: length,
      ...CHANNELS[key] !== undefined ? { c: CHANNELS[key] } : {},
      ...gapBefore ? { g: true } : {},
    }
    appendFileSync(this.paths.index, JSON.stringify(entry) + '\n')
    this.entries.push(entry)
    this.total = entry.a + entry.n
    if (this.entries.length === 1) this.earliest = entry.a
    return entry
  }
}

/** 一个 profile 的作业目录。 */
export class JobStore {
  /** @param {string} root 作业根目录。 */
  constructor(root) {
    this.root = root
    mkdirSync(root, { recursive: true })
    this.outputs = new Map()
    this.meta = new Map()
  }

  /** 作业目录。 */
  dir(id) {
    return join(this.root, id)
  }

  /** 三种流的路径与索引路径。 */
  paths(id) {
    const dir = this.dir(id)
    return { o: join(dir, 'out.log'), e: join(dir, 'err.log'), l: join(dir, 'log.log'), index: join(dir, 'index.jsonl') }
  }

  /** stdout 文件路径。 */
  outPath(id) {
    return this.paths(id).o
  }

  /** stderr 文件路径。 */
  errPath(id) {
    return this.paths(id).e
  }

  /** 退出码记录路径。 */
  exitPath(id) {
    return join(this.dir(id), 'exit.json')
  }

  /** 进程事实路径。 */
  procPath(id) {
    return join(this.dir(id), 'proc.json')
  }

  /** 作业的输出索引（按 id 缓存，懒加载）。 */
  output(id) {
    let output = this.outputs.get(id)
    if (output === undefined) {
      output = new ChunkedOutput(this.paths(id)).load()
      this.outputs.set(id, output)
    }
    return output
  }

  /** 建立作业目录、空输出文件与初始 meta。 */
  begin(id, meta) {
    mkdirSync(this.dir(id), { recursive: true })
    for (const key of /** @type {const} */ (['o', 'e', 'l'])) writeFileSync(this.paths(id)[key], '')
    writeFileSync(this.paths(id).index, '')
    this.writeMeta(id, meta)
    this.outputs.delete(id)
    this.output(id)
  }

  /** 删除一个作业目录及其缓存。 */
  discard(id) {
    this.outputs.delete(id)
    this.meta.delete(id)
    rmSync(this.dir(id), { recursive: true, force: true })
  }

  /** 读 meta；不存在时返回 undefined。 */
  readMeta(id) {
    if (this.meta.has(id)) return this.meta.get(id)
    const meta = this.#readJson(this.dir(id) + '/meta.json')
    if (meta !== undefined) this.meta.set(id, meta)
    return meta
  }

  /** 原子写 meta。 */
  writeMeta(id, meta) {
    this.meta.set(id, meta)
    const target = this.dir(id) + '/meta.json'
    const temp = `${target}.${process.pid}.tmp`
    writeFileSync(temp, JSON.stringify(meta))
    renameSync(temp, target)
  }

  /** 读进程事实。 */
  readProc(id) {
    return this.#readJson(this.procPath(id))
  }

  /** 写进程事实。 */
  writeProc(id, proc) {
    const target = this.procPath(id)
    const temp = `${target}.${process.pid}.tmp`
    writeFileSync(temp, JSON.stringify(proc))
    renameSync(temp, target)
  }

  /** 读退出记录。 */
  readExit(id) {
    return this.#readJson(this.exitPath(id))
  }

  /** 已存在的作业 id，按目录修改时间从早到晚排列。 */
  listIds() {
    const entries = readdirSync(this.root, { withFileTypes: true }).filter(entry => entry.isDirectory())
    return entries
      .map(entry => ({ id: entry.name, mtime: statSync(join(this.root, entry.name)).mtimeMs }))
      .sort((a, b) => a.mtime - b.mtime)
      .map(entry => entry.id)
  }

  /** 目录是否存在。 */
  has(id) {
    return existsSync(this.dir(id))
  }

  #readJson(file) {
    try {
      return JSON.parse(readFileSync(file, 'utf8'))
    } catch (error) {
      if (error?.code === 'ENOENT') return undefined
      throw error
    }
  }
}

/** 进程内的共享存储；两个插件按各自生命期初始化同一条路径。 */
let shared

/** 配置共享存储根目录；重复调用只更新路径。 */
export function configureStore(root) {
  if (shared === undefined || shared.root !== root) shared = new JobStore(root)
  return shared
}

/** 取共享存储；未配置时落到 `$DSH_HOME/storages/jobs`。 */
export function getStore() {
  if (shared === undefined) {
    const home = process.env.DSH_HOME ?? join(homedir(), '.dsh')
    shared = new JobStore(join(home, 'storages', 'jobs'))
  }
  return shared
}
