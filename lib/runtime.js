/**
 * 从运行中的 dsh 安装解析插件依赖。
 *
 * 本地 link 安装的 bundle 不在 profile 的 node_modules 里，裸包名解析不到 dsh
 * 自带包；按 `DSH_INSTALL_DIR` 定位安装目录可以保证加载的是宿主正在用的同一份
 * 实现（同一模块实例），不会引入第二份 Service 基类。
 */

import { realpathSync } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'
import { pathToFileURL } from 'node:url'

/** 由 `dsh` 启动器写入的安装目录；缺省时从 argv 里的 bin 路径反推。 */
function installRoot() {
  const configured = process.env.DSH_INSTALL_DIR
  if (configured !== undefined && configured.length > 0) return configured
  const bin = process.argv[1]
  if (bin !== undefined && /[\\/]bin[\\/]dsh$/.test(bin)) {
    return dirname(dirname(realpathSync(bin)))
  }
  throw new Error('dsh-jobs-durable: cannot locate the dsh installation (DSH_INSTALL_DIR is unset)')
}

const require$ = createRequire(join(installRoot(), 'package.json'))

/**
 * 加载一个随 dsh 发布的包。
 * @param {string} specifier 包名。
 * @returns {Promise<Record<string, unknown>>} 该包的模块命名空间。
 */
export function dshImport(specifier) {
  return import(pathToFileURL(require$.resolve(specifier)).href)
}
