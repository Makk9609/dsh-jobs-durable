# 交接手册

## 是什么

一个 bundle 装齐持久作业的两部分：

| 行 | 本包 |
|---|---|
| `jobs` | `dsh-jobs-durable/jobs`（`ctx.jobs`） |
| `bash-sandbox` | `dsh-jobs-durable/bash`（`ctx.shell`） |

目标：Bash 后台作业跨 harness 重启继续运行，原 jobId 可读、可终止，完成或失败时唤醒
已经结束本轮的 agent。装配看 `cordis.patch.yml`，用户可见的行为看 `README.md`。

## 结构

- `jobs/index.js` 持久注册表，契约同 `@deepseek-ai/dsh-jobs` 的 `JobRegistry`；启动时恢复作业并补投未宣布的终态事件。
- `bash/index.js` 执行器，只在作业启动栈内接管进程，其余调用全交回 `super.execute()`。
- `lib/store.js` 作业目录、原子 meta、分块输出索引（绝对偏移的唯一来源）。日志文件是完整输出，读取时计算最近 256 KiB 窗口；不做物理裁剪。
- `lib/spawn.js` detached 启动、进程身份校验、按进程组终止。
- `lib/runtime.js` 按 `DSH_INSTALL_DIR` 加载宿主同款包。两个入口必须用它：本包以 `link:` 安装，裸 import 解析不到 dsh 自带包。
- `jobs/icon.svg`、`bash/icon.svg` 与各自 locale 一起展示组件身份；根图标和 locale 是 bundle 身份。

## 不变量（改动前必读）

1. jobId 与输出绝对偏移是模型游标，跨重启不变。`index.jsonl` 是偏移空间的唯一来源，物理文件只是字节容器；读与结算前先 `output.sync()`。读取窗口在读取时计算；不要新增日志上限或物理裁剪。
2. 恢复出来的记录没有 Agent。事件投递一律走 `liveOwnerOf(job)`，否则 web 里按 preset 作用域订阅的 `tool-jobs` 收不到，模型不会被唤起。
3. 进程型作业在 owner 销毁、服务销毁时**不取消**，只 flush meta；只有显式 kill 与归档会终止。
4. detached 子进程必须 `unref()`，否则会话结束 harness 不退出。
5. `kind === 'bash'` 不走 pump（子进程直接写文件），其它 kind 才 pump 到文件。
6. 前台 bash 也走作业注册，工具会先 `remove` 再读 `result()`；结果必须在子进程 close 时快照。
7. 两个入口共享 `lib/store.js` 的模块单例（ALS、store、偏移缓存），不要各自实例化。
8. 终态事件只投一次：`settle` 在 owner 存在时标记 `announced`；owner 不存在或在停机期间结束的作业由 `agent/created` 触发 `flushPending` 补投，避免重复通知。

## 已知限制

- 重启电脑：进程被杀，记录与输出保留，任务不继续。
- 只有 `bash` 作业持久；workflow、pty-send、pwsh 随进程消失。
- 永不退出的后台作业没有终态通知；原生后台 job 没有执行超时。
- 同一 profile 跑两个 harness 会共享并各自认领同一批记录，不做互斥。

## 升级 DSH 后

接缝可能变化（`JobRegistry` 抽象成员、`ShellExecutor` 方法、executor 的 `inject`）。
核对 `bash/index.js` 继承的 `SandboxBashExecutor`、`jobs/index.js` 使用的
`@deepseek-ai/dsh-jobs`/`@deepseek-ai/dsh-scope` 导出，以及原生 `job_output` 的参数与 agent 生命周期事件。
改完要重启 DSH 才生效：插件在 web profile 里是 `link:` 安装，进程启动时才加载代码。
