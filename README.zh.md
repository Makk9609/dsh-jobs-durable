# dsh-jobs-durable

让 DSH 后台 Bash 作业在重启后继续运行，并保留原 jobId、状态和输出。

> I CAN DO THIS ALL DAY

[English](README.md) | 简体中文

## 安装

```sh
dsh plugin --profile web add github:Makk9609/dsh-jobs-durable
```

重启 `dsh web`，或从插件管理器安装。

## 使用

照常启动后台作业。DSH 退出或重启后，仍可按原 jobId 读取和终止该作业，命令继续运行；输出和读取游标都会保留。

DSH 停机期间结束的作业，会在所属会话回来后补发一次完成通知。

## 说明

- 只有 Bash 作业能跨重启保留。
- 后台 Bash 作业脱离 DSH 进程运行，没有执行超时。
- 完整 stdout 与 stderr 保留在 `out.log` 和 `err.log`；模型与界面读取最近 256 KiB 窗口。
- 终态记录默认保留 7 天。
- `job_output`、`job_list`、`job_kill` 沿用宿主原生工具。

## 许可证

[MITNC-1.0 (MIT + NO CLAUDE)](LICENSE)

基于 [MITNC-1.0 协议](https://github.com/the-shop/mitnc)。
