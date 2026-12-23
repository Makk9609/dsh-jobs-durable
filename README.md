# dsh-jobs-durable

Keeps DSH background Bash jobs running across restarts and preserves their job ids, state, and output.

> I CAN DO THIS ALL DAY

English | [中文](README.zh.md)

## Install

```sh
dsh plugin --profile web add github:Makk9609/dsh-jobs-durable
```

Restart `dsh web`, or install from the Plugin Manager.

## Usage

Start a background job as usual. After DSH exits or restarts, the same job id can still be read and terminated, and the command keeps running. Output and the read cursor are retained across restarts.

A job that ends while DSH is down is reported once the owning session returns.

## Notes

- Only Bash jobs persist across restarts.
- Background Bash jobs are detached from the DSH process and have no execution timeout.
- Complete stdout and stderr stay in `out.log` and `err.log`; the model and UI read the latest 256 KiB window.
- Finished records are kept for seven days by default.
- `job_output`, `job_list`, and `job_kill` are the host's native tools.

## License

[MITNC-1.0 (MIT + NO CLAUDE)](LICENSE)

Based on the [MITNC-1.0 license](https://github.com/the-shop/mitnc).
