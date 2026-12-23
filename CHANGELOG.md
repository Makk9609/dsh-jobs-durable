# Changelog

## 0.2.1 — 2026-12-23

- Relicense the project under MITNC-1.0 (MIT + NO CLAUDE). No code changes.

## 0.2.0 — 2026-12-23

- Publish `dsh-jobs-durable` as the durable-recall bundle for DSH background Bash jobs.
- Persist job records, output cursors, and running Bash processes across DSH restarts.
- Reattach Bash jobs by original id and replay completion notices for jobs that settled while DSH was down.
- Keep complete stdout/stderr logs; model and UI reads use a 256 KiB window.
- Restored running jobs count toward the per-owner concurrency limit.
