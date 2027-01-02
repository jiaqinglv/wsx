# Periodic performance gate report

## Hardware / runner fingerprint

- CPU: Intel(R) N100 (4 cores)
- Kernel: 6.6.165-1-MANJARO (#1 SMP PREEMPT_DYNAMIC Mon Dec 14 17:38:09 UTC 2026)
- Go: go1.27.5-X:nodwarf5
- Runner: {"github_actions": "", "runner_os": "", "runner_arch": "", "runner_environment": "", "runner_name": "", "image_os": "", "image_version": "", "ci": ""}

## Default vs pool4 scenarios (required target hits)

| Scenario | Target | Mode | Write model | Status | Driver gor peak | Server gor peak | Server gor after | Server RSS GiB | Echo p99 ms | Bcast p99 ms | Errors |
|---|---|---|---|---|---|---|---|---|---|---|---|
| default-50000 | 50000 | default | perconn | PASS | 150006 | 107774 | 4 | 2.14 | 538.03 | 870.81 | 0 |

## Slow consumer matrix

- skipped (--skip-slow-matrix)

## Gate checks

- required targets: ['default-50000']
- required targets hit: ['default-50000']
- overall status: PASS
