# Periodic performance gate report

## Hardware / runner fingerprint

- CPU: Intel(R) Xeon(R) CPU E5-2683 v3 @ 2.00GHz (56 cores)
- Kernel: 6.6.98-38.oc9.x86_64 (#1 SMP PREEMPT_DYNAMIC Tue Aug  5 00:24:57 CST 2025)
- Go: go1.27.5
- Runner: {"github_actions": "", "runner_os": "", "runner_arch": "", "runner_environment": "", "runner_name": "", "image_os": "", "image_version": "", "ci": ""}

## Default vs pool4 scenarios (required target hits)

| Scenario | Target | Mode | Write model | Status | Driver gor peak | Server gor peak | Server gor after | Server RSS GiB | Echo p99 ms | Bcast p99 ms | Errors |
|---|---|---|---|---|---|---|---|---|---|---|---|
| default-50000 | 50000 | default | perconn | PASS | 150006 | 109972 | 4 | 2.12 | 328.05 | 608.26 | 0 |

## Slow consumer matrix

- skipped (--skip-slow-matrix)

## Gate checks

- required targets: ['default-50000']
- required targets hit: ['default-50000']
- overall status: PASS
