# Direct loadtest full-window report (performance config)

- Config: `example/config.performance.json`
- Parameters: GOMAXPROCS=28, ramp-workers=8, target=50000, hold=11m, stats-interval=2s
- Hardware: Intel(R) Xeon(R) CPU E5-2683 v3 @ 2.00GHz (56 cores), 65255636 KB RAM, Go go1.27.5

| Scenario | Target | Mode | Write model | Status | Echo p99 ms | Bcast p99 ms | Server bcast p99 ms | Server gor peak | Server RSS KiB | Errors |
|---|---:|---|---|---|---:|---:|---:|---:|---:|---:|
| performance-50000 | 50000 | ramp | perconn | PASS | 37.9 | 260.64 | 276.54 | 100273 | 1888356 | 0 |
