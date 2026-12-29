# Writer-pool slow-consumer matrix run

- generated_at: 2026-12-29T03:10:41Z
- output_dir: `/data/code/git/ws/testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29`
- loadtest binary: `/data/code/git/ws/testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/bin/loadtest`
- build command: `go build -o /data/code/git/ws/testdata/bench/writer-pool-slow-consumer-matrix-2026-12-29/bin/loadtest ./scripts/loadtest`
- profile=performance config=example/config.performance.json stages=10000 hold=5s echo-payload=64 broadcast-payload=64 slow-echo-payload=0
- slow-consumer-mode=stall slow-consumer-delay=100ms server-stop-mode=signal server-duration=<signal>
- gates: min-completeness=99.9% callback-errors<=0 server-echo-errors<=0 write-errors<=0 write-close-errors<=0 write-timeouts<=0 drain-timeouts<=0 force-closed<=0 goroutines-after<=64 fds-after<=64 server-rss-peak<=4194304KB driver-rss-peak<=4194304KB goroutine-peak=auto(server 2*max_stage+2000, driver 6*max_stage+2000) unless overridden

| Case | ratio | workers | status | fast echo % | fast bcast % | echo p99 ms | bcast p99 ms | srv gor peak/after | drv gor peak | srv RSS GiB | drv RSS GiB | write err/close/timeout | drain/force | queue full/failed | clients after | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| r00-w1 | 0% | 1 | PASS | 100.00 | 100.00 | 112.1 | 172.5 | 10026/4 | 30006 | 0.22 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r00-w4 | 0% | 4 | PASS | 100.00 | 100.00 | 59.3 | 143.1 | 10036/4 | 30006 | 0.22 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r00-w8 | 0% | 8 | PASS | 100.00 | 100.00 | 70.4 | 154.5 | 10035/4 | 30006 | 0.22 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r00-w16 | 0% | 16 | PASS | 100.00 | 100.00 | 60.9 | 107.0 | 10045/4 | 30006 | 0.21 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w1 | 1% | 1 | PASS | 100.00 | 100.00 | 116.4 | 178.0 | 10028/4 | 30006 | 0.24 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w4 | 1% | 4 | PASS | 100.00 | 100.00 | 56.8 | 109.3 | 10031/4 | 30006 | 0.23 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w8 | 1% | 8 | PASS | 100.00 | 100.00 | 49.1 | 105.9 | 10056/4 | 30006 | 0.24 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w16 | 1% | 16 | PASS | 100.00 | 100.00 | 74.9 | 147.3 | 10050/4 | 30006 | 0.25 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w1 | 5% | 1 | PASS | 100.00 | 100.00 | 109.2 | 166.8 | 10026/4 | 30006 | 0.23 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w4 | 5% | 4 | PASS | 100.00 | 100.00 | 52.4 | 101.1 | 10052/4 | 30006 | 0.23 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w8 | 5% | 8 | PASS | 100.00 | 100.00 | 69.8 | 135.1 | 10034/4 | 30006 | 0.22 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w16 | 5% | 16 | PASS | 100.00 | 100.00 | 61.5 | 102.2 | 10040/4 | 30006 | 0.22 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w1 | 10% | 1 | PASS | 100.00 | 100.00 | 116.5 | 171.6 | 10027/4 | 30006 | 0.23 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w4 | 10% | 4 | PASS | 100.00 | 100.00 | 65.3 | 136.9 | 10035/4 | 30006 | 0.24 | 0.34 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w8 | 10% | 8 | PASS | 100.00 | 100.00 | 61.7 | 140.9 | 10036/4 | 30006 | 0.24 | 0.34 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w16 | 10% | 16 | PASS | 100.00 | 100.00 | 52.9 | 132.8 | 10044/4 | 30006 | 0.23 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |

Summary: 16/16 cases passed.
