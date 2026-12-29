# Writer-pool slow-consumer matrix run

- generated_at: 2026-12-29T12:32:19Z
- output_dir: `/tmp/kratos-deploy/matrix-newperf`
- loadtest binary: `/tmp/kratos-deploy/matrix-newperf/bin/loadtest`
- build command: `go build -o /tmp/kratos-deploy/matrix-newperf/bin/loadtest ./scripts/loadtest`
- profile=performance config=example/config.performance.json stages=10000 hold=5s echo-payload=64 broadcast-payload=64 slow-echo-payload=0
- slow-consumer-mode=stall slow-consumer-delay=100ms server-stop-mode=signal server-duration=<signal>
- gates: min-completeness=99.9% callback-errors<=0 server-echo-errors<=0 write-errors<=0 write-close-errors<=0 write-timeouts<=0 drain-timeouts<=0 force-closed<=0 goroutines-after<=64 fds-after<=64 server-rss-peak<=4194304KB driver-rss-peak<=4194304KB goroutine-peak=auto(server 2*max_stage+2000, driver 6*max_stage+2000) unless overridden

| Case | ratio | workers | status | fast echo % | fast bcast % | echo p99 ms | bcast p99 ms | srv gor peak/after | drv gor peak | srv RSS GiB | drv RSS GiB | write err/close/timeout | drain/force | queue full/failed | clients after | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| r00-w1 | 0% | 1 | PASS | 100.00 | 100.00 | 112.2 | 172.4 | 10026/4 | 30006 | 0.23 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r00-w4 | 0% | 4 | PASS | 100.00 | 100.00 | 73.1 | 142.7 | 10036/4 | 30006 | 0.22 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r00-w8 | 0% | 8 | PASS | 100.00 | 100.00 | 60.6 | 112.6 | 10048/4 | 30006 | 0.23 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r00-w16 | 0% | 16 | PASS | 100.00 | 100.00 | 63.1 | 109.2 | 10045/4 | 30006 | 0.23 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w1 | 1% | 1 | PASS | 100.00 | 100.00 | 112.2 | 169.2 | 10031/4 | 30006 | 0.21 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w4 | 1% | 4 | PASS | 100.00 | 100.00 | 66.9 | 141.1 | 10038/4 | 30006 | 0.22 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w8 | 1% | 8 | PASS | 100.00 | 100.00 | 72.9 | 133.6 | 10038/4 | 30006 | 0.24 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w16 | 1% | 16 | PASS | 100.00 | 100.00 | 75.0 | 148.4 | 10054/4 | 30006 | 0.22 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w1 | 5% | 1 | PASS | 100.00 | 100.00 | 152.0 | 233.3 | 10045/4 | 30006 | 0.23 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w4 | 5% | 4 | PASS | 100.00 | 100.00 | 58.2 | 137.9 | 10032/4 | 30006 | 0.24 | 0.34 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w8 | 5% | 8 | PASS | 100.00 | 100.00 | 49.7 | 106.0 | 10046/4 | 30006 | 0.24 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w16 | 5% | 16 | PASS | 100.00 | 100.00 | 76.0 | 132.8 | 10042/4 | 30006 | 0.23 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w1 | 10% | 1 | PASS | 100.00 | 100.00 | 115.7 | 175.4 | 10045/4 | 30006 | 0.24 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w4 | 10% | 4 | PASS | 100.00 | 100.00 | 53.6 | 118.6 | 10037/4 | 30006 | 0.23 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w8 | 10% | 8 | PASS | 100.00 | 100.00 | 57.5 | 100.9 | 10041/4 | 30006 | 0.23 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w16 | 10% | 16 | PASS | 100.00 | 100.00 | 58.6 | 105.1 | 10044/4 | 30006 | 0.23 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |

Summary: 16/16 cases passed.
