# Writer-pool slow-consumer matrix run

- generated_at: 2027-01-01T07:24:08Z
- output_dir: `<SOURCE_DIR>`
- loadtest binary: `<TMP_PATH>/p0-gate-10k20k/bin/loadtest`
- profile=performance config=<profile default> stages=10000 hold=5s echo-payload=64 broadcast-payload=64 slow-echo-payload=0
- write-model=pool slow-consumer-mode=stall slow-consumer-delay=100ms server-stop-mode=signal server-duration=<signal>
- gates: min-completeness=99.9% callback-errors<=0 server-echo-errors<=0 write-errors<=0 write-close-errors<=0 write-timeouts<=0 drain-timeouts<=0 force-closed<=0 goroutines-after<=64 fds-after<=64 server-rss-peak<=4194304KB driver-rss-peak<=4194304KB goroutine-peak=auto(server 2*max_stage+2000, driver 6*max_stage+2000) unless overridden

| Case | write model | ratio | workers | status | fast echo % | fast bcast % | echo p99 ms | bcast p99 ms | srv gor peak/after | drv gor peak | srv RSS GiB | drv RSS GiB | write err/close/timeout | drain/force | queue full/failed | clients after | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| r00-w1 | pool | 0% | 1 | PASS | 100.00 | 100.00 | 124.4 | 189.5 | 10028/4 | 30006 | 0.26 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r00-w4 | pool | 0% | 4 | PASS | 100.00 | 100.00 | 58.9 | 124.9 | 10030/4 | 30006 | 0.26 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r00-w8 | pool | 0% | 8 | PASS | 100.00 | 100.00 | 77.9 | 148.1 | 10081/4 | 30006 | 0.27 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r00-w16 | pool | 0% | 16 | PASS | 100.00 | 100.00 | 67.5 | 113.8 | 10041/4 | 30006 | 0.28 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w1 | pool | 1% | 1 | PASS | 100.00 | 100.00 | 131.6 | 194.8 | 10036/4 | 30006 | 0.27 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w4 | pool | 1% | 4 | PASS | 100.00 | 100.00 | 61.2 | 120.6 | 10031/4 | 30006 | 0.24 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w8 | pool | 1% | 8 | PASS | 100.00 | 100.00 | 63.2 | 118.1 | 10032/4 | 30006 | 0.27 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r01-w16 | pool | 1% | 16 | PASS | 100.00 | 100.00 | 59.9 | 146.3 | 10044/4 | 30006 | 0.26 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w1 | pool | 5% | 1 | PASS | 100.00 | 100.00 | 130.2 | 220.6 | 10034/4 | 30006 | 0.26 | 0.39 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w4 | pool | 5% | 4 | PASS | 100.00 | 100.00 | 63.2 | 118.7 | 10028/4 | 30006 | 0.25 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w8 | pool | 5% | 8 | PASS | 100.00 | 100.00 | 56.8 | 106.8 | 10034/4 | 30006 | 0.24 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r05-w16 | pool | 5% | 16 | PASS | 100.00 | 100.00 | 64.2 | 105.8 | 10044/4 | 30006 | 0.25 | 0.37 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w1 | pool | 10% | 1 | PASS | 100.00 | 100.00 | 129.5 | 201.1 | 10030/4 | 30006 | 0.25 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w4 | pool | 10% | 4 | PASS | 100.00 | 100.00 | 64.0 | 141.6 | 10030/4 | 30006 | 0.25 | 0.35 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w8 | pool | 10% | 8 | PASS | 100.00 | 100.00 | 64.3 | 141.9 | 10035/4 | 30006 | 0.24 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| r10-w16 | pool | 10% | 16 | PASS | 100.00 | 100.00 | 55.7 | 108.8 | 10050/4 | 30006 | 0.26 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |

Summary: 16/16 cases passed.
