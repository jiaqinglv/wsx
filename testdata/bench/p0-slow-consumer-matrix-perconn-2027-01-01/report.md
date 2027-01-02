# Writer-pool slow-consumer matrix run

- generated_at: 2027-01-01T12:51:18Z
- output_dir: `<SOURCE_DIR>`
- loadtest binary: `<TMP_PATH>/p0-baseline-2027-01-01/bin/loadtest`
- profile=performance config=<profile default> stages=10000 hold=5s echo-payload=64 broadcast-payload=64 slow-echo-payload=0
- write-model=perconn slow-consumer-mode=stall slow-consumer-delay=100ms server-stop-mode=signal server-duration=<signal>
- gates: min-completeness=99.9% callback-errors<=0 server-echo-errors<=0 write-errors<=0 write-close-errors<=0 write-timeouts<=0 drain-timeouts<=0 force-closed<=0 goroutines-after<=64 fds-after<=64 server-rss-peak<=4194304KB driver-rss-peak<=4194304KB goroutine-peak=auto(server 2*max_stage+2000, driver 6*max_stage+2000) unless overridden

| Case | write model | ratio | workers | status | fast echo % | fast bcast % | echo p99 ms | bcast p99 ms | srv gor peak/after | drv gor peak | srv RSS GiB | drv RSS GiB | write err/close/timeout | drain/force | queue full/failed | clients after | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| perconn-r00-w1 | perconn | 0% | 1 | PASS | 100.00 | 100.00 | 79.0 | 140.2 | 20044/4 | 30006 | 0.30 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r00-w4 | perconn | 0% | 4 | PASS | 100.00 | 100.00 | 55.5 | 107.5 | 20059/4 | 30006 | 0.32 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r00-w8 | perconn | 0% | 8 | PASS | 100.00 | 100.00 | 73.4 | 120.3 | 20041/4 | 30006 | 0.32 | 0.39 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r00-w16 | perconn | 0% | 16 | PASS | 100.00 | 100.00 | 70.4 | 109.9 | 20064/4 | 30006 | 0.31 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r01-w1 | perconn | 1% | 1 | PASS | 100.00 | 100.00 | 61.8 | 131.4 | 20033/4 | 30006 | 0.30 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r01-w4 | perconn | 1% | 4 | PASS | 100.00 | 100.00 | 62.8 | 107.5 | 20025/4 | 30006 | 0.31 | 0.39 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r01-w8 | perconn | 1% | 8 | PASS | 100.00 | 100.00 | 68.5 | 124.2 | 20044/4 | 30006 | 0.34 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r01-w16 | perconn | 1% | 16 | PASS | 100.00 | 100.00 | 62.0 | 109.9 | 20023/4 | 30006 | 0.30 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r05-w1 | perconn | 5% | 1 | PASS | 100.00 | 100.00 | 78.4 | 125.3 | 20174/4 | 30006 | 0.32 | 0.39 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r05-w4 | perconn | 5% | 4 | PASS | 100.00 | 100.00 | 71.8 | 134.8 | 20036/4 | 30006 | 0.29 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r05-w8 | perconn | 5% | 8 | PASS | 100.00 | 100.00 | 78.3 | 139.6 | 20032/4 | 30006 | 0.31 | 0.36 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r05-w16 | perconn | 5% | 16 | PASS | 100.00 | 100.00 | 74.8 | 131.5 | 20034/4 | 30006 | 0.31 | 0.39 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r10-w1 | perconn | 10% | 1 | PASS | 100.00 | 100.00 | 65.8 | 115.7 | 20058/4 | 30006 | 0.33 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r10-w4 | perconn | 10% | 4 | PASS | 100.00 | 100.00 | 60.6 | 129.7 | 20034/4 | 30006 | 0.30 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r10-w8 | perconn | 10% | 8 | PASS | 100.00 | 100.00 | 63.5 | 104.2 | 20077/4 | 30006 | 0.34 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |
| perconn-r10-w16 | perconn | 10% | 16 | PASS | 100.00 | 100.00 | 70.1 | 110.3 | 20047/4 | 30006 | 0.33 | 0.38 | 0/0/0 | 0/0 | 0/0 | 0 | 0 |

Summary: 16/16 cases passed.
