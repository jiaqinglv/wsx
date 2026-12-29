# Writer-pool slow-consumer matrix run

- generated_at: 2026-12-29T06:32:05Z
- output_dir: `/data/code/git/ws/testdata/bench/slow-consumer-large-message-2026-12-29-smallq-1m`
- loadtest binary: `/tmp/loadtest-slow-large`
- profile=performance config=/tmp/slow-consumer-large-message-smallq.json stages=1000 hold=10s echo-payload=64 broadcast-payload=64 slow-echo-payload=1048576
- slow-consumer-mode=stall slow-consumer-delay=100ms server-stop-mode=signal server-duration=<signal>
- gates: min-completeness=99.9% callback-errors<=0 server-echo-errors<=0 write-errors<=0 write-close-errors<=0 write-timeouts<=0 drain-timeouts<=0 force-closed<=0 goroutines-after<=64 fds-after<=64 server-rss-peak<=4194304KB driver-rss-peak<=4194304KB goroutine-peak=auto(server 2*max_stage+2000, driver 6*max_stage+2000) unless overridden

| Case | ratio | workers | status | fast echo % | fast bcast % | echo p99 ms | bcast p99 ms | srv gor peak/after | drv gor peak | srv RSS GiB | drv RSS GiB | write err/close/timeout | drain/force | queue full/failed | clients after | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| r05-w4 | 5% | 4 | FAIL | 100.00 | 100.00 | 1949.7 | 1864.1 | 1049/4 | 3006 | 0.16 | 0.08 | 50/32/18 | 45/45 | 0/0 | 0 | 7 (see summary.json) |
| r05-w16 | 5% | 16 | FAIL | 100.00 | 100.00 | 1814.2 | 1588.4 | 1058/4 | 3006 | 0.16 | 0.08 | 50/36/14 | 46/46 | 0/0 | 0 | 7 (see summary.json) |
| r10-w4 | 10% | 4 | FAIL | 100.00 | 100.00 | 1971.1 | 1913.3 | 1072/4 | 3006 | 0.26 | 0.09 | 100/55/45 | 92/92 | 0/0 | 0 | 7 (see summary.json) |
| r10-w16 | 10% | 16 | FAIL | 100.00 | 100.00 | 1948.6 | 1795.5 | 1096/4 | 3006 | 0.28 | 0.09 | 100/64/36 | 89/89 | 0/0 | 0 | 7 (see summary.json) |

Summary: 0/4 cases passed.

Failures:
- `r05-w4`: final callback errors must be <= 0, got 50 (field callback_errors); server echo errors must be <= 0, got 50 (field server_echo_errors); writer pool write errors must be <= 0, got 50 (field WriterPoolWriteErrors); writer pool write close errors must be <= 0, got 32 (field WriterPoolWriteCloseErrors); writer pool write timeouts must be <= 0, got 18 (field WriterPoolWriteTimeouts)
  - ... 2 more errors in summary.json
- `r05-w16`: final callback errors must be <= 0, got 50 (field callback_errors); server echo errors must be <= 0, got 50 (field server_echo_errors); writer pool write errors must be <= 0, got 50 (field WriterPoolWriteErrors); writer pool write close errors must be <= 0, got 36 (field WriterPoolWriteCloseErrors); writer pool write timeouts must be <= 0, got 14 (field WriterPoolWriteTimeouts)
  - ... 2 more errors in summary.json
- `r10-w4`: final callback errors must be <= 0, got 100 (field callback_errors); server echo errors must be <= 0, got 100 (field server_echo_errors); writer pool write errors must be <= 0, got 100 (field WriterPoolWriteErrors); writer pool write close errors must be <= 0, got 55 (field WriterPoolWriteCloseErrors); writer pool write timeouts must be <= 0, got 45 (field WriterPoolWriteTimeouts)
  - ... 2 more errors in summary.json
- `r10-w16`: final callback errors must be <= 0, got 100 (field callback_errors); server echo errors must be <= 0, got 100 (field server_echo_errors); writer pool write errors must be <= 0, got 100 (field WriterPoolWriteErrors); writer pool write close errors must be <= 0, got 64 (field WriterPoolWriteCloseErrors); writer pool write timeouts must be <= 0, got 36 (field WriterPoolWriteTimeouts)
  - ... 2 more errors in summary.json
