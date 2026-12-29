# Writer-pool slow-consumer matrix run

- generated_at: 2026-12-29T06:30:49Z
- output_dir: `/data/code/git/ws/testdata/bench/slow-consumer-large-message-2026-12-29-smallq-128k`
- loadtest binary: `/tmp/loadtest-slow-large`
- profile=performance config=/tmp/slow-consumer-large-message-smallq.json stages=1000 hold=15s echo-payload=64 broadcast-payload=64 slow-echo-payload=131072
- slow-consumer-mode=stall slow-consumer-delay=100ms server-stop-mode=signal server-duration=<signal>
- gates: min-completeness=99.9% callback-errors<=0 server-echo-errors<=0 write-errors<=0 write-close-errors<=0 write-timeouts<=0 drain-timeouts<=0 force-closed<=0 goroutines-after<=64 fds-after<=64 server-rss-peak<=4194304KB driver-rss-peak<=4194304KB goroutine-peak=auto(server 2*max_stage+2000, driver 6*max_stage+2000) unless overridden

| Case | ratio | workers | status | fast echo % | fast bcast % | echo p99 ms | bcast p99 ms | srv gor peak/after | drv gor peak | srv RSS GiB | drv RSS GiB | write err/close/timeout | drain/force | queue full/failed | clients after | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| r05-w4 | 5% | 4 | FAIL | 100.00 | 100.00 | 4709.9 | 3985.8 | 1062/4 | 3006 | 0.24 | 0.07 | 50/32/18 | 41/41 | 0/0 | 0 | 7 (see summary.json) |
| r05-w16 | 5% | 16 | FAIL | 100.00 | 100.00 | 4611.3 | 3922.9 | 1063/4 | 3006 | 0.23 | 0.07 | 50/39/11 | 48/48 | 0/0 | 0 | 7 (see summary.json) |
| r10-w4 | 10% | 4 | FAIL | 100.00 | 100.00 | 4733.3 | 3999.3 | 1066/4 | 3006 | 0.40 | 0.07 | 100/68/32 | 80/80 | 0/0 | 0 | 7 (see summary.json) |
| r10-w16 | 10% | 16 | FAIL | 100.00 | 100.00 | 4690.4 | 3974.2 | 1088/4 | 3006 | 0.42 | 0.07 | 100/66/34 | 79/79 | 0/0 | 0 | 7 (see summary.json) |

Summary: 0/4 cases passed.

Failures:
- `r05-w4`: final callback errors must be <= 0, got 50 (field callback_errors); server echo errors must be <= 0, got 50 (field server_echo_errors); writer pool write errors must be <= 0, got 50 (field WriterPoolWriteErrors); writer pool write close errors must be <= 0, got 32 (field WriterPoolWriteCloseErrors); writer pool write timeouts must be <= 0, got 18 (field WriterPoolWriteTimeouts)
  - ... 2 more errors in summary.json
- `r05-w16`: final callback errors must be <= 0, got 50 (field callback_errors); server echo errors must be <= 0, got 50 (field server_echo_errors); writer pool write errors must be <= 0, got 50 (field WriterPoolWriteErrors); writer pool write close errors must be <= 0, got 39 (field WriterPoolWriteCloseErrors); writer pool write timeouts must be <= 0, got 11 (field WriterPoolWriteTimeouts)
  - ... 2 more errors in summary.json
- `r10-w4`: final callback errors must be <= 0, got 100 (field callback_errors); server echo errors must be <= 0, got 100 (field server_echo_errors); writer pool write errors must be <= 0, got 100 (field WriterPoolWriteErrors); writer pool write close errors must be <= 0, got 68 (field WriterPoolWriteCloseErrors); writer pool write timeouts must be <= 0, got 32 (field WriterPoolWriteTimeouts)
  - ... 2 more errors in summary.json
- `r10-w16`: final callback errors must be <= 0, got 100 (field callback_errors); server echo errors must be <= 0, got 100 (field server_echo_errors); writer pool write errors must be <= 0, got 100 (field WriterPoolWriteErrors); writer pool write close errors must be <= 0, got 66 (field WriterPoolWriteCloseErrors); writer pool write timeouts must be <= 0, got 34 (field WriterPoolWriteTimeouts)
  - ... 2 more errors in summary.json
