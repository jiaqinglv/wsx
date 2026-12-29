# Writer-pool slow-consumer matrix run

- generated_at: 2026-12-29T06:28:01Z
- output_dir: `/data/code/git/ws/testdata/bench/slow-consumer-large-message-2026-12-29-default-128k`
- loadtest binary: `/tmp/loadtest-slow-large`
- profile=performance config=example/config.performance.json stages=1000 hold=15s echo-payload=64 broadcast-payload=64 slow-echo-payload=131072
- slow-consumer-mode=stall slow-consumer-delay=100ms server-stop-mode=signal server-duration=<signal>
- gates: min-completeness=99.9% callback-errors<=0 server-echo-errors<=0 write-errors<=0 write-close-errors<=0 write-timeouts<=0 drain-timeouts<=0 force-closed<=0 goroutines-after<=64 fds-after<=64 server-rss-peak<=4194304KB driver-rss-peak<=4194304KB goroutine-peak=auto(server 2*max_stage+2000, driver 6*max_stage+2000) unless overridden

| Case | ratio | workers | status | fast echo % | fast bcast % | echo p99 ms | bcast p99 ms | srv gor peak/after | drv gor peak | srv RSS GiB | drv RSS GiB | write err/close/timeout | drain/force | queue full/failed | clients after | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| r05-w4 | 5% | 4 | FAIL | 41.84 | 100.00 | 9869.8 | 35.0 | 1035/4 | 3006 | 0.48 | 0.07 | 664/656/8 | 0/0 | 0/0 | 0 | 9 (see summary.json) |
| r05-w16 | 5% | 16 | FAIL | 72.38 | 100.00 | 9831.4 | 20.2 | 1047/4 | 3006 | 0.50 | 0.07 | 54/34/20 | 0/0 | 0/0 | 0 | 11 (see summary.json) |
| r10-w4 | 10% | 4 | FAIL | 38.68 | 100.00 | 9738.6 | 24.0 | 1083/4 | 3006 | 0.96 | 0.08 | 994/986/8 | 0/0 | 0/0 | 0 | 9 (see summary.json) |
| r10-w16 | 10% | 16 | FAIL | 39.60 | 100.00 | 9685.2 | 26.2 | 1049/4 | 3006 | 0.96 | 0.08 | 741/721/20 | 0/0 | 0/0 | 0 | 9 (see summary.json) |

Summary: 0/4 cases passed.

Failures:
- `r05-w4`: loadtest driver exit code 1 != 0; stages[0](target=1000): status 'fail' != 'pass' (reason='echo_completeness'); stages[0](target=1000): non-empty reason 'echo_completeness'; stages[0](target=1000) fast echo completeness 41.8434% < 99.9% (echo_recv=23847, echo_sent=56991); stages[0](target=1000) fast cohort echo completeness 41.8434% < 99.9% (fast.echo_recv=23847, fast.echo_sent=56991)
  - ... 4 more errors in summary.json
- `r05-w16`: loadtest driver exit code 1 != 0; stages[0](target=1000): status 'fail' != 'pass' (reason='echo_completeness'); stages[0](target=1000): non-empty reason 'echo_completeness'; stages[0](target=1000) fast echo completeness 72.3799% < 99.9% (echo_recv=41258, echo_sent=57002); stages[0](target=1000) fast cohort echo completeness 72.3799% < 99.9% (fast.echo_recv=41258, fast.echo_sent=57002)
  - ... 6 more errors in summary.json
- `r10-w4`: loadtest driver exit code 1 != 0; stages[0](target=1000): status 'fail' != 'pass' (reason='echo_completeness'); stages[0](target=1000): non-empty reason 'echo_completeness'; stages[0](target=1000) fast echo completeness 38.6838% < 99.9% (echo_recv=20885, echo_sent=53989); stages[0](target=1000) fast cohort echo completeness 38.6838% < 99.9% (fast.echo_recv=20885, fast.echo_sent=53989)
  - ... 4 more errors in summary.json
- `r10-w16`: loadtest driver exit code 1 != 0; stages[0](target=1000): status 'fail' != 'pass' (reason='echo_completeness'); stages[0](target=1000): non-empty reason 'echo_completeness'; stages[0](target=1000) fast echo completeness 39.6019% < 99.9% (echo_recv=21385, echo_sent=54000); stages[0](target=1000) fast cohort echo completeness 39.6019% < 99.9% (fast.echo_recv=21385, fast.echo_sent=54000)
  - ... 4 more errors in summary.json
