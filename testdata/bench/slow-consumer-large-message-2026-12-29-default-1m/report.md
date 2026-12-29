# Writer-pool slow-consumer matrix run

- generated_at: 2026-12-29T06:29:35Z
- output_dir: `/data/code/git/ws/testdata/bench/slow-consumer-large-message-2026-12-29-default-1m`
- loadtest binary: `/tmp/loadtest-slow-large`
- profile=performance config=example/config.performance.json stages=1000 hold=10s echo-payload=64 broadcast-payload=64 slow-echo-payload=1048576
- slow-consumer-mode=stall slow-consumer-delay=100ms server-stop-mode=signal server-duration=<signal>
- gates: min-completeness=99.9% callback-errors<=0 server-echo-errors<=0 write-errors<=0 write-close-errors<=0 write-timeouts<=0 drain-timeouts<=0 force-closed<=0 goroutines-after<=64 fds-after<=64 server-rss-peak<=4194304KB driver-rss-peak<=4194304KB goroutine-peak=auto(server 2*max_stage+2000, driver 6*max_stage+2000) unless overridden

| Case | ratio | workers | status | fast echo % | fast bcast % | echo p99 ms | bcast p99 ms | srv gor peak/after | drv gor peak | srv RSS GiB | drv RSS GiB | write err/close/timeout | drain/force | queue full/failed | clients after | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| r05-w4 | 5% | 4 | FAIL | 31.98 | 100.00 | 9956.2 | 22.1 | 1253/4 | 3006 | 0.77 | 0.08 | 705/697/8 | 0/0 | 0/0 | 0 | 10 (see summary.json) |
| r05-w16 | 5% | 16 | FAIL | 61.58 | 100.00 | 9818.9 | 30.1 | 1044/4 | 3006 | 0.77 | 0.09 | 30/10/20 | 0/0 | 0/0 | 0 | 10 (see summary.json) |
| r10-w4 | 10% | 4 | FAIL | 26.95 | 100.00 | 10047.1 | 16.1 | 1032/4 | 3006 | 1.48 | 0.09 | 496/488/8 | 0/0 | 0/0 | 0 | 9 (see summary.json) |
| r10-w16 | 10% | 16 | FAIL | 38.99 | 100.00 | 9910.2 | 26.8 | 1045/4 | 3006 | 1.45 | 0.09 | 451/431/20 | 0/0 | 0/0 | 0 | 10 (see summary.json) |

Summary: 0/4 cases passed.

Failures:
- `r05-w4`: loadtest driver exit code 1 != 0; stages[0](target=1000): status 'fail' != 'pass' (reason='echo_completeness'); stages[0](target=1000): non-empty reason 'echo_completeness'; stages[0](target=1000) fast echo completeness 31.9802% < 99.9% (echo_recv=3041, echo_sent=9509); stages[0](target=1000) fast cohort echo completeness 31.9802% < 99.9% (fast.echo_recv=3041, fast.echo_sent=9509)
  - ... 5 more errors in summary.json
- `r05-w16`: loadtest driver exit code 1 != 0; stages[0](target=1000): status 'fail' != 'pass' (reason='echo_completeness'); stages[0](target=1000): non-empty reason 'echo_completeness'; stages[0](target=1000) fast echo completeness 61.5822% < 99.9% (echo_recv=5846, echo_sent=9493); stages[0](target=1000) fast cohort echo completeness 61.5822% < 99.9% (fast.echo_recv=5846, fast.echo_sent=9493)
  - ... 5 more errors in summary.json
- `r10-w4`: loadtest driver exit code 1 != 0; stages[0](target=1000): status 'fail' != 'pass' (reason='echo_completeness'); stages[0](target=1000): non-empty reason 'echo_completeness'; stages[0](target=1000) fast echo completeness 26.9547% < 99.9% (echo_recv=2427, echo_sent=9004); stages[0](target=1000) fast cohort echo completeness 26.9547% < 99.9% (fast.echo_recv=2427, fast.echo_sent=9004)
  - ... 4 more errors in summary.json
- `r10-w16`: loadtest driver exit code 1 != 0; stages[0](target=1000): status 'fail' != 'pass' (reason='echo_completeness'); stages[0](target=1000): non-empty reason 'echo_completeness'; stages[0](target=1000) fast echo completeness 38.9943% < 99.9% (echo_recv=3513, echo_sent=9009); stages[0](target=1000) fast cohort echo completeness 38.9943% < 99.9% (fast.echo_recv=3513, fast.echo_sent=9009)
  - ... 5 more errors in summary.json
