# FAILED: G1 run 20261224T002407Z

- When: 2026-12-24T06:33:38.178725Z
- Stage: profile:outage
- Cause: `ControlError: X1: control.sh outage-start failed rc=1: 

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:32:36Z x1 control: describe-services failed (1/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:32:42Z x1 control: describe-services failed (2/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:32:49Z x1 control: describe-services failed (3/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:32:55Z x1 control: describe-services failed (4/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:33:01Z x1 control: describe-services failed (5/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:33:07Z x1 control: describe-services failed 6 times in a row; giving up
`
- Variants selected: ['pi5', 'pi1']; completed result dirs: ['20261224T002407Z-pi5', '20261224T002407Z-pi5', '20261224T002407Z-pi5']

Cleanup performed: probe tasks stopped, architecture(s) stopped via control.sh, schema change restored if profile 7 had started, post_run hooks run, run marker removed (see run log for cleanup errors).

```
Traceback (most recent call last):
  File "/Users/alex.feng/Documents/db-projects/sqllb-bench-worktrees/results-g1/harness/src/sqllb_bench/run.py", line 308, in execute
    self.current.execute()
  File "/Users/alex.feng/Documents/db-projects/sqllb-bench-worktrees/results-g1/harness/src/sqllb_bench/run.py", line 1019, in execute
    by_arch = PROFILES[name](self)
              ^^^^^^^^^^^^^^^^^^^^
  File "/Users/alex.feng/Documents/db-projects/sqllb-bench-worktrees/results-g1/harness/src/sqllb_bench/run.py", line 1545, in profile_outage
    cut = sr.each(outage_start)
          ^^^^^^^^^^^^^^^^^^^^^
  File "/Users/alex.feng/Documents/db-projects/sqllb-bench-worktrees/results-g1/harness/src/sqllb_bench/run.py", line 695, in each
    return dict(zip([m.arch for m in self.members], parallel(self.members, fn), strict=True))
                                                    ^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/Users/alex.feng/Documents/db-projects/sqllb-bench-worktrees/results-g1/harness/src/sqllb_bench/run.py", line 149, in parallel
    raise first_exc
  File "/Users/alex.feng/Documents/db-projects/sqllb-bench-worktrees/results-g1/harness/src/sqllb_bench/run.py", line 144, in parallel
    results.append(f.result())
                   ^^^^^^^^^^
  File "/Library/Frameworks/Python.framework/Versions/3.12/lib/python3.12/concurrent/futures/_base.py", line 449, in result
    return self.__get_result()
           ^^^^^^^^^^^^^^^^^^^
  File "/Library/Frameworks/Python.framework/Versions/3.12/lib/python3.12/concurrent/futures/_base.py", line 401, in __get_result
    raise self._exception
  File "/Library/Frameworks/Python.framework/Versions/3.12/lib/python3.12/concurrent/futures/thread.py", line 59, in run
    result = self.fn(*self.args, **self.kwargs)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/Users/alex.feng/Documents/db-projects/sqllb-bench-worktrees/results-g1/harness/src/sqllb_bench/run.py", line 1542, in outage_start
    out = m.control(m.cfg.control.outage_start, timeout_s=m.cfg.control.stop_timeout_s)
          ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/Users/alex.feng/Documents/db-projects/sqllb-bench-worktrees/results-g1/harness/src/sqllb_bench/run.py", line 651, in control
    res = run_control(
          ^^^^^^^^^^^^
  File "/Users/alex.feng/Documents/db-projects/sqllb-bench-worktrees/results-g1/harness/src/sqllb_bench/control.py", line 192, in run_control
    raise ControlError(f"{arch}: control.sh {' '.join(args)} failed rc={rc}: {out[-2000:]}")
sqllb_bench.control.ControlError: X1: control.sh outage-start failed rc=1: 

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:32:36Z x1 control: describe-services failed (1/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:32:42Z x1 control: describe-services failed (2/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:32:49Z x1 control: describe-services failed (3/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:32:55Z x1 control: describe-services failed (4/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:33:01Z x1 control: describe-services failed (5/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:33:07Z x1 control: describe-services failed 6 times in a row; giving up


```

- Teardown: `control.sh stop` for X1 failed: X1: control.sh stop failed rc=1: 

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:38:20Z x1 control: describe-services failed (1/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:38:27Z x1 control: describe-services failed (2/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:38:33Z x1 control: describe-services failed (3/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:38:39Z x1 control: describe-services failed (4/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:38:45Z x1 control: describe-services failed (5/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:38:52Z x1 control: describe-services failed 6 times in a row; giving up


- Teardown: `control.sh stop` for shared CAPTURE-MSK failed: CAPTURE-MSK: control.sh stop failed rc=1: 

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:39:59Z capture-msk control: describe-services failed (1/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:40:06Z capture-msk control: describe-services failed (2/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:40:12Z capture-msk control: describe-services failed (3/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:40:18Z capture-msk control: describe-services failed (4/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:40:25Z capture-msk control: describe-services failed (5/6); retrying in 5 s

aws: [ERROR]: Error when retrieving token from sso: Token has expired and refresh failed
2026-12-24T06:40:31Z capture-msk control: describe-services failed 6 times in a row; giving up

