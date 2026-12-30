# Benchmarks

How fast v0.3 is on Postgres and SQLite, beside v0.2.8 of this library and beside River, a job queue for Go and Postgres. River is faster than v0.3 at plain jobs, and this page says by how much and why.

## In short

- **Moving from v0.2.8:** v0.3 was not slower in any test on the same machine. End to end the middle run was 2.4 times as fast. One busy limit key is about equal.
- **Against River, plain jobs:** River writes jobs 2 to 3 times as fast. With its pause between two fetches set to 2 ms, it runs them 8 times as fast.
- **Why:** v0.3 sends about 32 statements to the database for one job, `BEGIN` and `COMMIT` included (counted by `pg_stat_statements` over 6,000 jobs, at commit `5b723656`). It writes the run, takes it, asks for its limits and a cancel, and saves its end, each in a transaction of its own, and it reads the run again each time.
- **What comes next:** v0.3.1 is planned to send about half as many. A first version ran at best 2.7 times as many jobs, on a shared and busy machine. That is not a promise, and River would still be about 3 times as fast.
- **A long queue costs some speed.** With 1,000,000 other jobs waiting, v0.3 ran 16 % fewer jobs a second, and a single job took twice as long to start (17.6 ms, not 8.7 ms).
- **A signal wakes a run in about 5 ms**, but on one machine, probably one with a disk that stalls at times, 1 in 20 took longer than 100 ms.

With longer jobs the difference to River shrinks. 16 slots with jobs of 50 ms can run at most 320 a second in any library. v0.3 stays below that, since a slot is also busy while the job is taken and saved. More slots help until the database is full. We did not measure this. If you need thousands of small jobs a second on one database, River is the better choice today.

## How it was measured

- **Machine:** runners of GitHub Actions with 4 CPUs and 16 GB of memory. The benchmark, the workers and Postgres share these 4 CPUs.
- **Versions:** v0.3 at commit `fa3db3f7`, River v0.51.3, Postgres 18.7 with its default settings, Go 1.27.4, on 2026-12-30. The SQLite part ran later, at commit `5b723656`, through `modernc.org/sqlite` v1.46.1.
- **Three runs each.** A number is the middle one, with the lowest and the highest in brackets. A number without brackets was the same in all three.
- **Compare inside a table, not between tables.** Each part ran on a machine of its own, and these differ by more than two times: v0.3 wrote 474 jobs a second on one and 1,049 on another. The list is [at the end](#the-machines).
- **The job does nothing**, unless a section says so. It has 256 bytes of input. So these numbers show the cost of the queue alone, not of your work.
- **Settings**, unless a section says something else: one worker with 16 slots (`MaxWorkers` 16 in River), 16 database connections, and 8 goroutines that write jobs.
- **Waiting for the disk:** Postgres waits for it at each commit. SQLite does not here (`synchronous=NORMAL` in WAL mode), so do not compare the two.

## v0.3 beside v0.2.8

These ran on the same machine. In each test the three runs of v0.3 came first, then the three of v0.2.8.

### Write jobs

| Jobs written | Version | Jobs a second |
|---|---|---|
| 100,000, 1 at a time | v0.3 | 1,049 (921 to 1,052) |
| 100,000, 1 at a time | v0.2.8 | 991 (989 to 993) |
| 100,000, 8 at a time | v0.3 | 3,640 (3,625 to 3,697) |
| 100,000, 8 at a time | v0.2.8 | 3,601 (3,582 to 3,646) |

### Write and run 10,000 jobs

| Version | Jobs a second | Database CPU a job |
|---|---|---|
| v0.3 | 776 (530 to 891) | 1.89 ms (1.31 ms to 3.75 ms) |
| v0.2.8 | 319 (233 to 560) | 10.00 ms (4.81 ms to 14.36 ms) |

There are 10,000 jobs here and not 100,000, because v0.2.8 did not finish 100,000 in 30 minutes. The three runs lie far apart: the slowest of v0.3 was no faster than the best of v0.2.8.

### One limit key

10,000 jobs share one key that lets 10 run at once. Each job takes 10 ms. There are 8 workers with 16 slots and 10 connections each.

| Version | Jobs a second | Most at once |
|---|---|---|
| v0.3 | 157 (156 to 159) | 10 |
| v0.2.8 | 131 (117 to 131) | 10 |

Before that, in two separate runs on different machines and with an older state of v0.3, v0.3 was the slower one, 93 jobs a second against 121. Take the two as about equal. One busy key is slow in both versions: 10 at once with 10 ms each could reach 1,000 jobs a second.

### Wake a waiting run

A signal comes from another process to one of 1,000 waiting runs. The time is from just before the send until the run goes on. For v0.3 it ends when a worker has taken the run up again. For v0.2.8 it ends a little later, when the step after the wait begins, so a part of the difference comes from the measurement.

| Version | Woken by | p50 | p95 | p99 |
|---|---|---|---|---|
| v0.3 | LISTEN/NOTIFY | 3.77 ms (3.74 ms to 3.78 ms) | 4.49 ms (4.35 ms to 4.68 ms) | 8.96 ms (6.93 ms to 12.11 ms) |
| v0.2.8 | LISTEN/NOTIFY | 4.80 ms (4.53 ms to 13.90 ms) | 63.87 ms (56.39 ms to 71.02 ms) | 72.30 ms (69.31 ms to 77.19 ms) |
| v0.3 | polling only | 498.28 ms (489.10 ms to 500.31 ms) | 961.59 ms (959.85 ms to 964.81 ms) | 1000.09 ms (997.71 ms to 1003.28 ms) |
| v0.2.8 | polling only | 501.29 ms (492.61 ms to 503.90 ms) | 977.63 ms (960.75 ms to 979.11 ms) | 1035.96 ms (997.78 ms to 1042.35 ms) |

## v0.3 beside River

### Write jobs

| Jobs | Written | System | Jobs a second |
|---|---|---|---|
| 100,000 | 1 at a time | v0.3 | 474 (461 to 486) |
| 100,000 | 1 at a time | River | 1,015 (626 to 1,046) |
| 100,000 | 8 at a time | v0.3 | 1,531 (1,313 to 1,823) |
| 100,000 | 8 at a time | River | 4,318 (4,317 to 4,386) |
| 1,000,000 | 1 at a time | v0.3 | 881 (871 to 897) |
| 1,000,000 | 1 at a time | River | 2,268 (2,260 to 2,274) |
| 1,000,000 | 8 at a time | v0.3 | 2,722 (2,667 to 2,753) |
| 1,000,000 | 8 at a time | River | 7,751 (7,661 to 7,966) |

The jobs were written one by one. River can also write many in one call, and is then far faster: more than 50,000 a second here. v0.3 has no such call yet.

### Write and run 100,000 jobs

River pauses between two fetches, 100 ms by default. With 16 workers it can then run at most 160 jobs a second, whatever the database can do. A pause of 2 ms is not its default, but it shows what River can do. More workers would raise the default number too.

| Other jobs waiting | System | Jobs a second | Pickup p50 | Pickup p99 | Database CPU a job |
|---|---|---|---|---|---|
| 0 | v0.3 | 398 (369 to 400) | 8.67 ms (8.57 ms to 8.77 ms) | 50.20 ms (16.09 ms to 74.39 ms) | 3.10 ms (3.05 ms to 3.75 ms) |
| 0 | River, its default pause | 159 | 2.63 ms (2.61 ms to 2.64 ms) | 597.51 ms (481.27 ms to 648.73 ms) | 0.56 ms (0.56 ms to 0.56 ms) |
| 0 | River, pause of 2 ms | 3,193 (3,178 to 3,196) | 2.36 ms (2.35 ms to 2.57 ms) | 3.46 ms (3.24 ms to 4.30 ms) | 0.58 ms (0.58 ms to 0.60 ms) |
| 1,000,000 | v0.3 | 336 (328 to 338) | 17.56 ms (16.80 ms to 17.67 ms) | 71.60 ms (26.56 ms to 74.86 ms) | 3.63 ms (3.58 ms to 3.70 ms) |
| 1,000,000 | River, its default pause | 159 | 3.97 ms (3.95 ms to 4.01 ms) | 524.15 ms (407.60 ms to 639.08 ms) | 0.59 ms (0.59 ms to 0.60 ms) |
| 1,000,000 | River, pause of 2 ms | 2,842 (2,792 to 2,964) | 3.25 ms (2.72 ms to 3.71 ms) | 4.74 ms (4.52 ms to 4.95 ms) | 0.65 ms (0.64 ms to 0.66 ms) |

**Pickup** is the time from the write of one job to its start, on a queue that is otherwise idle: 100 single jobs, one after the other, after the big batch. Here the same program writes the jobs and runs them. When another program writes them, v0.3 needs [`WithListener`](../layers/backends.md) to start them at once, else it looks once a second. River listens by default.

River with a pause of 2 ms is 8 times as fast as v0.3. We had set ourselves a goal of at most 2 times, and v0.3.0 misses it. The reason is the number of statements for one job, see [In short](#in-short). Our other goal was to be at most 2 times slower with 1,000,000 jobs waiting. The jobs a second keep it. The pickup p50 is just over it, 17.56 ms against 8.67 ms.

The next parts have no River numbers. River's open-source release has no limit per key, no signals, and no parent and child jobs. It has steps inside a job, but saves them when the attempt ends, so we did not compare them.

## v0.3 on Postgres

### Take runs from a long queue

One claim takes 10 runs.

| Runs waiting | Which | Mean | p99 |
|---|---|---|---|
| 0 | none | 8.50 ms (8.39 ms to 10.02 ms) | 11.35 ms (10.24 ms to 61.79 ms) |
| 100,000 | of another flow | 8.46 ms (8.46 ms to 8.47 ms) | 10.25 ms (9.46 ms to 10.36 ms) |
| 1,000,000 | of another flow | 8.81 ms (8.68 ms to 9.89 ms) | 10.95 ms (10.62 ms to 49.16 ms) |
| 100,000 | of the same flow | 8.67 ms (8.57 ms to 8.78 ms) | 10.32 ms (10.15 ms to 10.76 ms) |
| 1,000,000 | of the same flow | 8.79 ms (8.77 ms to 8.83 ms) | 11.28 ms (9.75 ms to 13.28 ms) |

### Many slots of one key already held

10,000 jobs start under a key that has room for all of them.

| Slots of the key already held | Jobs a second |
|---|---|
| 0 | 259 (212 to 327) |
| 100,000 | 249 (238 to 308) |

### Flows with ten saved calls

10,000 runs, each with 10 calls that do nothing. The second line is SQLite, on another machine, at the later commit, and without the wait for the disk.

| Storage | Runs a second | Calls a second |
|---|---|---|
| Postgres | 75 (73 to 76) | 746 (725 to 758) |
| SQLite | 126 (124 to 126) | 1,255 (1,243 to 1,263) |

### Wake latency

| Woken by | p50 | p95 | p99 | Under 100 ms |
|---|---|---|---|---|
| LISTEN/NOTIFY | 5.79 ms (5.74 ms to 6.06 ms) | 97.00 ms (50.33 ms to 126.33 ms) | 201.37 ms (166.36 ms to 244.94 ms) | 95.2 % (93.5 % to 97.3 %) |
| polling only | 498.60 ms (497.96 ms to 505.41 ms) | 980.11 ms (977.97 ms to 981.19 ms) | 1034.02 ms (1018.64 ms to 1034.46 ms) | 9.1 % (8.3 % to 9.5 %) |

On this machine about 1 signal in 20 took longer than 100 ms. Our goal was at most 1 in 100, so v0.3.0 misses it here. On the machine of the [v0.2.8 comparison](#wake-a-waiting-run) all signals to v0.3 came under 100 ms. The likely cause is the disk of that machine, which stalls at times. We looked for it later, on another machine of the same type, in two rounds. There a plain `INSERT` of one row was as slow at times (p99 144 and 94 ms). With Postgres not waiting for the disk (`synchronous_commit = off`), the p99 of a wake fell from 180 and 92 ms to 8 and 7 ms. A wake needs several commits, so it feels such a disk more than one write does. On five other machines the p99 was 8 to 23 ms. When nothing wakes the worker, it looks once a second, so half a second is what to expect. [Backends](../layers/backends.md) says how to turn the notice on.

### One limit key

The same test as [above](#one-limit-key), on another machine.

| Runs | Jobs a second | Most at once |
|---|---|---|
| 10,000 | 130 (125 to 131) | 10 |

### Many children

One run starts many children with `Spawn` and waits for all of them. There are 4 workers with 16 slots and 20 connections each. In the test with 10,000 they had 2,600 slots each, so that all children could run at once.

| Children | All end at once | Total time | Ends saved a second | Passes of the parent |
|---|---|---|---|---|
| 1,000 | no | 3.4 s (3.0 s to 3.8 s) | 381 (327 to 452) | 2 |
| 10,000 | yes | 31.8 s (31.7 s to 32.0 s) | 653 (651 to 653) | 2 |
| 100,000 | no | 380.9 s (376.8 s to 388.1 s) | 281 (277 to 285) | 2 |

A group whose children all end at the same moment saves about 650 ends a second. That is about the most one group can do on this machine, since the children of a group are counted one after the other. In that test the last child waited 15 seconds for its turn, so it ran with a lease of a minute.

The parent makes its children one by one. For 100,000 that took 357 of the 381 seconds. The tested commit had to finish it within one lease, so that test ran with a lease of 15 minutes. v0.3.0 renews the lease meanwhile, and needs no longer one.

### A long history

Each pass reads the whole history of a run again, and so does each new call. So a run with 10 times as many calls costs far more than 10 times the time. The rows with 20,000 calls are over the default [limits](limits.md#numbers), which we raised for this test. Most calls were copied into the history, not made one by one.

| Output of each call | Calls saved | Bytes read | Whole pass | One new call |
|---|---|---|---|---|
| 200 B | 1,000 | 0.59 MB | 30.54 ms (28.70 ms to 30.55 ms) | 14.83 ms (14.78 ms to 15.73 ms) |
| 200 B | 2,000 | 1.18 MB | 52.97 ms (51.04 ms to 53.12 ms) | 25.55 ms (24.96 ms to 26.18 ms) |
| 200 B | 10,000 | 5.91 MB | 255.81 ms (250.06 ms to 257.61 ms) | 122.15 ms (120.83 ms to 123.14 ms) |
| 200 B | 20,000 | 11.87 MB | 540.30 ms (534.60 ms to 542.09 ms) | 260.12 ms (259.41 ms to 290.20 ms) |
| 2,048 B | 1,000 | 3.05 MB | 64.89 ms (64.68 ms to 65.67 ms) | 28.94 ms (28.90 ms to 29.43 ms) |
| 2,048 B | 2,000 | 6.11 MB | 124.91 ms (123.44 ms to 126.49 ms) | 56.12 ms (55.63 ms to 56.50 ms) |
| 2,048 B | 10,000 | 30.55 MB | 634.37 ms (625.87 ms to 638.49 ms) | 285.05 ms (273.11 ms to 289.81 ms) |
| 2,048 B | 20,000 | 61.15 MB | 1216.30 ms (1200.25 ms to 1242.23 ms) | 567.45 ms (557.21 ms to 574.54 ms) |

### The goroutine check

[`CheckGoroutines`](https://pkg.go.dev/github.com/ubgo/workflow/engine#CheckGoroutines) finds calls made from the wrong goroutine. On Postgres your program then uses 4 to 12 % more CPU for a call. Beside the write of the call, which takes about 5 ms, that is 1 to 3 %.

| Storage | Depth of the stack | CPU a call, check off | Check on |
|---|---|---|---|
| memory | 10 | 68.2 µs (68.1 µs to 68.3 µs) | 144.2 µs (140.6 µs to 144.4 µs) |
| memory | 200 | 70.5 µs (70.2 µs to 70.8 µs) | 378.4 µs (375.8 µs to 379.6 µs) |
| Postgres | 10 | 1361.7 µs (1353.9 µs to 1369.5 µs) | 1416.1 µs (1403.5 µs to 1416.4 µs) |
| Postgres | 200 | 1368.1 µs (1364.1 µs to 1372.8 µs) | 1529.3 µs (1525.7 µs to 1531.7 µs) |

## v0.3 on SQLite

### Take runs from a long queue

| Runs waiting | Which | Mean | p99 |
|---|---|---|---|
| 0 | none | 1.72 ms (1.72 ms to 2.11 ms) | 4.08 ms (3.94 ms to 9.55 ms) |
| 1,000,000 | of another flow | 2.29 ms (2.23 ms to 2.32 ms) | 7.17 ms (7.04 ms to 7.37 ms) |
| 1,000,000 | of the same flow | 2.40 ms (2.37 ms to 2.50 ms) | 7.83 ms (7.38 ms to 8.42 ms) |

The goal is a claim at most 2 times slower with 1,000,000 runs waiting. It is kept here, at p99 only just: 1.4 times on average, and 1.9 times at p99. An earlier run, on another machine and with an older SQLite driver, missed it with 2.04 times at p99.

### Write and run 100,000 jobs

| Other jobs waiting | Jobs a second | Pickup p50 | Pickup p99 |
|---|---|---|---|
| 0 | 767 (766 to 768) | 1.57 ms (1.57 ms to 1.61 ms) | 4.98 ms (4.68 ms to 5.16 ms) |
| 1,000,000 | 743 (742 to 745) | 1.76 ms (1.74 ms to 1.77 ms) | 5.45 ms (5.18 ms to 5.60 ms) |

## Run it yourself

You need a Postgres that nothing else uses. The benchmark makes its own databases and drops them after.

```sh
export BENCH_PG_DSN_FILE=/path/to/a/file/with/the/dsn
task bench                      # every part, takes hours
task bench -- e2e upgrade       # some parts
BENCH_REPEATS=3 task bench      # the middle of three runs
```

## The machines

| Part | Processor |
|---|---|
| `upgrade` | AMD EPYC 9V45 96-Core |
| `insert-100k` | AMD EPYC 9V74 80-Core |
| `insert-1m` | AMD EPYC 9V45 96-Core |
| `e2e` | AMD EPYC 7763 64-Core |
| `claim` | Intel Xeon Platinum 8370C |
| `admission` | AMD EPYC 9V74 80-Core |
| `calls` | AMD EPYC 7763 64-Core |
| `wake` | AMD EPYC 9V74 80-Core |
| `limits` | AMD EPYC 9V45 96-Core |
| `goroutines` | Intel Xeon Platinum 8370C |
| `history` | AMD EPYC 9V45 96-Core |
| `fanout` | Intel Xeon Platinum 8370C |
| `sqlite` | Intel Xeon 6975P-C |
