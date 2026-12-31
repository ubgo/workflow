# Benchmarks

How fast v0.3 is on Postgres and SQLite, beside v0.2.8 of this library and beside River, a job queue for Go and Postgres. River is faster than v0.3 at plain jobs, and this page says by how much and why.

## In short

- **Moving from v0.2.8:** v0.3 was faster in every test of jobs on the same machine. End to end the middle run was 3 times as fast. Writing jobs gained least, 13 to 21 %.
- **Against River, plain jobs:** River writes jobs about 2 times as fast. With its pause between two fetches set to 2 ms, it runs them 8 times as fast.
- **Why:** v0.3 sends about 18 statements to the database for one job, 4 of them `BEGIN` or `COMMIT` (counted by `pg_stat_statements` over 6,000 jobs, less those over 2,000, at commit `43910521`). It writes the run, takes it, and saves its end, each in a transaction of its own.
- **An older state was slower.** At commit `fa3db3f7`, whose numbers stood here before, it was 32 statements. Run in turn on one machine, three times each, the older state ran 377 jobs a second and commit `43910521` ran 589.
- **A long queue costs little speed.** With 1,000,000 other jobs waiting, v0.3 ran as many jobs a second, but a single job took twice as long to start (11.5 ms, not 5.1 ms).
- **A signal wakes a run in about 5 ms**, but on machines of one type, probably with a disk that stalls at times, 1 in 20 took longer than 100 ms.
- **Starting 100,000 children takes long**, 11 minutes here. It got slower than in an older state, see [Many children](#many-children).

With longer jobs the difference to River shrinks. 16 slots with jobs of 50 ms can run at most 320 a second in any library. v0.3 stays below that, since a slot is also busy while the job is taken and saved. More slots help until the database is full. We did not measure this. If you need thousands of small jobs a second on one database, River is the better choice today.

## How it was measured

- **Machine:** runners of GitHub Actions with 4 CPUs and 16 GB of memory. The benchmark, the workers and Postgres share these 4 CPUs.
- **Versions:** v0.3 at commit `7ea34435`, River v0.51.3, Postgres 18.7 with its default settings, `modernc.org/sqlite` v1.46.1, Go 1.27.4, on 2026-12-31.
- **Three runs each.** A number is the middle one, with the lowest and the highest in brackets. A number without brackets was the same in all three.
- **Compare inside a table, not between tables.** Each part ran on a machine of its own, and these differ a lot: v0.3 wrote 639 jobs a second on one and 1,064 on another. The list is [at the end](#the-machines).
- **The job does nothing**, unless a section says so. It has 256 bytes of input. So these numbers show the cost of the queue alone, not of your work.
- **Settings**, unless a section says something else: one worker with 16 slots (`MaxWorkers` 16 in River), 16 database connections, and 8 goroutines that write jobs.
- **Waiting for the disk:** Postgres waits for it at each commit. SQLite does not here (`synchronous=NORMAL` in WAL mode), so do not compare the two.

## v0.3 beside v0.2.8

These ran on the same machine. In each test the three runs of v0.3 came first, then the three of v0.2.8.

### Write jobs

| Jobs written | Version | Jobs a second |
|---|---|---|
| 100,000, 1 at a time | v0.3 | 734 (689 to 736) |
| 100,000, 1 at a time | v0.2.8 | 608 (606 to 612) |
| 100,000, 8 at a time | v0.3 | 2,961 (2,925 to 3,049) |
| 100,000, 8 at a time | v0.2.8 | 2,629 (2,611 to 2,652) |

### Write and run 10,000 jobs

| Version | Jobs a second | Database CPU a job |
|---|---|---|
| v0.3 | 956 (818 to 968) | 1.39 ms (1.37 ms to 1.59 ms) |
| v0.2.8 | 303 (233 to 359) | 10.47 ms (8.47 ms to 14.03 ms) |

There are 10,000 jobs here and not 100,000, because v0.2.8 did not finish 100,000 in 30 minutes. The three runs lie far apart, but the slowest of v0.3 was still twice as fast as the best of v0.2.8.

### One limit key

10,000 jobs share one key that lets 10 run at once. Each job takes 10 ms. There are 8 workers with 16 slots and 10 connections each.

| Version | Jobs a second | Most at once |
|---|---|---|
| v0.3 | 120 | 10 |
| v0.2.8 | 96 (82 to 98) | 10 |

An older state of v0.3 was once the slower one, 93 jobs a second against 121, in two separate runs on different machines. One busy key is slow in both versions: 10 at once with 10 ms each could reach 1,000 jobs a second.

### Wake a waiting run

A signal comes from another process to one of 1,000 waiting runs. The time is from just before the send until the run goes on. For v0.3 it ends when a worker has taken the run up again. For v0.2.8 it ends a little later, when the step after the wait begins, so a part of the difference comes from the measurement.

| Version | Woken by | p50 | p95 | p99 |
|---|---|---|---|---|
| v0.3 | LISTEN/NOTIFY | 5.57 ms (5.46 ms to 5.83 ms) | 6.55 ms (6.25 ms to 6.64 ms) | 8.27 ms (7.61 ms to 9.51 ms) |
| v0.2.8 | LISTEN/NOTIFY | 8.12 ms (8.00 ms to 8.49 ms) | 11.62 ms (9.61 ms to 126.18 ms) | 102.72 ms (95.79 ms to 142.92 ms) |
| v0.3 | polling only | 492.19 ms (491.00 ms to 492.71 ms) | 960.56 ms (958.05 ms to 961.92 ms) | 999.47 ms (997.17 ms to 1000.70 ms) |
| v0.2.8 | polling only | 378.77 ms (349.97 ms to 503.46 ms) | 957.24 ms (946.68 ms to 960.63 ms) | 1001.74 ms (998.52 ms to 1007.55 ms) |

## v0.3 beside River

### Write jobs

| Jobs | Written | System | Jobs a second |
|---|---|---|---|
| 100,000 | 1 at a time | v0.3 | 639 (632 to 686) |
| 100,000 | 1 at a time | River | 1,259 (1,151 to 1,428) |
| 100,000 | 8 at a time | v0.3 | 2,017 (2,006 to 2,042) |
| 100,000 | 8 at a time | River | 4,127 (3,472 to 4,497) |
| 1,000,000 | 1 at a time | v0.3 | 1,064 (1,059 to 1,072) |
| 1,000,000 | 1 at a time | River | 2,262 (2,244 to 2,262) |
| 1,000,000 | 8 at a time | v0.3 | 3,341 (3,305 to 3,378) |
| 1,000,000 | 8 at a time | River | 8,094 (8,088 to 8,099) |

The jobs were written one by one. River can also write many in one call, and is then far faster: more than 50,000 a second here. v0.3 has no such call yet.

### Write and run 100,000 jobs

River pauses between two fetches, 100 ms by default. With 16 workers it can then run at most 160 jobs a second, whatever the database can do. A pause of 2 ms is not its default, but it shows what River can do. More workers would raise the default number too.

| Other jobs waiting | System | Jobs a second | Pickup p50 | Pickup p99 | Database CPU a job |
|---|---|---|---|---|---|
| 0 | v0.3 | 373 (373 to 424) | 5.09 ms (5.00 ms to 5.23 ms) | 86.77 ms (53.24 ms to 87.52 ms) | 1.88 ms (1.81 ms to 1.91 ms) |
| 0 | River, its default pause | 157 (156 to 157) | 2.37 ms (2.25 ms to 2.38 ms) | 535.02 ms (521.42 ms to 662.02 ms) | 0.43 ms (0.42 ms to 0.46 ms) |
| 0 | River, pause of 2 ms | 3,051 (2,686 to 3,094) | 2.11 ms (2.02 ms to 2.12 ms) | 80.35 ms (77.84 ms to 119.76 ms) | 0.40 ms (0.38 ms to 0.41 ms) |
| 1,000,000 | v0.3 | 373 (362 to 377) | 11.54 ms (11.12 ms to 13.14 ms) | 136.13 ms (127.40 ms to 260.42 ms) | 2.29 ms (2.16 ms to 2.45 ms) |
| 1,000,000 | River, its default pause | 155 | 3.81 ms (3.80 ms to 3.83 ms) | 551.98 ms (494.68 ms to 565.07 ms) | 0.48 ms (0.46 ms to 0.49 ms) |
| 1,000,000 | River, pause of 2 ms | 2,126 (1,553 to 2,450) | 2.17 ms (2.13 ms to 2.20 ms) | 285.03 ms (168.79 ms to 296.71 ms) | 0.41 ms (0.41 ms to 0.42 ms) |

**Pickup** is the time from the write of one job to its start, on a queue that is otherwise idle: 100 single jobs, one after the other, after the big batch. Here the same program writes the jobs and runs them. When another program writes them, v0.3 needs [`WithListener`](../layers/backends.md) to start them at once, else it looks once a second. River listens by default.

River with a pause of 2 ms is 8 times as fast as v0.3, and 6 times with 1,000,000 jobs waiting. We had set ourselves a goal of at most 2 times, and v0.3.0 misses it. The reason is the number of statements for one job, see [In short](#in-short). Our other goal was to be at most 2 times slower with 1,000,000 jobs waiting. The jobs a second keep it. The pickup p50 misses it, 11.54 ms against 5.09 ms.

The next parts have no River numbers. River's open-source release has no limit per key, no signals, and no parent and child jobs. It has steps inside a job, but saves them when the attempt ends, so we did not compare them.

## v0.3 on Postgres

### Take runs from a long queue

One claim takes 10 runs.

| Runs waiting | Which | Mean | p99 |
|---|---|---|---|
| 0 | none | 4.52 ms (4.10 ms to 6.87 ms) | 23.58 ms (19.44 ms to 134.98 ms) |
| 100,000 | of another flow | 5.11 ms (4.02 ms to 5.44 ms) | 37.56 ms (20.35 ms to 45.11 ms) |
| 1,000,000 | of another flow | 5.35 ms (4.04 ms to 8.92 ms) | 32.50 ms (9.73 ms to 169.47 ms) |
| 100,000 | of the same flow | 6.40 ms (4.74 ms to 17.42 ms) | 80.47 ms (9.57 ms to 275.12 ms) |
| 1,000,000 | of the same flow | 5.07 ms (4.56 ms to 5.13 ms) | 24.54 ms (17.00 ms to 38.31 ms) |

### Many slots of one key already held

10,000 jobs start under a key that has room for all of them.

| Slots of the key already held | Jobs a second |
|---|---|
| 0 | 202 (200 to 242) |
| 100,000 | 223 (192 to 249) |

### Flows with ten saved calls

10,000 runs, each with 10 calls that do nothing. The second line is SQLite, on another machine and without the wait for the disk.

| Storage | Runs a second | Calls a second |
|---|---|---|
| Postgres | 140 (140 to 141) | 1,404 (1,396 to 1,412) |
| SQLite | 59 (59 to 73) | 593 (592 to 728) |

### Wake latency

| Woken by | p50 | p95 | p99 | Under 100 ms |
|---|---|---|---|---|
| LISTEN/NOTIFY | 4.65 ms (4.56 ms to 5.03 ms) | 95.81 ms (27.00 ms to 109.68 ms) | 214.87 ms (204.81 ms to 233.52 ms) | 95.1 % (94.3 % to 97.4 %) |
| polling only | 495.68 ms (490.39 ms to 502.14 ms) | 962.83 ms (960.51 ms to 980.93 ms) | 1003.68 ms (1002.01 ms to 1060.28 ms) | 9.2 % (7.8 % to 10.3 %) |

On this machine about 1 signal in 20 took longer than 100 ms. Our goal was at most 1 in 100, so v0.3.0 misses it here. On the machine of the [v0.2.8 comparison](#wake-a-waiting-run) no more than 4 of 1,000 signals to v0.3 took longer. The likely cause is the disk of that machine, which stalls at times. An earlier run on a machine of the same type had it too. We looked for it on a third one of that type, with an older state of v0.3, in two rounds. There a plain `INSERT` of one row was as slow at times (p99 144 and 94 ms). With Postgres not waiting for the disk (`synchronous_commit = off`), the p99 of a wake fell from 180 and 92 ms to 8 and 7 ms. A wake needs several commits, so it feels such a disk more than one write does. On five other machines the p99 was 8 to 23 ms. When nothing wakes the worker, it looks once a second, so half a second is what to expect. [Backends](../layers/backends.md) says how to turn the notice on.

### One limit key

The same test as [above](#one-limit-key), on another machine.

| Runs | Jobs a second | Most at once |
|---|---|---|
| 10,000 | 153 (146 to 155) | 10 |

### Many children

One run starts many children with `Spawn` and waits for all of them. There are 4 workers with 16 slots and 20 connections each. In the test with 10,000 they had 2,600 slots each, so that all children could run at once.

| Children | All end at once | Total time | Ends saved a second | Passes of the parent |
|---|---|---|---|---|
| 1,000 | no | 3.0 s (2.7 s to 3.2 s) | 366 (339 to 413) | 2 |
| 10,000 | yes | 27.7 s (26.5 s to 27.7 s) | 1,106 (1,065 to 1,117) | 2 |
| 100,000 | no | 692.2 s (690.8 s to 708.3 s) | 146 (143 to 146) | 2 |

A group whose children all end at the same moment saves about 1,100 ends a second. That is about the most one group can do on this machine, since the children of a group are counted one after the other. In that test the last child waited 9 seconds for its turn, so it ran with a lease of a minute.

The parent starts its children in parts of 100 and renews its lease between two parts. Each part writes the list of all children again, so 100,000 take far longer than 10 times 10,000: the start alone took 687 of the 692 seconds. Parts of 100 are safe on a slow database, but they cost time. We ran three states in turn on one machine, two times each. With parts of 100, as in v0.3.0, 100,000 children were started in 475 and 477 seconds. With parts of 500 it was 217 and 227 seconds, and the older state `fa3db3f7`, which wrote 500 to a transaction, took 259 and 260. With 10,000 children the difference is 2 seconds. This test ran with a lease of 15 minutes; since the lease is renewed meanwhile, a group of this size should not need one so long, but we did not measure that.

### A long history

Each pass reads the whole history of a run again, and so does each new call. So a run with 10 times as many calls costs far more than 10 times the time. The rows with 20,000 calls are over the default [limits](limits.md#numbers), which we raised for this test. Most calls were copied into the history, not made one by one.

| Output of each call | Calls saved | Bytes read | Whole pass | One new call |
|---|---|---|---|---|
| 200 B | 1,000 | 0.59 MB | 46.93 ms (46.87 ms to 48.09 ms) | 22.97 ms (22.81 ms to 23.39 ms) |
| 200 B | 2,000 | 1.18 MB | 87.33 ms (86.55 ms to 91.61 ms) | 41.81 ms (41.22 ms to 49.20 ms) |
| 200 B | 10,000 | 5.91 MB | 403.16 ms (401.54 ms to 498.84 ms) | 192.44 ms (190.63 ms to 199.22 ms) |
| 200 B | 20,000 | 11.87 MB | 808.23 ms (807.50 ms to 822.26 ms) | 390.52 ms (390.48 ms to 396.07 ms) |
| 2,048 B | 1,000 | 3.05 MB | 101.67 ms (98.97 ms to 102.85 ms) | 47.11 ms (45.13 ms to 47.28 ms) |
| 2,048 B | 2,000 | 6.11 MB | 190.49 ms (186.83 ms to 195.80 ms) | 86.89 ms (85.53 ms to 87.82 ms) |
| 2,048 B | 10,000 | 30.55 MB (30.54 MB to 30.55 MB) | 889.74 ms (883.46 ms to 891.94 ms) | 410.04 ms (400.37 ms to 410.39 ms) |
| 2,048 B | 20,000 | 61.15 MB (61.13 MB to 61.15 MB) | 1757.72 ms (1750.27 ms to 1780.32 ms) | 816.09 ms (798.10 ms to 828.99 ms) |

### The goroutine check

[`CheckGoroutines`](https://pkg.go.dev/github.com/ubgo/workflow/engine#CheckGoroutines) finds calls made from the wrong goroutine. On Postgres your program then uses 6 to 10 % more CPU for a call. Beside the write of the call, which takes about 4 ms, that is up to 3 %.

| Storage | Depth of the stack | CPU a call, check off | Check on |
|---|---|---|---|
| memory | 10 | 41.9 µs (41.8 µs to 42.8 µs) | 75.3 µs (75.2 µs to 76.2 µs) |
| memory | 200 | 42.0 µs (42.0 µs to 42.1 µs) | 194.4 µs (189.9 µs to 195.3 µs) |
| Postgres | 10 | 790.2 µs (789.5 µs to 875.4 µs) | 841.0 µs (807.3 µs to 853.2 µs) |
| Postgres | 200 | 822.2 µs (810.6 µs to 829.1 µs) | 907.8 µs (839.9 µs to 938.0 µs) |

## v0.3 on SQLite

### Take runs from a long queue

| Runs waiting | Which | Mean | p99 |
|---|---|---|---|
| 0 | none | 4.39 ms (3.42 ms to 4.85 ms) | 40.94 ms (37.55 ms to 60.40 ms) |
| 1,000,000 | of another flow | 4.44 ms (4.22 ms to 5.10 ms) | 24.55 ms (23.14 ms to 29.04 ms) |
| 1,000,000 | of the same flow | 5.69 ms (4.58 ms to 5.93 ms) | 50.72 ms (27.91 ms to 54.17 ms) |

The goal is a claim at most 2 times slower with 1,000,000 runs waiting. It is kept here: 1.3 times on average, and 1.2 times at p99. The p99 is high in every line, also with nothing waiting: the disk of this machine stalls at times.

### Write and run 100,000 jobs

| Other jobs waiting | Jobs a second | Pickup p50 | Pickup p99 |
|---|---|---|---|
| 0 | 454 (381 to 460) | 1.77 ms (1.74 ms to 1.77 ms) | 11.37 ms (10.85 ms to 12.98 ms) |
| 1,000,000 | 401 (385 to 410) | 2.03 ms (2.01 ms to 2.04 ms) | 6.24 ms (2.62 ms to 12.54 ms) |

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
| `upgrade` | INTEL XEON PLATINUM 8573C |
| `insert-100k` | AMD EPYC 9V74 80-Core |
| `insert-1m` | Intel Xeon 6975P-C |
| `e2e` | AMD EPYC 9V74 80-Core |
| `claim` | AMD EPYC 9V74 80-Core |
| `admission` | AMD EPYC 9V74 80-Core |
| `calls` | Intel Xeon 6975P-C |
| `wake` | AMD EPYC 9V74 80-Core |
| `limits` | AMD EPYC 9V45 96-Core |
| `goroutines` | AMD EPYC 9V45 96-Core |
| `history` | INTEL XEON PLATINUM 8573C |
| `fanout` | AMD EPYC 7763 64-Core |
| `sqlite` | AMD EPYC 9V74 80-Core |
