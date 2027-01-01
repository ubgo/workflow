# Rate limits

Alice's shop has five new products, and Bob's partner site must hear of each. The partner allows two requests at once and one more each second. The sixth request in a second gets an error, and after enough of those the partner blocks the account. So the flow has to be slower than it could be.

The package [`ratelimit`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit) does this with a **bucket**. Each request pours something in, and the bucket leaks at a steady rate. When there is no room, the request waits.

## Make a limit

<!-- snippet: examples/ratelimit/main.go#limit -->
```go
// Two at once, and one more each second.
spec := ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 1}
limit, err := ratelimit.New(&ratelimit.MemoryBuckets{}, spec, ratelimit.WithClock(clk))
if err != nil {
	return err
}
```

- `Capacity` is how much may come at once.
- `LeakPerSecond` is how fast room comes back. A service that allows 100 requests in any minute counts both numbers: `Capacity` plus 60 times `LeakPerSecond` must be at most 100. Take 10 and `90.0 / 60`. With 100 and `100.0 / 60`, 200 requests go out in the first minute.
- The first argument is where the levels are kept. [`MemoryBuckets`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit#MemoryBuckets) is for one process.
- The clock is there for the example. Without the option it is the real one.

One limit holds many buckets, one for each **key**. If the partner counts for each shop, the key is the shop.

## Take room in the flow

<!-- snippet: examples/ratelimit/main.go#take -->
```go
push := workflow.Define("products.push", func(ctx workflow.Ctx, shop string) (int, error) {
	for _, p := range products {
		if err := ratelimit.Hold(ctx, "room", limit, shop, 1); err != nil {
			return 0, err
		}
		if _, err := workflow.Do(ctx, "push", upstream, p); err != nil {
			return 0, err
		}
	}
	return len(products), nil
})
```

[`Hold`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit#Hold) stands before the call that needs room. Its arguments are the id of the call, the limit, the key, and the cost of this request.

The example prints when each request came:

<!-- snippet: examples/ratelimit/output.txt#take -->
```text
+0s lamp
+0s chair
+1s table
+2s clock
+3s mirror
```

Two went at once, and then one each second.

`Hold` is a saved call. It reserves the next free place in the bucket, and if that place is later, the run waits for it like in a `Sleep`. No worker is held, and the program may stop meanwhile. If a thousand runs want the same bucket, each gets its own place in the row, waits once, and goes. On the next pass the place is read from the history, so nothing is taken twice.

## Take room inside an action

`Hold` has a limit of its own: it pays for **one** request. If the call after it fails and has a retry, the second try goes out without asking the bucket. The same is true after a reset from that call.

A call with retries should ask inside the action, where every try passes:

<!-- snippet: examples/ratelimit/main.go#inside -->
```go
// Run implements workflow.Action. Every try asks the bucket first.
func (u *Upstream) Run(ctx context.Context, product string) (string, error) {
	if u.limit != nil {
		if err := u.limit.TakeOrSnooze(ctx, "acme", 1); err != nil {
			return "", err // not now: the call comes back when there is room
		}
	}
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("products.push: called outside a flow, so there is no key")
	}
	return u.push(key, product)
}
```

[`TakeOrSnooze`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit#Limit.TakeOrSnooze) takes room or, when there is none, returns an answer that means "not now, ask me again in this time". It is not a failed try. Here the partner is busy twice, the retry comes after a second, and the bucket gives one place in ten seconds:

<!-- snippet: examples/ratelimit/output.txt#inside -->
```text
+0s lamp: busy
+10s lamp: busy
+20s lamp
```

A call may be put off like this 100 times. After that it fails. Where hundreds of calls wait for a small bucket, use `Take` and give the call a `Retry` with an `Until`, an `Initial` and no `Attempts`: it then tries until that time is over, and `Initial` is the pause after any other error.

Which one to use:

| | `ratelimit.Hold` in the flow | `TakeOrSnooze` in the action |
|---|---|---|
| Counts | the first try | every try |
| A long row of runs | each waits once | each comes back and asks again |
| After an hour with no worker | all whose time has passed go at once | the bucket still counts |
| The cost is known | before the call | only by the action, such as the price of a query |

Two more methods fit inside an action. [`Take`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit#Limit.Take) returns `ErrThrottled` at once when there is no room, and spends a try. [`TryTake`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit#Limit.TryTake) takes nothing then, and tells you how long until there is room.

## One bucket for all workers

Six workers with a `MemoryBuckets` each send six times too much. They have to share the levels. Keep them in the database your runs are in. `sqlstore` has the table, and a small type fits it to this package:

<!-- snippet: examples/ratelimit/main.go#shared -->
```go
// shared keeps the buckets in the database, for every process on it. They leak
// by the database's clock, so the time ratelimit gives is not needed.
type shared struct{ b *sqlstore.Buckets }

func (s shared) Take(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
	return s.b.Take(ctx, key, spec.Capacity, spec.LeakPerSecond, cost)
}

func (s shared) Reserve(ctx context.Context, key string, spec ratelimit.BucketSpec, cost float64, _ time.Time) (time.Duration, error) {
	return s.b.Reserve(ctx, key, spec.Capacity, spec.LeakPerSecond, cost)
}

func (s shared) Observe(ctx context.Context, key string, spec ratelimit.BucketSpec, level float64, _ time.Time) error {
	return s.b.Observe(ctx, key, spec.Capacity, spec.LeakPerSecond, level)
}
```

<!-- snippet: examples/ratelimit/main.go#shared-limit -->
```go
limit, err := ratelimit.New(shared{store.Buckets()}, ratelimit.BucketSpec{Capacity: 2, LeakPerSecond: 0.001})
```

A row in the table is one bucket. Once the bucket has been empty for up to an hour, the next prune deletes its row ([Retention](../start/production.md#retention)), so a key for each customer costs nothing for ever.

The example opens one file twice, as two processes would, and asks for three places in a bucket for two:

<!-- snippet: examples/ratelimit/output.txt#shared -->
```text
request 1: must wait: false
request 2: must wait: false
request 3: must wait: true
```

Your own place for the levels, such as a cache server, is a [`BucketStore`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit#BucketStore). It has three methods. Read, decide and write must be one step there, or two workers take the last place together.

## When the other side tells you

Some services say in each answer how much you have used. Your bucket cannot know about requests that other programs made with the same account. Pass the number on with [`Observe`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit#Limit.Observe): the bucket then counts at least what the service counts, so your next request waits long enough.

## What to expect

The bucket may count too much, never too little: it never gives one place twice. If a worker dies after it took a place and before the request went out, that place is lost, and the next request comes a moment later than it could.

**After a stop, `Hold` lets a burst through.** It gives each run a time, and the time passes also while no worker runs. If the workers are down for an hour, the runs whose times fell into that hour all send at once when they are back. Where the other side punishes that, ask [inside the action](#take-room-inside-an-action), which looks at the bucket at the moment of the request.

So keep the numbers a little below what the other side allows. A service that counts in fixed minutes, or with a clock of its own, may be stricter than your bucket at some moments. Keep a retry on the call, for that one answer that says "too many".

## Pitfalls

- **A cost larger than the bucket.** It can never fit. The call fails at once with `ErrMisuse`, and waiting would not help.
- **An id that ends in `.wait`.** `Hold` saves its wait as a second call, named like your id with `.wait` at the end. Such an id is refused, and so is one of more than 123 characters.
- **Another clock.** With a fake clock in the engine or in `RunInline`, give the limit the same one, or the waits do not fit.
- **This is not the limit on runs.** "At most three runs for each customer at a time" is [`LimitBy`](../start/workers.md#queues-and-limits) on the flow. It counts runs, not requests per second.

## Next

- [Errors and retries](../concepts/errors-and-retries.md#what-an-action-can-answer): the other answers an action can give.
- [Backends](../layers/backends.md): the database the shared bucket lives in.
