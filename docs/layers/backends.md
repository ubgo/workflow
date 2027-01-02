# Backends

Bob's flows run in a test, on his laptop and on six servers. The flows are the same. What differs is where a run is kept between two passes: in memory, in a file next to the program, or in the database that all six servers share. That place is the **backend**.

You choose it in one line, when you make the engine. This page helps you choose, shows what each backend can do, and how to write one.

## The ones there are

| Backend | Take it for | It loses |
|---|---|---|
| [`New`](https://pkg.go.dev/github.com/ubgo/workflow/memory#New) | tests, and work you can lose | everything, at the end of the process |
| [`Open`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#Open) on SQLite | an app on one machine | nothing |
| [`Open`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#Open) on Postgres | an app on many machines | nothing |

There is a fourth place, for a program with no engine: a folder of files. It is not a backend but a store for `RunInline`. See [Without an engine](without-an-engine.md).

Other databases are refused when you open them. That includes MySQL.

## Running it

[Workers and storage](../start/workers.md#the-same-on-a-file) has the code for both databases. What to set, and why:

- **Tables.** Call [`Migrate`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#Store.Migrate) at each deploy, before the workers start. It makes about fifteen tables whose names begin with `flow_`, and keeps its own list of migrations. When the database is newer than the program, it returns [`ErrSchemaTooNew`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#ErrSchemaTooNew) and changes nothing. [`WithTablePrefix`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#WithTablePrefix) and, on Postgres, [`WithSchema`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#WithSchema) move the tables elsewhere.
- **Driver.** You choose it, the library brings none. It must bring SQLite 3.39 or later. With `modernc.org/sqlite` take v1.46.1 or later: before it, a failed commit could leave the file locked. On Postgres, `github.com/jackc/pgx/v5/stdlib` is the tested one.
- **SQLite.** Open the file with a busy timeout and in WAL mode, and keep it on a local disk. All processes must be on one machine. Leave `synchronous` at `FULL`, which `modernc.org/sqlite` uses; with another driver, set it. With `NORMAL` in WAL mode a power cut can take back the last writes. A run that was just started is then gone, and whoever starts it again gets new keys.
- **Pool.** The store keeps a quarter of the connections for taking runs and renewing leases. Set as many idle connections as open ones. `database/sql` keeps only two idle, and then a busy worker logs in all the time.
- **Clock.** The database's clock decides what is due. The clocks of your machines need not agree.
- **Waking.** A worker looks for new work once a second. [`WithListener`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#WithListener) with `pgnotify` wakes it at once on Postgres. It needs the pgx driver and one connection of the pool for each engine, and it does not work behind a pooler in transaction mode. When it breaks, the look once a second goes on.
- **Your own transaction.** With [`Tx`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Tx) a run starts only if your transaction commits. When the runs live in another database than your data, use the [`outbox`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore/outbox) package: it writes the start next to your data and passes it on later.

## What each backend can do

Every backend can start, run, wait, retry, take over after a crash, reset and cancel. The rest are **abilities**, and a backend may lack some. This list is printed by the example, which asks both backends:

<!-- snippet: examples/backends/output.txt#abilities -->
```text
ability        for                              memory  sqlstore
queue          a worker for some queues only    yes     yes
limits         LimitBy, SetLimit                yes     yes
schedules      schedules                        yes     yes
pause          pause a queue or a flow          yes     yes
query          list runs, cancel many           yes     yes
view           a run's page, reset previews     yes     yes
prune          Retention                        yes     yes
move           move a run to a version          yes     yes
flow-versions  set or ramp a flow's version     yes     yes
nodes          the list of workers              yes     yes
needs          warn of runs without a key       yes     yes
tx             start in your transaction        no      yes
notify         wake at another process's start  no      no
```

`notify` says no for `sqlstore` because the example opened it on SQLite, without a listener. With [`WithListener`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#WithListener) on Postgres it says yes.

Your program can ask as well: [`Has`](https://pkg.go.dev/github.com/ubgo/workflow/engine/backend#Has) for a backend, `Has` for an engine. A method that needs a missing ability returns `workflow.ErrUnsupported`, and a worker with [`Needs`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Needs) does not start without it. In a test, use `workflowtest.Requires`.

## Put something around a backend

You want to know how long the database takes to hand out work. You need no backend of your own for that. Embed the one you have, and write the one method you care about:

<!-- snippet: examples/backends/main.go#wrapper -->
```go
// Timed is a backend that measures how long each claim of another one takes.
// It has every ability of the backend inside, because it embeds its type.
type Timed struct {
	*memory.Backend
	Took func(time.Duration)
}

// Claim implements backend.Backend.
func (t Timed) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	defer func(began time.Time) { t.Took(time.Since(began)) }(time.Now())
	return t.Backend.Claim(ctx, req)
}
```

<!-- snippet: examples/backends/main.go#wrapped -->
```go
eng := engine.New(Timed{Backend: memory.New(), Took: func(d time.Duration) {
	mu.Lock()
	defer mu.Unlock()
	claims++
}})
```

Embed the backend's **own type**, here `*memory.Backend`. An ability is a Go interface, and the engine asks whether your value has its methods. If you embed `backend.Backend`, only the methods every backend has come along. The engine then sees a backend with no schedules, no limits and no list of runs.

Three abilities are more than methods: queues, priority and labels. A wrapper that keeps the backend in a field, and does not embed it, has to answer for them in [`Abilities`](https://pkg.go.dev/github.com/ubgo/workflow/engine/backend#Abilities).

## Write one

There are two sizes of this work.

### Small: a store for RunInline

You want runs in one JSON file, in a bucket, or in your app's own table, for a tool without workers. All the rules about records, keys, signals and resets are written once, in [`NewStore`](https://pkg.go.dev/github.com/ubgo/workflow/journal#NewStore). You write only how a run is loaded and saved: a [`Table`](https://pkg.go.dev/github.com/ubgo/workflow/journal#Table).

<!-- snippet: examples/backends/onefile.go#table -->
```go
// oneFile is a journal.Table that keeps every run in one JSON file. It is for
// one process.
type oneFile struct {
	mu   sync.Mutex
	path string
}

// Update runs fn and saves every run it touched, all or none.
func (f *oneFile) Update(ctx context.Context, fn func(tx journal.Tx) error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	runs := oneFileTx{}
	b, err := os.ReadFile(f.path)
	if err == nil {
		err = json.Unmarshal(b, &runs)
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := fn(runs); err != nil {
		return err // nothing was written
	}
	if b, err = json.Marshal(runs); err != nil {
		return err
	}
	if err := os.WriteFile(f.path+".new", b, 0o600); err != nil {
		return err
	}
	return os.Rename(f.path+".new", f.path) // the old file or the new one; a power cut needs a Sync before
}

// oneFileTx is what one Update may touch: the runs, by id.
type oneFileTx map[journal.RunID]*journal.RunState

func (tx oneFileTx) Run(id journal.RunID) (*journal.RunState, error) { return tx[id], nil }

func (tx oneFileTx) Create(st *journal.RunState) error {
	tx[st.Run] = st
	return nil
}
```

`Update` is one transaction. It runs `fn`, and then saves every run that `fn` got or created, all of them or none. If `fn` returns an error, nothing is saved. When `Update` returns nil, the runs must be safe, since a call that was saved is not made again, and one that was lost is. This example is safe when the program is killed. Against a power cut it would also have to call `Sync` on the file and on its folder. That is the whole contract, and everything rests on it.

<!-- snippet: examples/backends/onefile.go#table-use -->
```go
for range 2 {
	store := journal.NewStore(&oneFile{path: filepath.Join(dir, "runs.json")}, journal.StoreOptions{})
	out, err := workflow.RunInline(ctx, hello, "bob", workflow.Store(store), workflow.RunIDOf("hello-bob"))
	if err != nil {
		return err
	}
	fmt.Fprintln(w, out)
}
```

<!-- snippet: examples/backends/output.txt#table -->
```text
greeting bob
hello bob
hello bob
```

Bob is greeted once. The second round finds the run in the file and returns its saved result.

A table that really stops a second process from working on the same run may set `Exclusive: true` in [`StoreOptions`](https://pkg.go.dev/github.com/ubgo/workflow/journal#StoreOptions). Then a killed run can go on at once, without waiting for its lease to end. A mutex, as here, does not reach other processes. So the example leaves it out.

Now prove it. The suites kill, reopen, and send late writes to your store:

<!-- snippet: examples/backends/suite_test.go#journal-suite -->
```go
func TestOneFileIsAStore(t *testing.T) {
	path := map[journal.InlineStore]string{}
	open := func(p string) journal.InlineStore {
		s := journal.NewStore(&oneFile{path: p}, journal.StoreOptions{})
		path[s] = p
		return s
	}
	h := journaltest.Harness{
		New:    func(t *testing.T) journal.InlineStore { return open(filepath.Join(t.TempDir(), "runs.json")) },
		Reopen: func(t *testing.T, s journal.InlineStore) journal.InlineStore { return open(path[s]) },
	}
	t.Run("journal", func(t *testing.T) { journaltest.JournalSuite(t, h) })
	t.Run("flows", func(t *testing.T) { journaltest.FlowSuite(t, h) })
}
```

### Large: a backend for an engine

[`Backend`](https://pkg.go.dev/github.com/ubgo/workflow/engine/backend#Backend) has 15 methods. Five are the store of above: `Snapshot`, `Put`, `Reset`, `Deliver` and `Input`. The other ten are about many runs and many workers.

| Group | Methods | The hard part |
|---|---|---|
| time | `Now` | one clock for all workers |
| starts | `Create`, `Get`, `Versions` | one run for one key, also when two starts come together |
| work | `Claim`, `Renew`, `Settle` | no run goes to two workers, and a write with an old lease is refused |
| people | `AcquireForOperator`, `Resume`, `Cancel` | they meet a worker that holds the run |

`Settle` is the largest. It ends a pass and, in the same write, tells the parent, frees the limit and wakes who waits. Again, `journal.NewStore` holds these rules. Build on it, as `memory` and `sqlstore` do. Read [`memory`](https://github.com/ubgo/workflow/tree/main/memory) first: it is the smallest complete backend. What every backend must decide alike, such as the version a new run gets or whether a worker can open it, is a function of `engine/backend`: [`FleetVersion`](https://pkg.go.dev/github.com/ubgo/workflow/engine/backend#FleetVersion), [`Needs`](https://pkg.go.dev/github.com/ubgo/workflow/engine/backend#Needs) and their neighbours. They read nothing, so you call them inside your own write.

Then add abilities one by one. Each is an interface of its own, such as [`Querier`](https://pkg.go.dev/github.com/ubgo/workflow/engine/backend#Querier) or [`Scheduler`](https://pkg.go.dev/github.com/ubgo/workflow/engine/backend#Scheduler). Leave out what your storage cannot do well. An honest no is better than a slow yes.

The test is one call:

<!-- snippet: examples/backends/suite_test.go#suite -->
```go
func TestTimedIsABackend(t *testing.T) {
	backendtest.Suite(t, backendtest.Harness{
		New: func(t *testing.T, c clock.Clock) backend.Backend {
			return Timed{Backend: memory.New(memory.WithClock(c)), Took: func(time.Duration) {}}
		},
	})
}
```

[`Suite`](https://pkg.go.dev/github.com/ubgo/workflow/engine/backendtest#Suite) checks the rules every backend must keep, and the abilities yours says it has. Here it runs on the wrapper from above. Three fields matter for a real one:

- `New` gives a fresh, empty backend for each test. It must read the clock it is handed, since the suite moves that clock past leases and days. A backend whose time comes from a server needs an option to take a clock in tests. One that ignores the clock fails at once.
- `Inline` gives the store that `RunInline` takes over the runs of your backend, if you have one. The suite then checks that no worker takes a run that `RunInline` is at.
- `Skip` leaves cases out, by name. Write a reason next to each. A backend with a skipped case does not keep that promise.

A pass of the suite is needed and not enough. It runs in one process. Also start two processes on your backend, kill one in the middle of a call, and count what happened. The tests of `sqlstore` do this on real databases.

## Pitfalls

- **Changing the backend does not move runs.** Let the old ones finish first, with a worker on the old backend.
- **SQLite on a network disk.** Its locks do not work there, and the file breaks.
- **A cleanup job of your own on the `flow_` tables.** Parents, children and kept keys point to each other. Use [`Retention`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Retention).
- **A backend with a `Has` that says too much.** The suite then tests the ability, and fails. That is what it is for.

## Next

- [The engine](engine.md): what uses all this.
- [Known limits](../reference/limits.md): what no backend here can do.
- [Testing flows](../start/testing.md): ask in a test whether production has what a flow needs.
