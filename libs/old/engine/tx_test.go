package engine_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// nopDriver gives a real *sql.Tx that writes nothing.
type nopDriver struct{}
type nopConn struct{}
type nopTx struct{}

func (nopDriver) Open(string) (driver.Conn, error)  { return nopConn{}, nil }
func (nopConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("nop: no statements") }
func (nopConn) Close() error                        { return nil }
func (nopConn) Begin() (driver.Tx, error)           { return nopTx{}, nil }
func (nopTx) Commit() error                         { return nil }
func (nopTx) Rollback() error                       { return nil }

var registerNop sync.Once

func nopTxFor(t *testing.T) *sql.Tx {
	t.Helper()
	registerNop.Do(func() { sql.Register("engine-test-nop", nopDriver{}) })
	db, err := sql.Open("engine-test-nop", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback() })
	return tx
}

// txMemory is memory with TxBackend: StartTx records the tx it was given and
// writes through Create.
type txMemory struct {
	*Backend
	mu  sync.Mutex
	txs []*sql.Tx
}

func (m *txMemory) GetTx(ctx context.Context, _ *sql.Tx, ref workflow.RunRef) (backend.RunRow, error) {
	return m.Backend.Get(ctx, ref)
}

func (m *txMemory) StartTx(ctx context.Context, tx *sql.Tx, runs ...backend.NewRun) ([]backend.Created, error) {
	m.mu.Lock()
	m.txs = append(m.txs, tx)
	m.mu.Unlock()
	return m.Backend.Create(ctx, runs...)
}

func (m *txMemory) SettleTx(context.Context, *sql.Tx, journal.Lease, journal.Settlement) ([]journal.Change, error) {
	return nil, errors.New("txMemory: SettleTx is not used")
}

var txFlow = workflow.Define("tx-flow", func(ctx workflow.Ctx, v in) (out, error) {
	return workflow.Run(ctx, "one", func(context.Context) (out, error) { return out{N: len(v.ID)}, nil })
})

// A typed start through eng.Tx(tx) is written by the backend's StartTx with that
// tx, and runs. A key that is already held answers ErrExists; a start with a signal
// is refused; a backend without CapTx refuses every such start.
func TestStartTx(t *testing.T) {
	r := newRig(t)
	be := &txMemory{Backend: r.be}
	r.eng = r.engineOn(be)
	r.worker(r.eng, defs(txFlow))
	tx := nopTxFor(t)
	h, err := txFlow.Start(r.ctx, r.eng.Tx(tx), in{ID: "abc"}, workflow.Key("k1"), workflow.KeepKey())
	if err != nil {
		t.Fatal(err)
	}
	be.mu.Lock()
	got := len(be.txs) == 1 && be.txs[0] == tx
	be.mu.Unlock()
	if !got {
		t.Fatalf("StartTx was not given the app's tx: %v", be.txs)
	}
	res, err := h.Result(r.ctx)
	if err != nil || res.N != 3 {
		t.Fatalf("result %v, %v", res, err)
	}
	if _, err := txFlow.Start(r.ctx, r.eng.Tx(tx), in{ID: "abc"}, workflow.Key("k1"), workflow.KeepKey()); !errors.Is(err, workflow.ErrExists) {
		t.Fatalf("a held key: %v, want ErrExists", err)
	}
	sig := workflow.NewSignal[in]("tx-sig")
	if _, err := txFlow.Start(r.ctx, r.eng.Tx(tx), in{ID: "x"}, workflow.WithSignal(sig, in{ID: "s"})); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("a start with a signal: %v, want ErrMisuse", err)
	}
	// Nor may an interceptor add one: it would outlive a rollback of the app's.
	adds := engine.New(be, logTo(r.log), engine.InterceptStart(func(ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		req.Signal = &workflow.Delivery{}
		return next(ctx, req)
	}))
	if _, err := txFlow.Start(r.ctx, adds.Tx(tx), in{ID: "x"}); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "with a signal") {
		t.Fatalf("an interceptor that adds a signal: %v, want ErrMisuse", err)
	}
	if _, err := r.eng.StartTx(r.ctx, nil, workflow.StartRequest{Flow: "tx-flow", Input: []byte(`{}`)}); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("a nil tx: %v, want ErrMisuse", err)
	}
	plain := engine.New(memory.New())
	if _, err := txFlow.Start(r.ctx, plain.Tx(tx), in{ID: "x"}); !errors.Is(err, workflow.ErrUnsupported) {
		t.Fatalf("no CapTx: %v, want ErrUnsupported", err)
	}
}

// listening is memory with Notifier: Listen hands out its wake function and
// fails its first call, so the worker must listen again.
type listening struct {
	*Backend
	calls toldCount
	wake  atomic.Pointer[func()]
}

func (l *listening) Listen(ctx context.Context, wake func()) error {
	if l.calls.Add(1) == 1 {
		return errors.New("listen: connection dropped")
	}
	l.wake.Store(&wake)
	changed()
	<-ctx.Done()
	return ctx.Err()
}

// On a fake clock no poll comes, so a run created behind the engine's back (by
// another process) is claimed only when the backend's notifier wakes the worker. A
// Listen that fails is called again as the clock goes on.
func TestNotifierWakes(t *testing.T) {
	r := newFakeRig(t)
	be := &listening{Backend: r.be}
	r.eng = r.engineOn(be, engine.Poll(time.Second))
	if !r.eng.Has(backend.CapNotify) {
		t.Fatal("CapNotify not found")
	}
	r.worker(r.eng, defs(txFlow))
	r.idle(r.eng)
	r.eventually("the first Listen", func() bool { return be.calls.Load() >= 1 })
	r.eventually("Listen again after a poll", func() bool { // the retry waits one poll on the fake clock
		r.fk.Advance(time.Second)
		return be.wake.Load() != nil
	})
	r.idle(r.eng)
	other := engine.New(r.be, engine.Clock(r.fk)) // another process: no shared wake
	h, err := txFlow.Start(r.ctx, other, in{ID: "ab"})
	if err != nil {
		t.Fatal(err)
	}
	// its loop waits, for a wake or for its poll on the clock that stands still,
	// and none has come: this run is no news to it
	if st, n, polls := r.status(h.Ref()), engine.Looking(r.eng), r.fk.Pending(); st != workflow.StatusQueued || n != 0 || polls != 1 {
		t.Fatalf("claimed with no wake, or about to: %v, %d workers looking, %d polls; calls %d; log %s", st, n, polls, be.calls.Load(), r.log.String())
	}
	(*be.wake.Load())()
	r.eventually("the run done after the notifier's wake", func() bool { return r.status(h.Ref()) == workflow.StatusDone })
}

// Has adds CapTx to what memory declares (memory answers through Abilities).
func (m *txMemory) Has(c backend.Capability) bool { return c == backend.CapTx || m.Backend.Has(c) }

// Has adds CapNotify to what memory declares.
func (l *listening) Has(c backend.Capability) bool { return c == backend.CapNotify || l.Backend.Has(c) }

// usedUp is a backend whose pool the app's transaction has used up: every
// call that is not made in that transaction would wait for ever.
type usedUp struct {
	*txMemory
	t *testing.T
}

func (u *usedUp) blocked(what string) error {
	u.t.Errorf("%s asks for a second connection inside the app's transaction", what)
	return errors.New("no connection")
}

func (u *usedUp) Get(context.Context, workflow.RunRef) (backend.RunRow, error) {
	return backend.RunRow{}, u.blocked("Get")
}
func (u *usedUp) Now(context.Context) (time.Time, error) { return time.Time{}, u.blocked("Now") }
func (u *usedUp) Versions(context.Context) ([]backend.VersionCount, error) {
	return nil, u.blocked("Versions")
}
func (u *usedUp) Create(context.Context, ...backend.NewRun) ([]backend.Created, error) {
	return nil, u.blocked("Create")
}
func (u *usedUp) Deliver(context.Context, journal.RunID, journal.Record) ([]journal.Change, error) {
	return nil, u.blocked("Deliver")
}
func (u *usedUp) Query(context.Context, backend.RunQuery) (backend.RunPage, error) {
	return backend.RunPage{}, u.blocked("Query")
}
func (u *usedUp) Snapshot(context.Context, journal.RunID) (journal.Snapshot, error) {
	return journal.Snapshot{}, u.blocked("Snapshot")
}
func (u *usedUp) FlowVersion(context.Context, backend.FlowVersionOp) (backend.FlowVersions, error) {
	return backend.FlowVersions{}, u.blocked("FlowVersion")
}

// A start in the app's transaction, of any kind, reads and writes through
// that transaction alone, so a pool of one connection is enough.
func TestStartTxUsesOneConnection(t *testing.T) {
	tm := &txMemory{Backend: newBackend()} // GetTx and StartTx go to it
	eng := engine.New(&usedUp{txMemory: tm, t: t}, engine.InterceptStart(func(ctx context.Context, q workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		return next(ctx, q)
	}))
	if err := eng.Worker().Register(txFlow); err != nil {
		t.Fatal(err)
	}
	host, ctx := eng.Tx(nopTxFor(t)), context.Background()
	current := backend.FlowVersionOp{Flow: txFlow.Name(), Change: true, Mode: backend.ModeSet, Current: txFlow.Version()}
	if _, err := tm.FlowVersion(ctx, current); err != nil { // for the start that knows the flow by its name alone
		t.Fatal(err)
	}
	limited := txFlow.LimitBy(1, func(in) string { return "k" })
	skips := txFlow.LimitBy(1, func(in) string { return "s" }, workflow.SkipWhenFull())
	byName := workflow.Ref[in, out]("tx-flow")
	for name, start := range map[string]func() error{
		"plain": func() error { _, err := txFlow.Start(ctx, host, in{ID: "a"}); return err },
		"keyed": func() error { _, err := txFlow.Start(ctx, host, in{ID: "a"}, workflow.Key("k1")); return err },
		"keyed, kept": func() error {
			_, err := txFlow.Start(ctx, host, in{ID: "a"}, workflow.Key("k2"), workflow.KeepKey())
			return err
		},
		"delayed": func() error {
			_, err := txFlow.Start(ctx, host, in{ID: "a"}, workflow.At(time.Now().Add(time.Hour)))
			return err
		},
		"with a limit": func() error { _, err := limited.Start(ctx, host, in{ID: "a"}); return err },
		"the key again": func() error {
			_, _ = txFlow.Start(ctx, host, in{ID: "a"}, workflow.Key("k3"))
			if _, err := txFlow.Start(ctx, host, in{ID: "a"}, workflow.Key("k3")); !errors.Is(err, workflow.ErrExists) {
				return errors.New("want ErrExists")
			}
			return nil
		},
		"the key with another input": func() error {
			_, _ = txFlow.Start(ctx, host, in{ID: "a"}, workflow.Key("k4"))
			if _, err := txFlow.Start(ctx, host, in{ID: "b"}, workflow.Key("k4")); !errors.Is(err, workflow.ErrKeyConflict) {
				return errors.New("want ErrKeyConflict")
			}
			return nil
		},
		"skipped when full": func() error {
			if _, err := skips.Start(ctx, host, in{ID: "a"}); err != nil {
				return err
			}
			if _, err := skips.Start(ctx, host, in{ID: "b"}); !errors.Is(err, workflow.ErrSkipped) {
				return errors.New("want ErrSkipped")
			}
			return nil
		},
		"a flow known by its name": func() error { _, err := byName.Start(ctx, host, in{ID: "a"}); return err },
	} {
		if err := start(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
