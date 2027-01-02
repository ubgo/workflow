package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/workflowtest"
)

// bench is a seed bank in a test. A failed step ends the test.
type bench struct {
	*sim
	t   *testing.T
	ctx context.Context
	cfg Config
	log *safeBuffer
}

// safeBuffer is a log that several goroutines write.
type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *safeBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func open(t *testing.T, change func(*Config)) *bench {
	t.Helper()
	log := &safeBuffer{}
	cfg := Config{Dir: t.TempDir(), Keys: newKeys(), Lab: newLab(), Places: 20,
		Log: slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug}))}
	if change != nil {
		change(&cfg)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	b := &bench{t: t, ctx: ctx, cfg: cfg, log: log}
	s, err := newSim(ctx, cfg, clock.NewFake(time.Date(2030, 1, 10, 9, 0, 0, 0, time.UTC)))
	b.ok(err)
	b.sim = s
	t.Cleanup(func() {
		if err := b.close(ctx); err != nil {
			t.Error("close:", err)
		}
		cancel()
	})
	return b
}

// reopen stops the program, lets time pass in which nobody works, and starts it again.
func (b *bench) reopen(closed time.Duration, change func(*Config)) {
	b.t.Helper()
	b.ok(b.close(b.ctx))
	if change != nil {
		change(&b.cfg)
	}
	b.clk.Advance(closed)
	s, err := newSim(b.ctx, b.cfg, b.clk)
	b.ok(err)
	b.sim = s
}

func (b *bench) ok(err error) {
	b.t.Helper()
	if err != nil {
		b.t.Fatal(err)
	}
}

func (b *bench) after(d time.Duration) { b.t.Helper(); b.ok(b.pass(b.ctx, d)) }

func (b *bench) offer(n int) Offer {
	return Offer{ID: fmt.Sprint("farm-", n, "/o1"), Farm: fmt.Sprint("farm-", n), Name: "Jane Roe", Account: fmt.Sprint("KE-", n), Kind: "maize", Grams: 2500}
}

// sent offers seeds and lets the post bring the parcel.
func (b *bench) sent(n int, warm bool) Offer {
	b.t.Helper()
	o := b.offer(n)
	_, err := b.newOffer(b.ctx, o)
	b.ok(err)
	b.ok(b.parcelArrived(b.ctx, Parcel{ID: fmt.Sprint("p", n), Offer: o.ID, Warm: warm}))
	return o
}

// result is what the newest run of a flow with this lot said, "" while it has not ended.
func (b *bench) result(fl workflow.Flow[Offer, string], lot string) string {
	b.t.Helper()
	runs, err := b.runsOf(b.ctx, fl.Name(), map[string]string{lotLabel: lot})
	b.ok(err)
	if len(runs) != 1 || runs[0].Status != workflow.StatusDone {
		return ""
	}
	out, err := fl.Attach(b.eng, workflow.RunRef{ID: runs[0].ID}).Result(b.ctx)
	b.ok(err)
	return out
}

func (b *bench) moves(group, kind string) (out []Move) {
	b.t.Helper()
	all, err := b.bank.Moves(b.ctx, group)
	b.ok(err)
	for _, m := range all {
		if m.Kind == kind && m.State == "done" {
			out = append(out, m)
		}
	}
	return out
}

func (b *bench) cents(group, kind string) (sum int) {
	for _, m := range b.moves(group, kind) {
		sum += m.Cents
	}
	return sum
}

func (b *bench) count(query string, args ...any) (n int) {
	b.t.Helper()
	b.ok(b.db.QueryRowContext(b.ctx, query, args...).Scan(&n))
	return n
}

func (b *bench) lotRun(lot string) workflow.RunRef {
	b.t.Helper()
	ref := workflow.RunRef{Flow: lotName}
	b.ok(b.db.QueryRowContext(b.ctx, `SELECT run FROM lots WHERE id = ?`, lot).Scan(&ref.ID))
	return ref
}

func same[T comparable](t *testing.T, what string, got, want T) {
	t.Helper()
	if got != want {
		t.Errorf("%s: got %v, want %v", what, got, want)
	}
}

func TestSameOfferTwice(t *testing.T) {
	b := open(t, nil)
	first, err := b.newOffer(b.ctx, b.offer(1))
	b.ok(err)
	again, err := b.newOffer(b.ctx, b.offer(1))
	b.ok(err)
	same(t, "first is new", first, true)
	same(t, "second is new", again, false)
	other := b.offer(1)
	other.Grams++
	if _, err := b.newOffer(b.ctx, other); !errors.Is(err, workflow.ErrKeyConflict) {
		t.Errorf("another offer under the same id: %v", err)
	}
	runs, err := b.runsOf(b.ctx, b.intake.Name(), nil)
	b.ok(err)
	same(t, "runs", len(runs), 1)
}

func TestOfferAndFlowTogetherOrNotAtAll(t *testing.T) {
	b := open(t, nil)
	_, err := b.db.ExecContext(b.ctx, `CREATE TRIGGER no_offer BEFORE INSERT ON offers BEGIN SELECT RAISE(ABORT, 'full'); END`)
	b.ok(err)
	if _, err := b.newOffer(b.ctx, b.offer(1)); err == nil {
		t.Fatal("the offer was saved")
	}
	runs, err := b.runsOf(b.ctx, b.intake.Name(), nil)
	b.ok(err)
	same(t, "runs", len(runs), 0)
}

func TestLostAnswerPaysOnce(t *testing.T) {
	b := open(t, nil)
	b.ok(b.bank.Script("KE-1", faultLost, 2))
	o := b.sent(1, false)
	b.after(20 * day)
	same(t, "offer", b.result(b.intake, o.ID), "stored")
	same(t, "payments", len(b.moves(o.ID, "pay")), 1)
	same(t, "cents", b.cents(o.ID, "pay"), 2500*centsPerGram)
}

func TestParcelTwiceAndTooLate(t *testing.T) {
	b := open(t, nil)
	o := b.sent(1, false)
	b.ok(b.parcelArrived(b.ctx, Parcel{ID: "p1", Offer: o.ID})) // the post calls again
	b.ok(b.parcelArrived(b.ctx, Parcel{ID: "p9", Offer: o.ID})) // and brings a second parcel
	late := b.offer(2)
	_, err := b.newOffer(b.ctx, late)
	b.ok(err)
	b.after(22 * day)
	same(t, "offer without a parcel", b.result(b.intake, late.ID), "ended: no parcel came")
	b.ok(b.parcelArrived(b.ctx, Parcel{ID: "p2", Offer: late.ID}))
	b.after(time.Hour)
	runs, err := b.runsOf(b.ctx, b.parcel.Name(), nil)
	b.ok(err)
	same(t, "parcels", len(runs), 3)
	for _, want := range []string{"parcel=p9", "parcel=p2"} {
		same(t, want+" sent back", strings.Count(b.log.String(), want+" "), 1)
	}
	same(t, "p1 sent back", strings.Contains(b.log.String(), "back\" parcel=p1 "), false)
}

func TestSampleSpoilsAndThirdIsStopped(t *testing.T) {
	b := open(t, nil)
	o := b.offer(1)
	b.lab.Plan(o.ID+"/r1-s1-t1", Finding{Spoiled: true})
	b.sent(1, false)
	b.after(16 * day)
	same(t, "offer", b.result(b.intake, o.ID), "stored") // samples 2 and 3 were enough
	same(t, "second try of sample 1 stopped", b.lab.Stopped(o.ID+"/r1-s1-t2"), true)

	o = b.offer(2)
	for try := 1; try <= 3; try++ {
		b.lab.Plan(fmt.Sprintf("%s/r1-s1-t%d", o.ID, try), Finding{Spoiled: true})
	}
	b.lab.Plan(o.ID+"/r1-s2-t1", Finding{Germinated: 10})
	b.sent(2, false)
	b.after(50 * day)
	same(t, "offer with bad seeds", b.result(b.intake, o.ID), "ended: the test was not good")
	if _, err := os.Stat(b.pictureDir(o.ID)); !os.IsNotExist(err) {
		t.Errorf("the pictures are still there: %v", err)
	}
}

func TestRefusedThenAnotherAccount(t *testing.T) {
	b := open(t, nil)
	b.ok(b.bank.Script("KE-1", faultRefuse, -1))
	b.ok(b.bank.Script("KE-2", faultRefuse, -1))
	named, silent := b.sent(1, false), b.sent(2, false)
	b.after(16 * day)
	runs, err := b.runsOf(b.ctx, b.intake.Name(), map[string]string{lotLabel: named.ID})
	b.ok(err)
	info, err := b.eng.Info(b.ctx, workflow.RunRef{ID: runs[0].ID})
	b.ok(err)
	same(t, "question", question(info.Progress, "account_question"), 1)
	b.ok(workflow.Send(b.ctx, b.eng, workflow.RunRef{ID: runs[0].ID}, newAccount, NewAccount{Ask: 1, Account: "KE-1b"}))
	b.after(15 * day)
	same(t, "named another", b.result(b.intake, named.ID), "stored")
	same(t, "named none", b.result(b.intake, silent.ID), "ended: no account took the money")
	same(t, "fee from the new account", len(b.moves(named.ID, "take")), 1)
}

func TestBankHoldsAPaymentBack(t *testing.T) {
	b := open(t, nil)
	b.ok(b.bank.Script("KE-1", faultHold, 1))
	o := b.sent(1, false)
	b.after(16 * day)
	same(t, "offer waits", b.result(b.intake, o.ID), "")
	all, err := b.bank.Moves(b.ctx, o.ID)
	b.ok(err)
	ref, err := b.bank.Settle(b.ctx, all[0].ID, true)
	b.ok(err)
	b.ok(b.bankCalled(b.ctx, ref, BankNews{all[0].ID, true}))
	b.ok(b.bankCalled(b.ctx, ref, BankNews{all[0].ID, true}))
	b.after(time.Hour)
	same(t, "offer", b.result(b.intake, o.ID), "stored")
	same(t, "payments", len(b.moves(o.ID, "pay")), 1)
}

func TestReplacementIsAnswered(t *testing.T) {
	b := open(t, nil)
	o := b.sent(1, false)
	b.after(day)
	answer, err := b.askReplace(b.ctx, o.ID, "beans-2")
	b.ok(err)
	same(t, "during the test", answer, "yes")
	b.after(day)
	b.ok(b.parcelArrived(b.ctx, Parcel{ID: "p-new", Offer: o.ID}))
	b.after(20 * day)
	same(t, "offer", b.result(b.intake, o.ID), "stored")
	answer, err = b.askReplace(b.ctx, o.ID, "beans-3")
	b.ok(err)
	same(t, "after the test", answer, "too late: the test is over")
}

func TestColdStoreIsFullAndWarmGoesFirst(t *testing.T) {
	b := open(t, func(c *Config) { c.Places = 1 })
	first := b.sent(1, false)
	b.after(16 * day)
	cold := b.sent(2, false)
	b.after(day)
	warm := b.sent(3, true)
	b.after(20 * day)
	same(t, "cold waits", b.result(b.intake, cold.ID), "")
	same(t, "warm waits", b.result(b.intake, warm.ID), "")
	b.ok(workflow.Send(b.ctx, b.eng, b.lotRun(first.ID), endLot, "the farm wants it"))
	b.after(time.Hour)
	same(t, "warm", b.result(b.intake, warm.ID), "stored")
	same(t, "cold still waits", b.result(b.intake, cold.ID), "")
}

// The visits of several parcels never overlap: settle fails when two people are in the room.
func TestOneAtATimeInTheColdRoom(t *testing.T) {
	b := open(t, nil)
	for n := 1; n <= 6; n++ {
		b.sent(n, n == 6)
	}
	b.after(20 * day)
	same(t, "visits", len(b.visits), 6)
}

// crowd opens a sale and lets n buyers pay, those from refused on without success.
func (b *bench) crowd(name string, shares, n, refused int) workflow.RunID {
	b.t.Helper()
	run, _, err := b.openSale(b.ctx, Sale{Name: name, Shares: shares, Cents: 1000})
	b.ok(err)
	var took []time.Duration
	for i := 1; i <= n; i++ {
		by := Buyer{ID: fmt.Sprint("b", i), Name: "Bob Roe", Account: fmt.Sprint("DE-", i)}
		if i > refused {
			b.ok(b.bank.Script(by.Account, faultRefuse, -1))
		}
		began := time.Now()
		err := b.joinSale(b.ctx, name, fmt.Sprint("req-", i), by)
		took = append(took, time.Since(began))
		if err != nil {
			b.t.Fatalf("buyer %d, after %v: %v", i, took[len(took)-1], err)
		}
	}
	slices.Sort(took)
	b.t.Logf("a join took %v in the middle, %v at the 95th of 100, %v at most", took[len(took)/2], took[len(took)*95/100], took[len(took)-1])
	return run
}

func (b *bench) saleResult(run workflow.RunID) (SaleResult, error) {
	return b.sale.Attach(b.eng, workflow.RunRef{ID: run}).Result(b.ctx)
}

// standing is what the bank still has of each buyer's charges, and what it paid out.
func (b *bench) standing(run workflow.RunID) (left int) {
	b.t.Helper()
	all, err := b.bank.Moves(b.ctx, string(run))
	b.ok(err)
	for _, m := range all {
		if m.Kind != "back" {
			left += m.Left
		}
	}
	return left
}

func TestTooFewOf200BuyersPay(t *testing.T) {
	b := open(t, nil)
	run := b.crowd("beans", 200, 200, 90)
	if err := b.joinSale(b.ctx, "beans", "req-201", Buyer{ID: "b201", Account: "DE-201"}); !errors.Is(err, errFull) {
		t.Errorf("buyer 201: %v", err)
	}
	b.after(time.Hour)
	same(t, "paid within the hour", len(b.moves(string(run), "take")), 90)
	b.ok(b.bank.Script("DE-7", faultRefuse, -1))
	b.after(11 * day)
	res, err := b.saleResult(run)
	b.ok(err)
	same(t, "state", res.State, "given back")
	same(t, "paid", res.Paid, 90)
	if !slices.Equal(res.ByHand, []string{"b7"}) {
		t.Errorf("by hand: %v", res.ByHand)
	}
	same(t, "left at the bank", b.standing(run), 1000) // that of b7
	same(t, "given back", len(b.moves(string(run), "back")), 89)
}

func TestBuyerLeaves(t *testing.T) {
	b := open(t, nil)
	run := b.crowd("beans", 4, 4, 4)
	b.after(time.Hour)
	for range 2 {
		out, err := b.leaveSale(b.ctx, "beans", "b2")
		b.ok(err)
		same(t, "b2 is out", out, true)
	}
	b.after(time.Hour)
	same(t, "95 percent", b.cents(string(run), "back"), 950)
	b.after(10 * day)
	out, err := b.leaveSale(b.ctx, "beans", "b3")
	b.ok(err)
	same(t, "b3 is too late", out, false)
}

func TestWeightIsCorrected(t *testing.T) {
	for _, c := range []struct {
		name       string
		second     Weight
		more, back int // what each of the two buyers gets or owes
	}{{"up", Weight{120, 100}, 1000, 0}, {"down", Weight{70, 100}, 0, 1500}} {
		t.Run(c.name, func(t *testing.T) {
			b := open(t, nil)
			run := b.crowd("beans", 2, 2, 2)
			b.after(10*day + time.Hour)
			b.ok(b.weigh(b.ctx, "beans", "w1", Weight{100, 100}))
			b.ok(b.weigh(b.ctx, "beans", "w1", Weight{100, 100})) // the same call twice
			b.after(day)
			same(t, "shared out", b.cents(string(run), "pay"), 2*5000)
			b.ok(b.weigh(b.ctx, "beans", "w2", c.second))
			b.after(8 * day)
			res, err := b.saleResult(run)
			b.ok(err)
			same(t, "state", res.State, "shared out")
			same(t, "paid out", b.cents(string(run), "pay"), 2*(5000+c.more))
			same(t, "taken", b.cents(string(run), "take"), 2*(1000+c.back))
		})
	}
}

func TestHarvestFailsHalfWayAndIsMended(t *testing.T) {
	b := open(t, nil)
	run := b.crowd("beans", 4, 4, 4)
	b.after(10*day + time.Hour)
	b.ok(b.bank.Script("DE-2", faultDown, -1))
	b.ok(b.weigh(b.ctx, "beans", "w1", Weight{100, 100}))
	b.after(5 * day)
	if _, err := b.saleResult(run); err == nil {
		t.Fatal("the sale did not fail")
	}
	same(t, "paid out before", len(b.moves(string(run), "pay")), 3)

	var out bytes.Buffer
	b.ok(b.mend(b.ctx, &out, "sale", "beans", false))
	if !strings.Contains(out.String(), "begins again at share-out#0") {
		t.Errorf("the preview: %s", out.String())
	}
	b.after(time.Hour)
	same(t, "a preview changes nothing", len(b.moves(string(run), "pay")), 3)
	b.ok(b.bank.Script("DE-2", faultDown, 0))
	b.ok(b.mend(b.ctx, &out, "sale", "beans", true))
	b.after(8 * day)
	_, err := b.saleResult(run)
	b.ok(err)
	same(t, "paid out after", b.cents(string(run), "pay"), 4*2500)
}

func TestSaleIsUndoneAfterALostAnswerAndOpenedAgain(t *testing.T) {
	b := open(t, nil)
	run := b.crowd("beans", 2, 1, 1)
	b.after(time.Hour)
	b.ok(b.bank.Script("DE-2", faultLost, -1)) // the bank takes the money and we never hear
	b.ok(b.joinSale(b.ctx, "beans", "req-2", Buyer{ID: "b2", Name: "Bob Roe", Account: "DE-2"}))
	b.after(time.Hour)
	b.ok(b.bank.Script("DE-2", faultLost, 0))
	same(t, "taken", b.standing(run), 2000)

	var asked []string
	no := func(q string) bool { asked = append(asked, q); return !strings.Contains(q, "nobody knows") }
	if err := b.undoSale(b.ctx, &bytes.Buffer{}, "beans", no); err == nil {
		t.Error("it went on although the operator said no")
	}
	same(t, "nothing given back yet", b.standing(run), 2000)
	if _, _, err := b.openSale(b.ctx, Sale{Name: "beans", Shares: 2, Cents: 1000}); !errors.Is(err, errConflict) {
		t.Errorf("opened while it is being undone: %v", err)
	}
	yes := func(q string) bool { asked = append(asked, q); return true }
	b.ok(b.undoSale(b.ctx, &bytes.Buffer{}, "beans", yes))
	b.ok(b.undoSale(b.ctx, &bytes.Buffer{}, "beans", yes)) // once more changes nothing
	same(t, "left at the bank", b.standing(run), 0)
	if !slices.ContainsFunc(asked, func(q string) bool { return strings.Contains(q, "nobody knows whether pay#1/") }) {
		t.Errorf("it did not ask about the lost answer: %q", asked)
	}
	var out bytes.Buffer
	b.ok(b.show(b.ctx, &out, "sale", "beans"))
	if strings.Contains(out.String(), "  stands: ") {
		t.Errorf("something is shown as standing:\n%s", out.String())
	}

	again := b.crowd("beans", 2, 2, 2)
	if again == run {
		t.Fatal("it is the old sale")
	}
	b.after(time.Hour)
	same(t, "the new sale took", b.standing(again), 2000)
	same(t, "the old one", b.standing(run), 0)
}

func TestFeeRefusedThreeTimes(t *testing.T) {
	b := open(t, nil)
	o := b.offer(1)
	b.sent(1, false)
	b.after(13 * day)
	b.ok(b.bank.Script("KE-1", faultRefuse, 0))
	b.after(360 * day) // four quarters are paid
	paid := len(b.moves(o.ID, "take"))
	b.ok(b.bank.Script("KE-1", faultRefuse, 3))
	b.after(40 * day) // the fee of the fifth quarter, and the first yearly test
	same(t, "paid while refused", len(b.moves(o.ID, "take")), paid)
	same(t, "tries", b.countMoves(o.ID, "refused"), 3)
	if _, err := os.Stat(filepath.Join(b.pictureDir(o.ID), "y1-t1.png")); err != nil {
		t.Errorf("the yearly test did not go on: %v", err)
	}
	b.ok(b.decide(b.ctx, o.ID, Decision{Do: decideAgain, Account: "KE-1b"}))
	b.after(day)
	same(t, "paid after the decision", len(b.moves(o.ID, "take")), paid+1)

	b.ok(b.bank.Script("KE-1b", faultRefuse, 3))
	b.after(110 * day)
	b.ok(b.decide(b.ctx, o.ID, Decision{Do: decideThrow}))
	b.after(day)
	same(t, "the lot is gone", b.count(`SELECT count(*) FROM lots WHERE gone > 0`), 1)
	same(t, "its place is free", b.count(`SELECT count(*) FROM places WHERE lot IS NOT NULL`), 0)
}

func (b *bench) countMoves(group, state string) (n int) {
	b.t.Helper()
	all, err := b.bank.Moves(b.ctx, group)
	b.ok(err)
	for _, m := range all {
		if m.State == state {
			n++
		}
	}
	return n
}

func TestNewVersionWhileLotsAreStored(t *testing.T) {
	b := open(t, func(c *Config) { c.OldOnly = true })
	o := b.sent(1, false)
	b.after(60 * day)
	same(t, "the old fee", b.cents(o.ID, "take"), feeV1)
	b.reopen(0, func(c *Config) { c.OldOnly = false })
	b.after(30 * day)
	same(t, "the quarter ends by the old rules", b.cents(o.ID, "take"), feeV1)
	info, err := b.eng.Info(b.ctx, b.lotRun(o.ID))
	b.ok(err)
	same(t, "version", info.Version, 1)
	b.after(30 * day)
	same(t, "the new fee", b.cents(o.ID, "take"), feeV1+tariffV2().cents(2500))
	info, err = b.eng.Info(b.ctx, b.lotRun(o.ID))
	b.ok(err)
	same(t, "version", info.Version, 2)
	b.after(91 * day)
	same(t, "the quarter after", b.cents(o.ID, "take"), feeV1+2*tariffV2().cents(2500))
}

func TestLotOverEightYearsAndForgotten(t *testing.T) {
	b := open(t, nil)
	o := b.offer(1)
	for _, year := range []int{3, 7, 8} {
		b.lab.Plan(fmt.Sprintf("%s/y%d-t1", o.ID, year), Finding{Germinated: 30})
	}
	b.sent(1, false)
	b.after(day)
	b.ok(b.eng.PauseSchedule(b.ctx, b.ministry.Name(), "monthly")) // its ticks only cost time here
	b.after(7*365*day + 200*day)
	same(t, "after seven years it is there", b.count(`SELECT count(*) FROM lots WHERE gone = 0`), 1)
	b.after(365 * day)
	same(t, "after eight it is gone", b.count(`SELECT count(*) FROM lots WHERE gone > 0`), 1)
	same(t, "fees", len(b.moves(o.ID, "take")), 33) // the one of the quarter with the last test too
	same(t, "visits", len(b.visits), 4)             // stored, dried twice, thrown away
	run := b.lotRun(o.ID)
	b.after(4 * 365 * day)
	if _, err := history.Read(b.ctx, b.eng.Backend(), run); err != nil {
		t.Errorf("forgotten too early: %v", err)
	}
	b.after(2 * 365 * day)
	same(t, "rows", b.count(`SELECT (SELECT count(*) FROM lots) + (SELECT count(*) FROM offers)`), 0)
	if _, err := history.Read(b.ctx, b.eng.Backend(), run); !errors.Is(err, workflow.ErrNotFound) {
		t.Errorf("the run is still there: %v", err)
	}
	if _, err := os.Stat(b.pictureDir(o.ID)); !os.IsNotExist(err) {
		t.Errorf("the pictures are still there: %v", err)
	}
}

func TestMinistryGetsMissedListsInOrder(t *testing.T) {
	b := open(t, nil)
	b.after(30 * day)
	b.reopen(100*day, nil) // 10 February to 20 May
	b.ok(b.settle(b.ctx))
	b.after(time.Hour)
	rows, err := b.db.QueryContext(b.ctx, `SELECT month FROM reports ORDER BY rowid`)
	b.ok(err)
	defer rows.Close()
	var got []string
	for rows.Next() {
		var m string
		b.ok(rows.Scan(&m))
		got = append(got, m)
	}
	b.ok(rows.Err())
	if want := []string{"2030-01", "2030-02", "2030-03", "2030-04", "2030-05"}; !slices.Equal(got, want) {
		t.Errorf("lists: %v, want %v", got, want)
	}
}

func TestFirstWorkday(t *testing.T) {
	for month, want := range map[string]string{
		"2030-01": "2030-01-02", "2030-05": "2030-05-02", "2030-06": "2030-06-03", "2027-01": "2027-01-04", "2030-04": "2030-04-01",
	} {
		m, err := time.Parse(monthForm, month)
		if err != nil {
			t.Fatal(err)
		}
		d := firstWorkday(m.Year(), m.Month())
		same(t, month, d.Format(time.DateOnly), want)
		same(t, month+" in UTC", d.UTC().Format("15:04"), "05:30")
	}
}

func TestLabGets30CallsAMinute(t *testing.T) {
	b := open(t, nil)
	b.lab.Busy(4)
	for n := 1; n <= 20; n++ {
		b.sent(n, false)
	}
	b.after(20 * day)
	calls := b.lab.Calls()
	if len(calls) < 120 {
		t.Errorf("only %d calls", len(calls))
	}
	for i, at := range calls {
		n := 0
		for _, other := range calls[i:] {
			if other.Sub(at) < time.Minute {
				n++
			}
		}
		if n > 30 {
			t.Fatalf("%d calls in the minute from %v", n, at)
		}
	}
	same(t, "stored", b.count(`SELECT count(*) FROM lots`), 20)
}

func TestNobodyIsReadable(t *testing.T) {
	b := open(t, nil)
	b.ok(b.bank.Script("KE-1", faultRefuse, 1))
	b.sent(1, false)
	b.crowd("beans", 2, 2, 1)
	b.after(40 * day)
	files, err := filepath.Glob(filepath.Join(b.cfg.Dir, "seedbank.db*"))
	b.ok(err)
	texts := map[string]string{"the log": b.log.String()}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		b.ok(err)
		texts[filepath.Base(f)] = string(raw)
	}
	for where, text := range texts {
		for _, secret := range []string{"Jane Roe", "Bob Roe", "KE-1", "DE-1", "DE-2"} {
			if strings.Contains(text, secret) {
				t.Errorf("%q is readable in %s", secret, where)
			}
		}
	}
}

// The fee's flow makes the same calls in a later pass, also through a decision.
func TestFeeFlowIsDeterministic(t *testing.T) {
	b := open(t, nil)
	b.ok(b.bank.Script("KE-1", faultRefuse, 4))
	fee := Fee{Lot: "farm-1/o1", Farm: "farm-1", Account: "KE-1", Cents: 1500}
	out, err := workflowtest.Check(t, b.fee, fee,
		workflowtest.Answers(decided, Decision{Ask: 1, Do: decideAgain}, Decision{Ask: 1, Do: decideAgain}, Decision{Ask: 2, Do: decideWaive}),
		workflowtest.AllowEqual("take"))
	b.ok(err)
	same(t, "out", out, "waived")
}
