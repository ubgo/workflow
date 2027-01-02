package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
)

// chapter opens a seed bank in a new folder for one part of the demo.
func chapter(ctx context.Context, w io.Writer, places int) (s *sim, reopen func(time.Duration) error, end func(), err error) {
	dir, err := os.MkdirTemp("", "seedbank-demo-")
	if err != nil {
		return nil, nil, nil, err
	}
	cfg := Config{Dir: dir, Keys: newKeys(), Places: places, Lab: newLab(), Log: slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{
		Level: slog.LevelInfo, ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		}}))}
	clk := clock.NewFake(time.Date(2030, 1, 10, 9, 0, 0, 0, time.UTC))
	if s, err = newSim(ctx, cfg, clk); err != nil {
		return nil, nil, nil, err
	}
	// reopen closes the seed bank for a time in which nobody works.
	reopen = func(closed time.Duration) error {
		if err := s.close(ctx); err != nil {
			return err
		}
		clk.Advance(closed)
		next, err := newSim(ctx, cfg, clk)
		if err == nil {
			*s = *next
		}
		return err
	}
	return s, reopen, func() { s.close(ctx); os.RemoveAll(dir) }, nil
}

// demoYears is one lot over eight years and until it is forgotten, a fee that nobody can
// collect, and a ministry that gets its lists late after the office was closed.
func demoYears(ctx context.Context, w io.Writer) error {
	s, reopen, end, err := chapter(ctx, w, 1)
	if err != nil {
		return err
	}
	defer end()
	const lot = "farm-7/o1"
	s.lab.Plan(lot+"/y3-t1", Finding{Germinated: 30})
	s.lab.Plan(lot+"/y7-t1", Finding{Germinated: 30})
	s.lab.Plan(lot+"/y8-t1", Finding{Germinated: 30})
	for n, warm := range []bool{false, false, true} {
		id := fmt.Sprintf("farm-7/o%d", n+1)
		if _, err := s.newOffer(ctx, Offer{ID: id, Farm: "farm-7", Name: "Jane", Account: fmt.Sprint("KE-", n+1), Kind: "maize", Grams: 2500}); err != nil {
			return err
		}
		if err := s.parcelArrived(ctx, Parcel{ID: fmt.Sprint("p", n), Offer: id, Warm: warm}); err != nil {
			return err
		}
		if err := s.pass(ctx, 30*day); err != nil { // the first takes the only place
			return err
		}
	}
	if err := reopen(100 * day); err != nil {
		return err
	}
	fmt.Fprintln(w, "the office opens again on", s.clk.Now().Format(time.DateOnly))
	if err := s.pass(ctx, 60*day); err != nil {
		return err
	}
	// The rest is about the lot: without its lists the ministry costs no time.
	if err := s.eng.PauseSchedule(ctx, s.ministry.Name(), "monthly"); err != nil {
		return err
	}
	if err := s.pass(ctx, 670*day); err != nil {
		return err
	}
	if err := s.bank.Script("KE-1", faultRefuse, 3); err != nil {
		return err
	}
	if err := s.pass(ctx, 120*day); err != nil {
		return err
	}
	if err := s.decide(ctx, lot, Decision{Do: decideAgain, Account: "KE-1b"}); err != nil {
		return err
	}
	for _, d := range []time.Duration{6 * 365 * day, 5 * 366 * day} {
		if err := s.pass(ctx, d); err != nil {
			return err
		}
		fmt.Fprintln(w, "\nit is", s.clk.Now().Format(time.DateOnly))
		if err := s.show(ctx, w, "lot", lot); err != nil {
			fmt.Fprintln(w, err)
		}
	}
	return s.show(ctx, w, "offer", "farm-7/o3")
}

// demoCrowd is a sale of 200 shares of which too few are paid.
func demoCrowd(ctx context.Context, w io.Writer) error {
	s, _, end, err := chapter(ctx, w, 1)
	if err != nil {
		return err
	}
	defer end()
	run, _, err := s.openSale(ctx, Sale{Name: "beans-30", Shares: 200, Cents: 1000})
	if err != nil {
		return err
	}
	for n := range 200 {
		b := Buyer{ID: fmt.Sprint("b", n), Name: "Bob", Account: fmt.Sprint("DE-", n)}
		if n >= 90 {
			if err := s.bank.Script(b.Account, faultRefuse, -1); err != nil {
				return err
			}
		}
		if err := s.joinSale(ctx, "beans-30", fmt.Sprint("req-", n), b); err != nil {
			return err
		}
	}
	began := time.Now()
	if err := s.pass(ctx, 9*day); err != nil {
		return err
	}
	fmt.Fprintln(w, "200 buyers took", time.Since(began).Round(time.Second))
	if err := s.bank.Script("DE-7", faultRefuse, -1); err != nil {
		return err
	}
	if err := s.pass(ctx, 5*day); err != nil {
		return err
	}
	res, err := s.sale.Attach(s.eng, workflow.RunRef{ID: run}).Result(ctx)
	fmt.Fprintf(w, "%+v %v\n", res, err)
	return err
}
