package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/ubgo/workflow/clock"
)

// demo shows a few months of the seed bank on a clock that jumps: a lot that is stored, and
// a sale that stops half way, is mended, is undone, and is opened again.
func demo(ctx context.Context, w io.Writer) error {
	dir, err := os.MkdirTemp("", "seedbank-demo-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	log := slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: slog.LevelWarn}))
	cfg := Config{Dir: dir, Keys: newKeys(), Lab: newLab(), Log: log, OldOnly: true}
	clk := clock.NewFake(time.Date(2030, 1, 10, 9, 0, 0, 0, time.UTC))
	s, err := newSim(ctx, cfg, clk)
	if err != nil {
		return err
	}
	defer func() { s.close(ctx) }()
	say := func(format string, args ...any) {
		fmt.Fprintf(w, "\n%s  "+format+"\n", append([]any{s.clk.Now().Format(time.DateOnly)}, args...)...)
	}
	for _, step := range []func() error{
		func() error {
			say("farm-7 offers maize; the bank loses its first answer to us")
			s.lab.Plan("farm-7/o1/r1-s2-t1", Finding{Spoiled: true})
			if _, err := s.newOffer(ctx, Offer{ID: "farm-7/o1", Farm: "farm-7", Name: "Jane", Account: "KE-7", Kind: "maize", Grams: 2500}); err != nil {
				return err
			}
			return s.bank.Script("KE-7", faultLost, 1)
		},
		func() error { return s.parcelArrived(ctx, Parcel{ID: "p1", Offer: "farm-7/o1", Warm: true}) },
		func() error { return s.pass(ctx, 50*day) },
		func() error {
			say("the new program is installed: the quarter that began ends by the old fee")
			if err := s.close(ctx); err != nil {
				return err
			}
			cfg.OldOnly = false
			s, err = newSim(ctx, cfg, clk)
			return err
		},
		func() error { return s.pass(ctx, 150*day) },
		func() error { return s.show(ctx, w, "lot", "farm-7/o1") },
		func() error {
			say("farm-8 offers beans; the lab does not answer about its third sample, and one is spoiled")
			s.lab.Plan("farm-8/o1/r1-s1-t1", Finding{Germinated: 20})
			_, err := s.newOffer(ctx, Offer{ID: "farm-8/o1", Farm: "farm-8", Name: "Ann", Account: "KE-8", Kind: "beans", Grams: 800})
			return err
		},
		func() error { return s.parcelArrived(ctx, Parcel{ID: "p2", Offer: "farm-8/o1"}) },
		func() error { return s.pass(ctx, day) },
		func() error { s.lab.Down("farm-8/o1/r1-s3"); return s.pass(ctx, 20*day) },
		func() error { s.lab.Down(""); say("mend the offer"); return s.mend(ctx, w, "offer", "farm-8/o1", true) },
		func() error { return s.pass(ctx, day) },
		func() error { return s.show(ctx, w, "offer", "farm-8/o1") },
		func() error { return s.pass(ctx, 20*day) },
		func() error { say("20 days later"); return s.show(ctx, w, "offer", "farm-8/o1") },
		func() error {
			say("a sale of 4 shares; the bank of b2 is down when the money is shared out")
			_, _, err := s.openSale(ctx, Sale{Name: "maize-30", Shares: 4, Cents: 10000})
			return err
		},
		func() error {
			for n := 1; n <= 4; n++ {
				b := Buyer{ID: fmt.Sprint("b", n), Name: "Bob", Account: fmt.Sprint("DE-", n)}
				if err := s.joinSale(ctx, "maize-30", fmt.Sprint("req-", n), b); err != nil {
					return err
				}
			}
			return s.pass(ctx, day)
		},
		func() error {
			left, err := s.leaveSale(ctx, "maize-30", "b4")
			say("b4 leaves: %v", left)
			return err
		},
		func() error { return s.pass(ctx, 10*day) },
		func() error { return s.bank.Script("DE-2", faultDown, -1) },
		func() error { return s.weigh(ctx, "maize-30", "w1", Weight{900, 50}) },
		func() error { return s.pass(ctx, 5*day) },
		func() error {
			say("mend: first what it would do, then it does it")
			return s.mend(ctx, w, "sale", "maize-30", false)
		},
		func() error { return s.bank.Script("DE-2", faultDown, 0) },
		func() error { return s.mend(ctx, w, "sale", "maize-30", true) },
		func() error { return s.weigh(ctx, "maize-30", "w2", Weight{840, 50}) },
		func() error { return s.bank.Script("DE-3", faultLost, -1) }, // its claim is never answered
		func() error { return s.pass(ctx, 5*day) },
		func() error { return s.show(ctx, w, "sale", "maize-30") },
		func() error {
			say("the whole sale is undone")
			if err := s.bank.Script("DE-3", faultLost, 0); err != nil {
				return err
			}
			return s.undoSale(ctx, w, "maize-30", func(q string) bool { fmt.Fprintln(w, "?", q, "yes"); return true })
		},
		func() error { return s.show(ctx, w, "sale", "maize-30") },
		func() error {
			_, isNew, err := s.openSale(ctx, Sale{Name: "maize-30", Shares: 4, Cents: 12000})
			say("the name is free again: %v", isNew)
			return err
		},
		func() error { return s.settle(ctx) },
	} {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}
