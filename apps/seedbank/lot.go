package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
)

var (
	endLot     = workflow.NewSignal[string]("end-lot")
	lotAccount = workflow.NewSignal[string]("lot-account")
)

// LotState is what both versions know of a stored lot. One generation of its flow is one
// quarter; Quarter counts them from 0.
type LotState struct {
	Lot     string    `json:"lot" workflow:"required"`
	Farm    string    `json:"farm"`
	Account string    `json:"account" workflow:"required"`
	Stored  time.Time `json:"stored" workflow:"required"`
	Grams   int       `json:"grams"`
	Place   int       `json:"place"`
	Quarter int       `json:"quarter"`
	Poor    int       `json:"poor"` // poor tests in a row
}

// LotV1 is the state of version 1: one fee for every lot.
type LotV1 struct {
	LotState
	FeeCents int `json:"feeCents" workflow:"required"`
}

// Tariff is the fee of version 2: a base and a part by weight.
type Tariff struct {
	BaseCents    int `json:"baseCents" workflow:"required"`
	PerKiloCents int `json:"perKiloCents" workflow:"required"`
}

// LotV2 is the state of version 2. Tariff is nil in a state that version 1 wrote.
type LotV2 struct {
	LotState
	Tariff *Tariff `json:"tariff,omitempty"`
}

const feeV1 = 1500

func tariffV2() *Tariff { return &Tariff{BaseCents: 1000, PerKiloCents: 400} }

// cents is the fee of a quarter for a lot of this weight, each begun kilo counted.
func (t Tariff) cents(grams int) int { return t.BaseCents + (grams+999)/1000*t.PerKiloCents }

func (a *App) runLotV1(ctx workflow.Ctx, s LotV1) (string, error) {
	ended, err := a.quarter(ctx, &s.LotState, s.FeeCents)
	if err != nil || ended != "" {
		return ended, err
	}
	return "", workflow.Ref[LotV1, string](lotName).ContinueAsNew(ctx, s)
}

// runLotV2 takes over at the first quarter that begins after the new program is there. A
// quarter that version 1 began is finished by version 1.
func (a *App) runLotV2(ctx workflow.Ctx, s LotV2) (string, error) {
	if s.Tariff == nil {
		s.Tariff = tariffV2()
	}
	ended, err := a.quarter(ctx, &s.LotState, s.Tariff.cents(s.Grams))
	if err != nil || ended != "" {
		return ended, err
	}
	return "", workflow.Ref[LotV2, string](lotName).ContinueAsNew(ctx, s)
}

// quarter is one quarter of a lot: its fee, once a year its test, and the wait for the next.
// It changes s into the state of the next quarter, or says why the lot ended.
func (a *App) quarter(ctx workflow.Ctx, s *LotState, cents int) (ended string, err error) {
	// The fee is a run of its own: it can take weeks, and a person can mend it alone.
	bill := Fee{Lot: s.Lot, Run: workflow.Info(ctx).Ref, Farm: s.Farm, Account: s.Account, Quarter: s.Quarter, Cents: cents}
	_, err = workflow.Run(ctx, "bill", func(ctx context.Context) (workflow.RunID, error) {
		run, err := a.fee.Start(ctx, a.eng, bill, workflow.Labels(map[string]string{lotLabel: bill.Lot}))
		return run.Ref().ID, err
	})
	if err != nil {
		return "", err
	}

	if s.Quarter > 0 && s.Quarter%4 == 0 {
		if err := a.yearlyTest(ctx, s); err != nil {
			return "", err
		}
		if s.Poor >= 2 {
			return a.throwAway(ctx, s, "two poor tests")
		}
	}

	s.Quarter++
	end := s.Stored.AddDate(0, 3*s.Quarter, 0)
	for look := 1; ; look++ {
		d, err := a.till(ctx, fmt.Sprint("quarter-", look), end)
		if err != nil {
			return "", err
		}
		type step struct {
			over bool
			why  string
		}
		next, err := workflow.Select(ctx, "quarter",
			workflow.On(endLot, func(_ workflow.Ctx, why string) (step, error) { return step{why: why}, nil }),
			workflow.On(lotAccount, func(_ workflow.Ctx, account string) (step, error) {
				s.Account = account
				return step{}, nil
			}),
			workflow.OnTimeout(d, func(workflow.Ctx) (step, error) { return step{over: true}, nil }))
		switch {
		case err != nil:
			return "", err
		case next.why != "":
			return a.throwAway(ctx, s, next.why)
		case next.over:
			return "", nil
		}
	}
}

// yearlyTest tests the lot. After a poor test the seeds are dried again.
func (a *App) yearlyTest(ctx workflow.Ctx, s *LotState) error {
	year := s.Quarter / 4
	res, err := workflow.Call(ctx, "test", a.sample, Sample{Lot: s.Lot, Name: fmt.Sprintf("%s/y%d", s.Lot, year)})
	if err != nil {
		return err
	}
	switch {
	case res.Spoiled:
		return workflow.Event(ctx, "no-result", "all tries of the test were spoiled: the next test is in a year")
	case res.Good:
		s.Poor = 0
		return nil
	}
	s.Poor++
	if s.Poor >= 2 {
		return nil
	}
	if _, err := workflow.Call(ctx, "fetch-to-dry", a.visit, Visit{Lot: s.Lot, Why: fmt.Sprintf("dry again, year %d", year)}); err != nil {
		return err
	}
	return nil
}

// throwAway ends a lot. Its place is free, and in five years it is forgotten.
func (a *App) throwAway(ctx workflow.Ctx, s *LotState, why string) (string, error) {
	if _, err := workflow.Call(ctx, "fetch-to-throw", a.visit, Visit{Lot: s.Lot, Why: "throw away: " + why}); err != nil {
		return "", err
	}
	if _, err := workflow.Do(ctx, "free-place", act[string, bool]{"place.free", a.freePlace}, s.Lot); err != nil {
		return "", err
	}
	_, err := workflow.Run(ctx, "gone", func(ctx context.Context) (bool, error) {
		now := a.clk.Now()
		if _, err := a.db.ExecContext(ctx, `UPDATE lots SET gone = ? WHERE id = ? AND gone = 0`, now.Unix(), s.Lot); err != nil {
			return false, err
		}
		_, err := a.forget.Start(ctx, a.eng, s.Lot, workflow.At(now.Add(keepFor)), workflow.Labels(map[string]string{lotLabel: s.Lot}))
		return err == nil, err
	})
	return "thrown away: " + why, err
}

// runForget deletes what the app itself has of a lot, its pictures too. The engine's
// Retention of the same length deletes the runs.
func (a *App) runForget(ctx workflow.Ctx, lot string) (string, error) {
	if _, err := workflow.Do(ctx, "pictures", act[string, bool]{"pictures.drop", a.dropPictures}, lot); err != nil {
		return "", err
	}
	_, err := workflow.Do(ctx, "rows", act[string, bool]{"lot.forget", func(ctx context.Context, lot string) (bool, error) {
		err := a.tx(ctx, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `DELETE FROM offers WHERE id = ?`, lot)
			_, err2 := tx.ExecContext(ctx, `DELETE FROM lots WHERE id = ?`, lot)
			return errors.Join(err, err2)
		})
		return err == nil, err
	}}, lot)
	return "forgotten", err
}

// beginLot starts the lot's own flow, which nobody cancels with the offer's.
func (a *App) beginLot(ctx context.Context, o Offer, place int) (string, error) {
	s := LotState{Lot: o.ID, Farm: o.Farm, Account: o.Account, Grams: o.Grams, Place: place}
	opts := []workflow.StartOption{workflow.Key("lot/" + o.ID), workflow.Labels(map[string]string{lotLabel: o.ID})}
	err := a.tx(ctx, func(tx *sql.Tx) error {
		var old string
		err := tx.QueryRowContext(ctx, `SELECT run FROM lots WHERE id = ?`, o.ID).Scan(&old)
		if !errors.Is(err, sql.ErrNoRows) {
			return err // nil: an earlier try began it
		}
		s.Stored = a.clk.Now().UTC()
		var ref workflow.RunRef
		if a.cfg.OldOnly {
			run, err := a.lotV1.Start(ctx, a.eng.Tx(tx), LotV1{s, feeV1}, opts...)
			if err != nil {
				return err
			}
			ref = run.Ref()
		} else {
			run, err := a.lotV2.Start(ctx, a.eng.Tx(tx), LotV2{s, tariffV2()}, opts...)
			if err != nil {
				return err
			}
			ref = run.Ref()
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO lots (id, farm, kind, grams, run) VALUES (?, ?, ?, ?, ?)`, o.ID, o.Farm, o.Kind, o.Grams, ref.ID)
		return err
	})
	a.eng.Wake()
	return "stored", err
}
