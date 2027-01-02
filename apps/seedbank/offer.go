package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/ubgo/workflow"
)

// Offer is what a farm offers. Only what the farm sent is in it, so that the same request
// sent twice is the same input.
type Offer struct {
	ID      string `json:"id" workflow:"required"` // "<farm>/<request>"
	Farm    string `json:"farm"`
	Name    string `json:"name"`
	Account string `json:"account" workflow:"required"`
	Kind    string `json:"kind"`
	Grams   int    `json:"grams" workflow:"required"`
}

// Parcel is one parcel, as the post tells us of it. Round is the round of the offer that
// took it: a farm that names other seeds begins the next one.
type Parcel struct {
	ID    string `json:"id"`
	Offer string `json:"offer"`
	Warm  bool   `json:"warm"`
	Round int    `json:"round,omitempty"`
}

const centsPerGram = 5

// act is a small action of the app's own tables. Each is safe to make twice: it writes what
// its input says under an id from it.
type act[In, Out any] struct {
	name string
	fn   func(ctx context.Context, in In) (Out, error)
}

func (a act[In, Out]) Name() string                                { return a.name }
func (act[In, Out]) Keyed() bool                                   { return true }
func (a act[In, Out]) Run(ctx context.Context, in In) (Out, error) { return a.fn(ctx, in) }

// runIntake is the life of an offer: the parcel, the test, the farm's money, the place.
func (a *App) runIntake(ctx workflow.Ctx, o Offer) (string, error) {
	var p Parcel
	for round := 1; ; round++ {
		came, got, err := a.waitParcel(ctx, o, round)
		if err != nil {
			return "", err
		}
		if !got {
			return "ended: no parcel came", nil
		}
		p = came
		tested, err := a.testParcel(ctx, o, round)
		if err != nil {
			return "", err
		}
		if tested.ReplacedBy == "" && tested.Good {
			break
		}
		if _, err := workflow.Do(ctx, "send-back", act[Parcel, bool]{"post.send-back", a.sendBack}, p); err != nil {
			return "", err
		}
		if tested.ReplacedBy == "" {
			_, err := workflow.Do(ctx, "drop-pictures", act[string, bool]{"pictures.drop", a.dropPictures}, o.ID)
			return "ended: the test was not good", err
		}
		next := Parcel{Offer: o.ID, Round: round + 1}
		if _, err := workflow.Do(ctx, "reopen", act[Parcel, bool]{"offer.reopen", a.reopenOffer}, next); err != nil {
			return "", err
		}
	}

	account, err := a.payFarm(ctx, o)
	if err != nil {
		return "", err
	}
	if account == "" {
		_, err := workflow.Do(ctx, "send-back", act[Parcel, bool]{"post.send-back", a.sendBack}, p)
		return "ended: no account took the money", err
	}

	place, err := workflow.Do(ctx, "place", act[placeAsk, int]{"place.ask", a.askPlace},
		placeAsk{Lot: o.ID, Run: workflow.Info(ctx).Ref, Warm: p.Warm})
	if err != nil {
		return "", err
	}
	if place == 0 { // the store is full: whoever frees a place hands it to the next one and tells it
		if place, err = workflow.Wait(ctx, "place-free", placeFree); err != nil {
			return "", err
		}
	}
	o.Account = account // the lot pays its fees from the account that took the money
	if _, err := workflow.Call(ctx, "store", a.visit, Visit{Lot: o.ID, Why: fmt.Sprint("put into place ", place), Warm: p.Warm}); err != nil {
		return "", err
	}
	return workflow.Run(ctx, "begin-lot", func(ctx context.Context) (string, error) { return a.beginLot(ctx, o, place) })
}

// waitParcel waits up to 21 days. The offer's row decides who was first, the parcel or the
// end of the offer, so a parcel is never taken and forgotten.
func (a *App) waitParcel(ctx workflow.Ctx, o Offer, round int) (Parcel, bool, error) {
	start, err := a.now(ctx, fmt.Sprint("offered-", round))
	if err != nil {
		return Parcel{}, false, err
	}
	for look := 1; ; look++ {
		d, err := a.till(ctx, fmt.Sprintf("parcel-%d-%d", round, look), start.Add(21*day))
		if err != nil {
			return Parcel{}, false, err
		}
		p, err := workflow.Wait(ctx, "parcel", parcelCame, workflow.Timeout(d))
		if errors.Is(err, workflow.ErrTimeout) {
			p, err = workflow.Do(ctx, "close", act[Parcel, Parcel]{"offer.close", a.closeOffer}, Parcel{Offer: o.ID, Round: round})
			return p, p.ID != "", err
		}
		if err != nil || p.Round == round {
			return p, true, err
		}
	}
}

// testParcel runs the test as a run of its own. A farm that asks that run hears whether it
// was in time, also when the test is over and the offer goes on.
func (a *App) testParcel(ctx workflow.Ctx, o Offer, round int) (Tested, error) {
	group, err := workflow.Spawn(ctx, "testing", a.testing, []Testing{{Lot: o.ID, Round: round}})
	if err != nil {
		return Tested{}, err
	}
	note := testingNote{Offer: o.ID, Round: round, Run: group.Child(0)}
	if _, err := workflow.Do(ctx, "note-testing", act[testingNote, bool]{"offer.note-testing", a.noteTesting}, note); err != nil {
		return Tested{}, err
	}
	all, err := workflow.Wait(ctx, "tested", group.Done())
	if err != nil {
		return Tested{}, err
	}
	if all.Succeeded == 0 {
		return Tested{}, errors.New("the test of the parcel failed")
	}
	return all.Children[0].Out, nil
}

// payFarm pays the farm. After each refusal the farm has 14 days to name another account.
// It returns the account that took the money, "" for none.
func (a *App) payFarm(ctx workflow.Ctx, o Offer) (string, error) {
	account := o.Account
	for ask := 1; ; ask++ {
		paid, err := workflow.Call(ctx, "pay-farm", a.pay,
			Money{Account: account, Cents: o.Grams * centsPerGram, Group: o.ID, Party: o.Farm, Round: ask})
		if err != nil {
			return "", err
		}
		if !paid.Refused {
			return account, nil
		}
		if err := workflow.Progress(ctx, map[string]int{"account_question": ask}); err != nil {
			return "", err
		}
		asked, err := a.now(ctx, fmt.Sprint("asked-", ask))
		if err != nil {
			return "", err
		}
		var n NewAccount
		for look := 1; n.Ask != ask; look++ {
			d, err := a.till(ctx, fmt.Sprintf("account-%d-%d", ask, look), asked.Add(14*day))
			if err != nil {
				return "", err
			}
			n, err = workflow.Wait(ctx, "account", newAccount, workflow.Timeout(d))
			if errors.Is(err, workflow.ErrTimeout) {
				return "", nil
			}
			if err != nil {
				return "", err
			}
		}
		account = n.Account
	}
}

// runParcel takes one parcel: the offer gets it, or the post takes it back.
func (a *App) runParcel(ctx workflow.Ctx, p Parcel) (string, error) {
	took, err := workflow.Do(ctx, "claim", act[Parcel, claimed]{"offer.claim", a.claimOffer}, p)
	if err != nil {
		return "", err
	}
	if took.Round == 0 {
		_, err := workflow.Do(ctx, "send-back", act[Parcel, bool]{"post.send-back", a.sendBack}, p)
		return "sent back", err
	}
	p.Round = took.Round
	_, err = workflow.Do(ctx, "tell", tell[Parcel]{a, parcelCame}, message[Parcel]{took.Run, p})
	return "taken", err
}

type claimed struct {
	Run   workflow.RunRef `json:"run,omitzero"`
	Round int             `json:"round"` // 0: the offer does not take it
}

// claimOffer reads whether the offer took this parcel, which was decided when it came.
func (a *App) claimOffer(ctx context.Context, p Parcel) (out claimed, err error) {
	err = a.db.QueryRowContext(ctx, `SELECT run, round FROM offers WHERE id = ? AND parcel = ?`, p.Offer, p.ID).Scan(&out.Run.ID, &out.Round)
	if errors.Is(err, sql.ErrNoRows) {
		return claimed{}, nil
	}
	return out, err
}

// closeOffer ends the wait for a parcel, unless one was taken: then it returns that one.
func (a *App) closeOffer(ctx context.Context, in Parcel) (out Parcel, err error) {
	err = a.tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE offers SET open = 0 WHERE id = ? AND round = ? AND parcel = ''`, in.Offer, in.Round); err != nil {
			return err
		}
		out = in
		return tx.QueryRowContext(ctx, `SELECT parcel, warm FROM offers WHERE id = ?`, in.Offer).Scan(&out.ID, &out.Warm)
	})
	return out, err
}

func (a *App) reopenOffer(ctx context.Context, next Parcel) (bool, error) {
	_, err := a.db.ExecContext(ctx, `UPDATE offers SET parcel = '', warm = 0, testing = '', round = ? WHERE id = ? AND round < ?`, next.Round, next.Offer, next.Round)
	return err == nil, err
}

type testingNote struct {
	Offer string          `json:"offer"`
	Round int             `json:"round"`
	Run   workflow.RunRef `json:"run"`
}

func (a *App) noteTesting(ctx context.Context, n testingNote) (bool, error) {
	ref, err := json.Marshal(n.Run) // the whole ref: that of a child has a key and no id
	if err != nil {
		return false, err
	}
	_, err = a.db.ExecContext(ctx, `UPDATE offers SET testing = ? WHERE id = ? AND round = ?`, string(ref), n.Offer, n.Round)
	return err == nil, err
}

// sendBack stands for the order to the post; the id of the parcel makes two orders one.
func (a *App) sendBack(ctx context.Context, p Parcel) (bool, error) {
	a.log.InfoContext(ctx, "post: take the parcel back", slog.String("parcel", p.ID), slog.String("offer", p.Offer))
	return true, nil
}

// newOffer saves the offer's row and its flow together. It reports whether it was new.
func (a *App) newOffer(ctx context.Context, o Offer) (isNew bool, err error) {
	who, err := a.sealed(o.ID, map[string]string{"name": o.Name, "account": o.Account})
	if err != nil {
		return false, err
	}
	err = a.tx(ctx, func(tx *sql.Tx) error {
		run, err := a.intake.Start(ctx, a.eng.Tx(tx), o, workflow.Key("offer/"+o.ID), workflow.KeepKey(),
			workflow.Labels(map[string]string{lotLabel: o.ID}))
		if errors.Is(err, workflow.ErrExists) && !errors.Is(err, workflow.ErrKeyConflict) {
			return nil // this very request came before
		}
		if err != nil {
			return err
		}
		isNew = true
		_, err = tx.ExecContext(ctx, `INSERT INTO offers (id, farm, kind, grams, who, run) VALUES (?, ?, ?, ?, ?, ?)`,
			o.ID, o.Farm, o.Kind, o.Grams, who, run.Ref().ID)
		return err
	})
	a.eng.Wake()
	return isNew && err == nil, err
}
