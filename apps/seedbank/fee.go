package main

import (
	"fmt"
	"time"

	"github.com/ubgo/workflow"
)

// Fee is the fee of one quarter of a lot.
type Fee struct {
	Lot     string          `json:"lot"`
	Run     workflow.RunRef `json:"run"` // the lot's own flow
	Farm    string          `json:"farm"`
	Account string          `json:"account" workflow:"required"`
	Quarter int             `json:"quarter"`
	Cents   int             `json:"cents" workflow:"required"`
}

// What a person may decide about a fee that was refused three times.
const (
	decideAgain = "again"     // try again, with another account if there is one
	decideWaive = "waive"     // the farm need not pay it
	decideThrow = "throw-out" // the lot is thrown away
)

// Decision answers question number Ask.
type Decision struct {
	Ask     int    `json:"ask"`
	Do      string `json:"do"`
	Account string `json:"account,omitempty"`
}

// runFee collects the fee. One that is refused is tried again 5 and 15 days after the first
// refusal, and then a person decides. The lot's own flow goes on meanwhile.
func (a *App) runFee(ctx workflow.Ctx, f Fee) (string, error) {
	in := Money{Account: f.Account, Cents: f.Cents, Group: f.Lot, Party: f.Farm, Round: f.Quarter}
	pauses := []int{5, 10}
	for ask := 0; ; {
		// Each round is a new request to the bank: only a definite no leads here again.
		_, err := workflow.Do(ctx, "take", takeAction{a.bank}, in)
		if err == nil {
			return "paid", nil
		}
		if !workflow.IsPermanent(err) {
			return "", err
		}
		if len(pauses) > 0 {
			if err := workflow.Sleep(ctx, "pause", time.Duration(pauses[0])*day); err != nil {
				return "", err
			}
			pauses = pauses[1:]
			continue
		}
		ask++
		if err := workflow.Event(ctx, "ask", fmt.Sprintf("the fee of quarter %d was refused: again, waive or throw-out?", f.Quarter)); err != nil {
			return "", err
		}
		if err := workflow.Progress(ctx, map[string]int{"fee_question": ask}); err != nil {
			return "", err
		}
		var d Decision
		for d.Ask != ask {
			if d, err = workflow.Wait(ctx, "decision", decided); err != nil {
				return "", err
			}
		}
		switch d.Do {
		case decideWaive:
			return "waived", nil
		case decideThrow:
			_, err := workflow.Do(ctx, "end-lot", tell[string]{a, endLot}, message[string]{f.Run, "the fee was not paid"}, own)
			return "the lot goes", err
		}
		if d.Account != "" {
			in.Account = d.Account
			if _, err := workflow.Do(ctx, "new-account", tell[string]{a, lotAccount}, message[string]{f.Run, d.Account}, own); err != nil {
				return "", err
			}
		}
	}
}
