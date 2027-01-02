package main

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
)

const (
	visitName = "cold.visit"
	lotName   = "lot"
	lotLabel  = "lot"
	saleLabel = "sale"
)

// The signals, each with the value it carries.
var (
	parcelCame = workflow.NewSignal[Parcel]("parcel")
	newAccount = workflow.NewSignal[NewAccount]("new-account")
	bankNews   = workflow.NewSignal[BankNews]("bank-news")
	placeFree  = workflow.NewSignal[int]("place-free")
	leftRoom   = workflow.NewSignal[string]("left-the-room")
	decided    = workflow.NewSignal[Decision]("decision")
	stopSample = workflow.NewSignal[bool]("stop-sample")
)

// NewAccount answers question number Ask of a flow that was refused an account.
type NewAccount struct {
	Ask     int    `json:"ask"`
	Account string `json:"account"`
}

// BankNews is what the bank calls us with about a payment that it held back.
type BankNews struct {
	Payment string `json:"payment"`
	OK      bool   `json:"ok"`
}

// flows are the flows of one App: their actions need its bank, its lab and its tables.
type flows struct {
	intake   workflow.Flow[Offer, string]
	parcel   workflow.Flow[Parcel, string]
	testing  workflow.Flow[Testing, Tested]
	sample   workflow.Flow[Sample, SampleResult]
	pay      workflow.Flow[Money, Paid]
	take     workflow.Flow[Money, Paid]
	refund   workflow.Flow[GiveBack, Paid]
	visit    workflow.Flow[Visit, string]
	lotV1    workflow.Flow[LotV1, string]
	lotV2    workflow.Flow[LotV2, string]
	fee      workflow.Flow[Fee, string]
	forget   workflow.Flow[string, string]
	ministry workflow.Flow[string, int]
	sale     workflow.Flow[Sale, SaleResult]
	alarm    workflow.Flow[time.Time, bool]
}

// patient is for the bank and the lab: an outage of less than three days is waited out.
var patient = workflow.Retry(workflow.RetryPolicy{Initial: time.Minute, Max: 2 * time.Hour, Jitter: 0.1, Until: 3 * day})

// own is for the app's own tables.
var own = workflow.Retry(workflow.RetryPolicy{Attempts: 8, Initial: time.Second, Max: time.Minute})

func (a *App) define() {
	a.intake = workflow.Define("offer", a.runIntake, own, workflow.Accepts(parcelCame, newAccount, placeFree))
	a.parcel = workflow.Define("parcel", a.runParcel, own)
	a.testing = workflow.Define("testing", a.runTesting, own, workflow.Accepts(replaceBy))
	a.sample = workflow.Define("sample", a.runSample, patient, workflow.Accepts(stopSample))
	a.pay = workflow.Define("money.pay", a.runPay, patient, workflow.Accepts(bankNews))
	a.take = workflow.Define("money.take", a.runTake, patient)
	a.refund = workflow.Define("money.refund", a.runRefund, patient).
		LimitBy(1, func(GiveBack) string { return "refunds" }, workflow.ReleaseWhileWaiting())
	a.visit = workflow.Define(visitName, a.runVisit, own, workflow.Accepts(leftRoom), workflow.Queue(coldQueue)).
		LimitBy(1, func(Visit) string { return "cold-room" })
	a.lotV1 = workflow.Define(lotName, a.runLotV1, own, workflow.Accepts(endLot, lotAccount))
	a.lotV2 = workflow.Define(lotName, a.runLotV2, own, workflow.Accepts(endLot, lotAccount),
		workflow.Version(2), workflow.ContinueFrom(1))
	a.fee = workflow.Define("lot.fee", a.runFee, patient, workflow.Accepts(decided))
	a.forget = workflow.Define("lot.forget", a.runForget, own)
	a.ministry = workflow.Define("ministry", a.runMinistry, patient).
		LimitBy(1, func(string) string { return "ministry" })
	a.sale = workflow.Define("sale", a.runSale, own, workflow.Accepts(join, paidUp, leave, weighed))
	a.alarm = workflow.Define("alarm", a.runAlarm)
}

// definitions are the flows of the general worker. The release before knew version 1 of a lot.
func (a *App) definitions() []workflow.Definition {
	defs := []workflow.Definition{a.intake, a.parcel, a.testing, a.sample, a.pay, a.take, a.refund, a.lotV1,
		a.fee, a.forget, a.ministry, a.sale, a.alarm}
	if !a.cfg.OldOnly {
		defs = append(defs, a.lotV2)
	}
	return defs
}

// till is how long it is until end, for Sleep, Timeout and OnTimeout. It is never 0, which
// means "for ever" in a Timeout. The id is another one at each use within a generation.
func (a *App) till(ctx workflow.Ctx, id string, end time.Time) (time.Duration, error) {
	at, err := a.now(ctx, id)
	if d := end.Sub(at); d != 0 {
		return d, err
	}
	return -1, err
}

// now is the time as a saved call.
func (a *App) now(ctx workflow.Ctx, id string) (time.Time, error) {
	return workflow.Run(ctx, id, func(context.Context) (time.Time, error) { return a.clk.Now().UTC(), nil }, workflow.ReadOnly())
}

// runAlarm ends at a date. As a child it is a deadline that several Selects share.
func (a *App) runAlarm(ctx workflow.Ctx, at time.Time) (bool, error) {
	d, err := a.till(ctx, "now", at)
	if err != nil {
		return false, err
	}
	return true, workflow.Sleep(ctx, "sleep", d)
}
