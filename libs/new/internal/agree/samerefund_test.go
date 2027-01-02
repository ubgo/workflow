package agree

import (
	"testing"

	"github.com/ubgo/workflow/journal"
)

// Undo may ask about a call that stands for sure when it may be the refund of a charge: it was done without a link, and
// another try of it had one and was refused. Undo has to name the charge of that link, and Standings has to be in doubt
// of that one.
func TestUndoAsksAboutARefundOnlyBesideAChargeInDoubt(t *testing.T) {
	const asks = "bank, finished: back#0 asked for the same to give back charge#0, and gave nothing back: if so, pass its name"
	done := journal.Record{Key: "back#0", Kind: journal.KindDo, Request: "q", Status: journal.StatusDone}
	refused := journal.Record{Key: "back#0", Kind: journal.KindDo, Request: "q",
		Status: journal.StatusFailed, Definite: true, Compensates: "charge#0"}
	lost := refused
	lost.Definite = false
	of := func(r journal.Record, key string) journal.Record { r.Compensates = key; return r }
	for name, c := range map[string]struct {
		why, charge    string
		first, another journal.Record
		want           bool
	}{
		"the charge is in doubt":              {asks, mayBeBack, done, refused, true},
		"the charge stands":                   {asks, stands, done, refused, false},
		"the charge is back":                  {asks, givenBack, done, refused, false},
		"nobody knows whether it was charged": {asks, mayStand, done, refused, false},
		"undo names no charge":                {"bank, finished: look at the provider", mayBeBack, done, refused, false},
		"undo names another call":             {"bank: back#0 asked for the same to give back other#0, and gave nothing back", mayBeBack, done, refused, false},
		"the link is to another call":         {asks, mayBeBack, done, of(refused, "other#0"), false},
		"no try has a link":                   {asks, mayBeBack, done, of(refused, ""), false},
		"the one with the link got no answer": {asks, mayBeBack, done, lost, false},
		"the one that worked has the link":    {asks, mayBeBack, of(done, "charge#0"), refused, false},
		"none worked":                         {asks, mayBeBack, of(refused, ""), refused, false},
	} {
		at := func(name string, r journal.Record) try {
			return try{id: TryID{Run: "o", Key: r.Key}, name: name, record: r}
		}
		refund := &thing{tries: []try{at("back#0", c.another), at("a1/back#0", c.first)}}
		charge := &thing{tries: []try{at("charge#0", journal.Record{Key: "charge#0", Status: journal.StatusDone})}}
		h := &history{things: []*thing{charge, refund}}
		s := &said{standings: map[*thing]string{charge: c.charge, refund: stands}, reasons: map[string]string{"a1/back#0": c.why}}
		if got := h.mayBeTheRefund(refund, s); got != c.want {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}
