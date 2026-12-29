package backendtest

import (
	"testing"

	"github.com/ubgo/workflow/journal"
)

func init() {
	register("claim/renew-moves-the-lease-end", claimRenewMoves)
}

// claimRenewMoves: Renew moves the lease end to Now()+d. Past the first end
// and before the renewed one, a second claim takes nothing; past the renewed
// end it takes the run. A Renew that only checks the token lets two workers
// run one pass at once.
func claimRenewMoves(t *testing.T, h Harness) {
	f := newExpiring(t, h)
	id := f.one("rn")
	a := f.claimOne("rn", id)
	f.wait(f.lease / 2)
	cancel, err := f.be.Renew(f.ctx, id, a.Lease, f.lease)
	if err != nil || cancel {
		t.Fatalf("renew: cancel %v, %v; want false, nil", cancel, err)
	}
	f.wait(f.lease/2 + f.lease/4) // past the first end (L), before the renewed one (1.5 L)
	if cs := f.claim("n2", 10, "rn"); len(cs) != 0 {
		t.Fatal("a renewed lease was claimed again at its first end: the renewal did not move the lease end")
	}
	if _, err := f.be.Renew(f.ctx, id, a.Lease, f.lease); err != nil {
		t.Fatalf("a second renewal inside the renewed lease: %v", err)
	}
	f.wait(f.lease + f.lease/4)
	b := f.claimOne("rn", id)
	f.lost("Renew", func() error { _, err := f.be.Renew(f.ctx, id, a.Lease, f.lease); return err }())
	f.settle(b, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
}
