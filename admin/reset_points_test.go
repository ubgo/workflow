package admin_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
)

// A run failed since a child of its Spawn failed: the API says to begin at the Spawn, with the
// children that are done kept. Who may not see the child hears where to begin, and not which
// child it was.
func TestResetPointsOfAFailedChild(t *testing.T) {
	wd := newWorld(t)
	kid := workflow.Define("kid", func(ctx workflow.Ctx, o order) (receipt, error) {
		return workflow.Do(ctx, "tell", giver{"tell", true, workflow.Permanent(errors.New("no mail"))}, o)
	})
	top := workflow.Define("top", func(ctx workflow.Ctx, o order) (receipt, error) {
		g, err := workflow.Spawn(ctx, "kids", kid, []order{o})
		if err != nil {
			return receipt{}, err
		}
		if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
			return receipt{}, err
		}
		return receipt{}, errors.New("a child failed")
	})
	eng := wd.serve(kid, top)
	h, err := top.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	a := admin.New(eng)
	d, err := a.Run(wd.ctx, h.Ref().ID)
	if err != nil || d.Status != workflow.StatusFailed || len(d.Children) != 1 {
		t.Fatalf("%s with %d children, %v; want it failed with 1", d.Status, len(d.Children), err)
	}
	child := string(d.Children[0].Run)
	for hidden, shows := range map[string]bool{"none": true, "kid": false} {
		rec := do(t, hidesFlow(t, a, hidden), "GET", "/runs/"+string(h.Ref().ID)+"/reset-points", "")
		var got struct{ Points []admin.ResetPoint }
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || len(got.Points) != 1 {
			t.Fatalf("%v: %s", err, rec.Body)
		}
		p := got.Points[0]
		if p.From != "kids#0" || !p.KeepDone || p.IsGuess || !strings.Contains(p.Why, "kids#0") {
			t.Errorf("%+v; want the Spawn, with its children that are done kept", p)
		}
		if strings.Contains(rec.Body.String(), child) != shows || (string(p.Child) == child) != shows {
			t.Errorf("with %s hidden the child is shown: %v; want %v: %s", hidden, !shows, shows, rec.Body)
		}
	}
}
