package workflowvet

import (
	"strings"
	"testing"
)

// The release of a schedule whose newer version drops a field the older one
// reads fails, although no version changed its own type.
func TestTypeCheckAcrossVersions(t *testing.T) {
	const versions = `
type In1 struct { Region string; Day string }
type In2 struct { Day string }
func one(workflow.Ctx, In1) (int, error) { return 0, nil }
func two(workflow.Ctx, In2) (int, error) { return 0, nil }
var ReportV1 = workflow.Define("report", one)
`
	r := newRelease(t)
	if got := r.check(versions+`var Report = workflow.Define("report", two, workflow.Version(2))`, Options{Update: true}); got != "" {
		t.Fatalf("a bump that drops a field: %s", got)
	}
	for name, last := range map[string]string{
		"a schedule":     `var Report = workflow.Define("report", two, workflow.Version(2)); var Nightly = workflow.Schedule(Report, "nightly", cron.Spec{Expr: "0 2 * * *"}, In2{})`,
		"an upgrade":     `var Report = workflow.Define("report", two, workflow.Version(2), workflow.UpgradeFrom(1))`,
		"a continuation": `var Report = workflow.Define("report", two, workflow.Version(2), workflow.ContinueFrom(1))`,
	} {
		if got := r.check(versions+last, Options{}); !strings.Contains(got, "field Region, which version 1 reads") {
			t.Errorf("%s: %q", name, got)
		}
	}
	if got := r.check(versions+`var Nightly = workflow.Schedule(ReportV1, "nightly", cron.Spec{Expr: "0 2 * * *"}, In1{})`, Options{Accept: []string{"report v2 in"}}); got != "" {
		t.Errorf("a schedule that keeps the field: %q", got)
	}
}

func TestSnapshotAcrossVersions(t *testing.T) {
	base := `
type N1 struct { Region string }
type P1 struct { ID int64; To N1 }
type N2 struct { Region string }
type P2 struct { ID int64; To N2 }
type R struct { ID int64 }
var F1 = workflow.Define("f", func(ctx workflow.Ctx, in P1) (R, error) { return R{}, nil })
var F2 = workflow.Define("f", func(ctx workflow.Ctx, in P2) (R, error) { return R{}, nil }, workflow.Version(2), workflow.ContinueFrom(1))
`
	for name, s := range map[string]string{
		"top level removed": rep(base, "type P2 struct { ID int64;", "type P2 struct {"),
		"nested removed":    rep(base, "type N2 struct { Region string }", "type N2 struct { }"),
		"retyped":           rep(base, "type P2 struct { ID int64;", "type P2 struct { ID string;"),
		"in a list":         rep(base, "type N2 struct { Region string }", "type N2 struct { }", "To N1", "To []N1", "To N2", "To []N2"),
		"quoted":            rep(base, "type P2 struct { ID int64;", "type P2 struct { ID int64 `json:\",string\"`;"),
	} {
		r := newRelease(t)
		if got := r.check(s, Options{Update: true}); got == "" {
			t.Errorf("%s: version 2 cannot read version 1's bytes and the check is silent", name)
		}
	}
}

// A type inside itself, and a number that grows, read in both versions.
func TestSnapshotUnchangedAcrossVersions(t *testing.T) {
	r := newRelease(t)
	if got := r.check(`
type N1 struct { Region string; Next *N1 }
type P1 struct { ID int32; To N1 }
type N2 struct { Region string; Next *N2 }
type P2 struct { ID int64; To N2 }
type R struct { ID int64 }
var F1 = workflow.Define("f", func(ctx workflow.Ctx, in P1) (R, error) { return R{}, nil })
var F2 = workflow.Define("f", func(ctx workflow.Ctx, in P2) (R, error) { return R{}, nil }, workflow.Version(2), workflow.ContinueFrom(1))
`, Options{Update: true}); got != "" {
		t.Error(got)
	}
}
