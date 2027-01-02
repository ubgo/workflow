package cron_test

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/cron"
)

func TestSpecHoldsExpressionAndZone(t *testing.T) {
	berlin, err := cron.LoadZone("Europe/Berlin")
	if err != nil {
		t.Skip(err)
	}
	from := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	next := func(s cron.Spec) time.Time {
		p, err := cron.Parse(s.Expr)
		if err != nil {
			t.Fatal(err)
		}
		return p.Next(from, s.Loc)
	}
	if got, want := next(cron.Spec{Expr: cron.DailyAt("02:00").MustExpr(), Loc: berlin}), time.Date(2026, 1, 2, 1, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("02:00 in Berlin: %v, want %v", got.UTC(), want)
	}
	if got, want := next(cron.Spec{Expr: "0 2 * * *"}), time.Date(2026, 1, 2, 2, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("a nil Loc must read as UTC: %v, want %v", got, want)
	}
}
