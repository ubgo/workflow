package hostkit_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ubgo/workflow/internal/hostkit"
)

func TestWhyEnded(t *testing.T) {
	closing, driver, gone := errors.New("the shop closes"), errors.New("driver: cancelled"), errors.New("no such run")
	for name, c := range map[string]struct {
		cause, err error
		want       string
	}{
		"no error":                 {closing, nil, "<nil>"},
		"the ctx runs":             {nil, driver, "driver: cancelled"},
		"a driver's own words":     {closing, driver, "the shop closes: driver: cancelled"},
		"it says only cancelled":   {closing, context.Canceled, "the shop closes: context canceled"},
		"the cause is named":       {closing, fmt.Errorf("read: %w", closing), "read: the shop closes"},
		"an answer, not a cut":     {closing, fmt.Errorf("run r: %w", gone), "run r: no such run"},
		"a ctx that says only why": {context.Canceled, context.Canceled, "context canceled"},
	} {
		got := hostkit.WhyEnded(c.cause, c.err, gone)
		if fmt.Sprint(got) != c.want || c.err != nil && !errors.Is(got, c.err) {
			t.Errorf("%s: %v, want %s", name, got, c.want)
		}
	}
}
