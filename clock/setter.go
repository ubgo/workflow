package clock

import "time"

// Setter is a Clock that a waiting runner may move forward instead of
// sleeping. Fake implements it, so a flow that sleeps thirty days finishes
// at once under workflow.RunInline with a fake clock.
type Setter interface {
	Clock
	// Set moves the clock to t; it never moves it back.
	Set(t time.Time)
}

var _ Setter = (*Fake)(nil)
