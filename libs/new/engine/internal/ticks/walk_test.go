package ticks

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
)

var policies = []workflow.MisfirePolicy{workflow.FireOnce, workflow.Skip, workflow.FireAll}

// A schedule of every second was paused for two hundred years. A look at each tick it
// missed would not end before the time of the tests is over.
func TestDueAfterALongPause(t *testing.T) {
	for _, m := range policies {
		r := hourlyFrom(nine.AddDate(-200, 0, 0), m, 0)
		r.Def.Spec.Expr = "@every 1s"
		want := []time.Time{nine}
		if m == workflow.FireAll { // the newest alone, by its window
			r.Def.Window = time.Second
			want = []time.Time{nine.Add(-time.Second), nine}
		}
		got, next, err := Due(r, nine, 500*time.Millisecond, 100)
		if err != nil || !slices.EqualFunc(got, want, time.Time.Equal) || !next.Equal(nine.Add(time.Second)) {
			t.Errorf("policy %v: %v, next %v, %v; want %v", m, got, next, err, want)
		}
	}
}

// looks counts how often it is asked for the next tick.
type looks struct {
	cron.Schedule
	n int
}

func (l *looks) Next(after time.Time, loc *time.Location) time.Time {
	l.n++
	return l.Schedule.Next(after, loc)
}

// The newest of the ticks of a year is found in few looks.
func TestTheNewestIsFoundInFewLooks(t *testing.T) {
	s, err := cron.Parse("@every 1s")
	if err != nil {
		t.Fatal(err)
	}
	l := &looks{Schedule: s}
	if got := newest(l, time.UTC, nine.AddDate(-1, 0, 0), nine); !got.Equal(nine) {
		t.Errorf("the newest is %v, want %v", got, nine)
	}
	if l.n > 100 { // the time is halved at every two looks, and a year has 2^25 seconds
		t.Errorf("it took %d looks at the schedule", l.n)
	}
}

// dueWalk is Due as it is defined: a look at each tick.
func dueWalk(s cron.Schedule, r backend.ScheduleRow, now time.Time, grace time.Duration, limit int) (fires []time.Time, next time.Time) {
	loc := zone(r.Def.Spec)
	t := r.Next
	for ; !t.IsZero() && !t.After(now); t = s.Next(t, loc) {
		onTime := now.Sub(t) <= grace
		tooOld := r.Def.Window > 0 && now.Sub(t) > r.Def.Window
		if onTime || !tooOld && r.Def.Misfire != workflow.Skip {
			fires = append(fires, t)
		}
		if len(fires) >= limit && r.Def.Misfire != workflow.FireOnce {
			return fires, s.Next(t, loc)
		}
	}
	if n := len(fires); n > 1 && r.Def.Misfire == workflow.FireOnce {
		fires = fires[n-1:]
	}
	return fires, t
}

// What Due answers without a look at each tick is what the walk over all of them finds:
// for every policy, with and without a window, over changes of the clock, and for
// schedules with long gaps.
func TestDueFindsWhatAWalkFinds(t *testing.T) {
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Skip(err)
	}
	rnd := rand.New(rand.NewPCG(1, 2))
	upTo := func(d time.Duration) time.Duration { return time.Duration(rnd.Int64N(int64(d))) }
	fired := 0
	for _, expr := range []string{"@every 7m", "*/5 * * * *", "30 2 * * *", "0 * * * 1", "*/10 9-11 1 1,4 *", "0 0 29 2 *"} {
		s, err := cron.Parse(expr)
		if err != nil {
			t.Fatal(err)
		}
		for range 300 {
			from := nine.Add(-upTo(400 * 24 * time.Hour))
			r := backend.ScheduleRow{Next: s.Next(from, berlin)}
			r.Def.Spec = cron.Spec{Expr: expr, Loc: berlin}
			r.Def.Misfire = policies[rnd.IntN(len(policies))]
			if rnd.IntN(2) == 0 {
				r.Def.Window = upTo(72 * time.Hour)
			}
			now, grace := from.Add(upTo(40*24*time.Hour)), upTo(2*time.Hour)
			got, next, err := Due(r, now, grace, 32)
			want, after := dueWalk(s, r, now, grace, 32)
			if err != nil || !slices.EqualFunc(got, want, time.Time.Equal) || !next.Equal(after) {
				t.Fatalf("%q policy %v window %v grace %v, from %v to %v:\n%v, next %v, %v\nwant %v, next %v",
					expr, r.Def.Misfire, r.Def.Window, grace, r.Next, now, got, next, err, want, after)
			}
			fired += len(got)
		}
	}
	if fired < 500 {
		t.Errorf("only %d ticks fired: the test shows little", fired)
	}
}
