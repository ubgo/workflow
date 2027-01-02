// Package ticks is the arithmetic of schedules: which ticks are due under a
// misfire policy, what a declaration looks like in the backend, and where in
// its spread a tick starts. It reads no clock and no store: every time is
// given to it, and the engine does what it answers.
package ticks

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
)

// Due are the ticks from the row's next fire time up to now that its misfire
// policy fires, and the next fire time after them. FireOnce fires the newest of
// all ticks found, however many there are. For the others a tick within grace of
// now is on time and fires; of the older ones, which are missed, Skip fires none
// and FireAll each. A Window drops missed ticks older than it. One call answers up
// to limit ticks; the rest are due at the next. Ticks that do not fire are not
// looked at, so a schedule that was paused for a year costs no more than another.
func Due(r backend.ScheduleRow, now time.Time, grace time.Duration, limit int) ([]time.Time, time.Time, error) {
	s, err := cron.Parse(r.Def.Spec.Expr)
	if err != nil {
		return nil, time.Time{}, err
	}
	loc, t := zone(r.Def.Spec), r.Next
	if t.IsZero() || t.After(now) {
		return nil, t, nil
	}
	oldest := now.Add(-max(grace, r.Def.Window)) // a tick before it does not fire
	switch {
	case r.Def.Misfire == workflow.FireOnce:
		t = newest(s, loc, t, now)
		if r.Def.Window > 0 && t.Before(oldest) {
			return nil, s.Next(t, loc), nil
		}
		return []time.Time{t}, s.Next(t, loc), nil
	case r.Def.Misfire == workflow.Skip:
		oldest = now.Add(-grace)
	case r.Def.Window <= 0:
		oldest = t
	}
	if t.Before(oldest) {
		t = s.Next(oldest.Add(-1), loc) // the first at oldest or after
	}
	var fires []time.Time
	for ; !t.IsZero() && !t.After(now); t = s.Next(t, loc) {
		if fires = append(fires, t); len(fires) >= limit {
			return fires, s.Next(t, loc), nil
		}
	}
	return fires, t, nil
}

// newest is the last tick up to now, given that tick is one of them. It halves the
// time in which it looks at each step.
func newest(s cron.Schedule, loc *time.Location, tick, now time.Time) time.Time {
	upTo := func(t time.Time) bool { return !t.IsZero() && !t.After(now) }
	for end := now; ; {
		next := s.Next(tick, loc)
		if !upTo(next) {
			return tick
		}
		half := next.Add(end.Sub(next) / 2)
		if later := s.Next(half, loc); upTo(later) {
			tick = later
		} else {
			tick, end = next, half
		}
	}
}

// Check returns ErrMisuse for a schedule whose expression cannot be read, or never fires.
func Check(d workflow.ScheduleDef) error {
	s, err := parse(d)
	if err == nil && s.Next(time.Unix(0, 0), nil).IsZero() { // the same from any day on and in any zone
		err = fmt.Errorf("%w: schedule %s: %q never fires: no month of it has such a day", workflow.ErrMisuse, d.Name, d.Spec.Expr)
	}
	return err
}

func parse(d workflow.ScheduleDef) (cron.Schedule, error) {
	s, err := cron.Parse(d.Spec.Expr)
	if err != nil {
		return nil, fmt.Errorf("%w: schedule %s: %w", workflow.ErrMisuse, d.Name, err)
	}
	return s, nil
}

// Row is a declaration as the backend keeps it, its next fire time the first
// tick after now.
func Row(d workflow.ScheduleDef, now time.Time) (backend.ScheduleRow, error) {
	s, err := parse(d)
	if err != nil {
		return backend.ScheduleRow{}, err
	}
	return backend.ScheduleRow{Def: d, Hash: declHash(d), Next: s.Next(now, zone(d.Spec))}, nil
}

// declHash is the hash of everything code declares of a schedule. Writer is left out: it
// has the flow's version and the name of a Go type, which a release changes while the
// schedule stays as it is. The row keeps the writer that built the input it holds.
func declHash(d workflow.ScheduleDef) string {
	z := backend.ZoneOf(d.Spec.Loc)
	all := []any{d.Flow, d.Name, d.Spec.Expr, z.Name, d.Input, d.Misfire, d.Window, d.SkipIfRunning, d.Jitter, d.Revision}
	if z.Fixed { // two fixed zones may have one name
		all = append(all, z.Offset)
	}
	b, _ := json.Marshal(all)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func zone(s cron.Spec) *time.Location {
	if s.Loc == nil {
		return time.UTC
	}
	return s.Loc
}

// Jitter is a delay below j fixed by the tick's key, so every worker that
// fires the tick picks the same one.
func Jitter(key string, j time.Duration) time.Duration {
	if j <= 0 {
		return 0
	}
	h := sha256.Sum256([]byte(key))
	return time.Duration(binary.BigEndian.Uint64(h[:8]) % uint64(j))
}
