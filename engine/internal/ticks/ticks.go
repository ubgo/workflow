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
// to limit ticks; the rest are due at the next.
func Due(r backend.ScheduleRow, now time.Time, grace time.Duration, limit int) ([]time.Time, time.Time, error) {
	s, err := cron.Parse(r.Def.Spec.Expr)
	if err != nil {
		return nil, time.Time{}, err
	}
	loc := zone(r.Def.Spec)
	var fires []time.Time
	t := r.Next
	for ; !t.IsZero() && !t.After(now); t = s.Next(t, loc) {
		switch {
		case now.Sub(t) <= grace:
			fires = append(fires, t)
		case r.Def.Window > 0 && now.Sub(t) > r.Def.Window:
		case r.Def.Misfire != workflow.Skip:
			fires = append(fires, t)
		}
		if n := len(fires); n > 1 && r.Def.Misfire == workflow.FireOnce {
			fires = fires[n-1:]
		}
		if len(fires) >= limit && r.Def.Misfire != workflow.FireOnce {
			return fires, s.Next(t, loc), nil
		}
	}
	return fires, t, nil
}

// Row is a declaration as the backend keeps it, its next fire time the first
// tick after now.
func Row(d workflow.ScheduleDef, now time.Time) (backend.ScheduleRow, error) {
	s, err := cron.Parse(d.Spec.Expr)
	if err != nil {
		return backend.ScheduleRow{}, fmt.Errorf("%w: schedule %s: %w", workflow.ErrMisuse, d.Name, err)
	}
	return backend.ScheduleRow{Def: d, Hash: declHash(d), Next: s.Next(now, zone(d.Spec))}, nil
}

// declHash is the hash of everything code declares of a schedule.
func declHash(d workflow.ScheduleDef) string {
	z := backend.ZoneOf(d.Spec.Loc)
	all := []any{d.Flow, d.Name, d.Spec.Expr, z.Name, d.Input, d.Writer, d.Misfire, d.Window, d.SkipIfRunning, d.Jitter, d.Revision}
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
