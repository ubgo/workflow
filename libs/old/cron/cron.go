package cron

import "time"

// Schedule is a parsed schedule. Implementations are immutable and safe for
// concurrent use.
type Schedule interface {
	// Next returns the first fire time strictly after `after`, expressed in
	// loc. A nil loc means UTC, never the host zone, so the same schedule
	// behaves identically on every machine. It returns the zero time for a
	// schedule that never fires again (for example "0 0 30 2 *", 30 February);
	// callers must check IsZero.
	Next(after time.Time, loc *time.Location) time.Time

	// Between returns the fire times t with from < t <= to, ascending, at
	// most limit of them (limit <= 0 returns nil). The half-open range lets
	// a caller chain windows (last checked, now] without double-counting a
	// fire; limit bounds memory when a misfire window is unexpectedly long.
	Between(from, to time.Time, loc *time.Location, limit int) []time.Time

	// String returns the expression as parsed (trimmed), so a schedule can
	// be stored and later re-parsed into an equivalent schedule.
	String() string
}

// spec is a five-field wall-clock schedule. Each field is a bitset of the
// values it matches; dow uses bits 0-6 with Sunday at 0.
type spec struct {
	expr                          string
	minute, hour, dom, month, dow uint64
	domStar, dowStar              bool // field started with "*": the Vixie OR rule does not apply
}

func (s *spec) String() string { return s.expr }

func (s *spec) dayMatches(day time.Time) bool {
	domOK := s.dom&(1<<uint(day.Day())) != 0
	dowOK := s.dow&(1<<uint(day.Weekday())) != 0
	if s.domStar || s.dowStar {
		return domOK && dowOK
	}
	return domOK || dowOK
}

// Between implements Schedule.
func (s *spec) Between(from, to time.Time, loc *time.Location, limit int) []time.Time {
	return between(s, from, to, loc, limit)
}

func between(s Schedule, from, to time.Time, loc *time.Location, limit int) []time.Time {
	var out []time.Time
	for t := s.Next(from, loc); len(out) < limit && !t.IsZero() && !t.After(to); t = s.Next(t, loc) {
		out = append(out, t)
	}
	return out
}

// every is a fixed interval ("@every 90s"). Fire times are the multiples of
// the interval since the Unix epoch, so they are stable across restarts and
// nodes, and an interval never moves with DST: "@every 1h" is always 3600
// seconds apart.
type every struct {
	expr string
	step int64 // seconds, >= 1
}

func (e *every) String() string { return e.expr }

// Next implements Schedule. loc only sets the zone of the returned value.
func (e *every) Next(after time.Time, loc *time.Location) time.Time {
	if loc == nil {
		loc = time.UTC
	}
	sec := after.Unix() // floors, also for negative instants with nanoseconds
	k := sec / e.step
	if sec%e.step != 0 && sec < 0 {
		k-- // floor division
	}
	return time.Unix((k+1)*e.step, 0).In(loc)
}

// Between implements Schedule.
func (e *every) Between(from, to time.Time, loc *time.Location, limit int) []time.Time {
	return between(e, from, to, loc, limit)
}
