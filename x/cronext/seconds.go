package cronext

import (
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow/cron"
)

// ParseSeconds reads six fields, with the seconds first: "second minute hour
// day-of-month month day-of-week". "*/10 * * * * *" fires every ten seconds, and
// "30 0 9 * * MON-FRI" at 09:00:30 on weekdays. The other five fields, the macros
// and "@every" mean what they mean to cron.Parse; a macro fires at second 0.
//
// Daylight saving follows the minute the seconds belong to: a fixed-time minute
// in the gap of spring fires at the first instant after the gap plus its seconds,
// and with "*" for the hour both occurrences of a minute in autumn fire.
func ParseSeconds(expr string) (cron.Schedule, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" || strings.HasPrefix(trimmed, "@") {
		s, err := cron.Parse(expr)
		return s, about(expr, err)
	}
	parts := strings.Fields(trimmed)
	if len(parts) != 6 {
		return nil, &cron.ParseError{Expr: expr, Field: "expression", Reason: fmt.Sprintf("want 6 fields (second minute hour day-of-month month day-of-week), got %d", len(parts))}
	}
	seconds, perr := second.values(parts[0])
	if perr != nil {
		return nil, about(expr, perr)
	}
	minutes, err := cron.Parse(strings.Join(parts[1:], " "))
	if err != nil {
		return nil, about(expr, err)
	}
	return &secSpec{expr: trimmed, seconds: seconds, minutes: minutes}, nil
}

// secSpec fires at each of its seconds in every minute that minutes fires at.
type secSpec struct {
	expr    string
	seconds []int // ascending
	minutes cron.Schedule
}

func (s *secSpec) String() string { return s.expr }

// Next implements cron.Schedule. The minute that after is in comes first, since
// a later second of it may still be due.
func (s *secSpec) Next(after time.Time, loc *time.Location) time.Time {
	if loc == nil {
		loc = time.UTC
	}
	m := after.Truncate(time.Minute)
	if !s.minutes.Next(m.Add(-time.Second), loc).Equal(m) {
		m = s.minutes.Next(after, loc)
	}
	for ; !m.IsZero(); m = s.minutes.Next(m, loc) {
		for _, sec := range s.seconds {
			if t := m.Add(time.Duration(sec) * time.Second); t.After(after) {
				return t.In(loc)
			}
		}
	}
	return time.Time{}
}

// Between implements cron.Schedule.
func (s *secSpec) Between(from, to time.Time, loc *time.Location, limit int) []time.Time {
	return between(s, from, to, loc, limit)
}
