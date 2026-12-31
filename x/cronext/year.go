package cronext

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/cron"
)

// The years a year field may name. A schedule with "*" there ends after MaxYear.
const (
	MinYear = 1970
	MaxYear = 2199
)

// ParseYear reads seven fields, with the seconds first and the year last:
// "second minute hour day-of-month month day-of-week year". "0 0 9 1 JAN * 2027"
// fires at 09:00 on 1 January 2027 only, and "0 30 8 * * MON-FRI 2026-2028" on
// weekdays for three years. The six fields before the year mean what they mean to
// ParseSeconds, and a macro or "@every" fires every year.
//
// After its last year a schedule never fires again: Next returns the zero time.
// The year is the one in the schedule's zone.
//
// Other seven-field schedulers have the same order and other rules: they count
// the days of the week from 1, where 0 is Sunday here, and have "?" for "no
// value". "?" is refused, so an expression copied from one of them fails here
// and does not fire a day off. Names of days mean the same in both.
func ParseYear(expr string) (cron.Schedule, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" || strings.HasPrefix(trimmed, "@") {
		return ParseSeconds(expr)
	}
	parts := strings.Fields(trimmed)
	if len(parts) != 7 {
		return nil, &cron.ParseError{Expr: expr, Field: "expression", Reason: fmt.Sprintf("want 7 fields (second minute hour day-of-month month day-of-week year), got %d", len(parts))}
	}
	for _, i := range []int{3, 5} {
		if strings.Contains(parts[i], "?") {
			return nil, about(expr, standard[i-1].fail(parts[i], `"?" is not part of this dialect; write "*" (and day-of-week numbers as 0-6, Sunday 0)`))
		}
	}
	years, perr := year.values(parts[6])
	if perr != nil {
		return nil, about(expr, perr)
	}
	inner, err := ParseSeconds(strings.Join(parts[:6], " "))
	if err != nil {
		return nil, about(expr, err)
	}
	return &yearSpec{expr: trimmed, years: years, inner: inner.(*secSpec)}, nil
}

// yearSpec is a six-field schedule in some years only.
type yearSpec struct {
	expr  string
	years []int // ascending
	inner *secSpec
}

func (s *yearSpec) String() string { return s.expr }

// Next implements cron.Schedule: in each matching year from the one of after, the
// first time of the inner schedule, when it falls in that year. When it falls in
// a later one, the years between have none.
func (s *yearSpec) Next(after time.Time, loc *time.Location) time.Time {
	if loc == nil {
		loc = time.UTC
	}
	first := after.In(loc).Year()
	i, _ := slices.BinarySearch(s.years, first)
	for i < len(s.years) {
		y, from := s.years[i], after
		if y > first {
			from = time.Date(y, time.January, 1, 0, 0, 0, 0, loc).Add(-time.Nanosecond)
		}
		t := s.inner.Next(from, loc)
		if t.IsZero() {
			return time.Time{} // the six fields never fire at all
		}
		at := t.In(loc).Year()
		if at == y {
			return t
		}
		i, _ = slices.BinarySearch(s.years, at)
	}
	return time.Time{}
}

// Between implements cron.Schedule.
func (s *yearSpec) Between(from, to time.Time, loc *time.Location, limit int) []time.Time {
	return between(s, from, to, loc, limit)
}
