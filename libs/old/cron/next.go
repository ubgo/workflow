package cron

import (
	"sort"
	"time"
)

// searchYears bounds how far Next looks ahead before giving up. The rarest day
// an expression can ask for is a 29 February on one weekday: it comes back after
// at most 40 years (2072 to 2112, since 2100 is not a leap year). One more year
// of margin covers any expression that can fire, so a zero result means that
// this one never does.
const searchYears = 41

// allHours is the hour bitset of a schedule that matches every hour; such a
// schedule follows real time across DST transitions (see the package doc).
const allHours = uint64(1)<<24 - 1

// Next implements Schedule. Days are walked as civil dates (in UTC, where
// AddDate never meets a DST shift) and each matching wall time is mapped to
// real instants by resolve, which applies the DST rules.
func (s *spec) Next(after time.Time, loc *time.Location) time.Time {
	if loc == nil {
		loc = time.UTC
	}
	local := after.In(loc)
	// Start a day early: a gap at midnight can move a wall time across the
	// date line of the reference instant.
	day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -1)
	end := day.AddDate(searchYears, 0, 0)
	for ; !day.After(end); day = day.AddDate(0, 0, 1) {
		if s.month&(1<<uint(day.Month())) == 0 {
			// Jump to the last day of this month; the loop step lands on the 1st of the next.
			day = time.Date(day.Year(), day.Month()+1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, -1)
			continue
		}
		best, ok := s.firstOnDay(day, after, loc)
		if !ok {
			continue
		}
		// Fire times of a later wall day are later instants, except across
		// an overlap that straddles midnight; checking the next day as well
		// covers that case.
		if t, ok := s.firstOnDay(day.AddDate(0, 0, 1), after, loc); ok && t.Before(best) {
			best = t
		}
		return best.In(loc)
	}
	return time.Time{}
}

// firstOnDay returns the earliest fire instant strictly after `after` among
// the wall times of the civil day `day`; false when the day does not match.
func (s *spec) firstOnDay(day, after time.Time, loc *time.Location) (time.Time, bool) {
	if s.month&(1<<uint(day.Month())) == 0 || !s.dayMatches(day) {
		return time.Time{}, false
	}
	return firstFire(day, after, loc, s.hour, s.minute)
}

// firstFire returns the earliest fire instant strictly after `after` among
// the wall times hour:minute (bitsets) of the civil day `day`; false when
// none is after it.
//
// Each wall time is mapped to instants by resolve, which owns the DST
// rules; firstFire only decides which wall times are worth resolving.
// An instant of wall time w is w minus an offset in force near the day, so
// it lies within [w-hi, w-lo], where lo and hi are the smallest and largest
// offsets around the day (offsetBounds). Walking wall times in ascending
// order, a wall time whose latest instant is not after `after` is skipped
// unresolved, and the walk stops at the first wall time whose earliest
// instant cannot beat the best found. An every-minute schedule so resolves
// one or two wall times a day instead of 1,440.
func firstFire(day, after time.Time, loc *time.Location, hour, minute uint64) (time.Time, bool) {
	periodic := hour == allHours
	base := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC).Unix()
	lo, hi := offsetBounds(base, loc)
	// Fire instants are whole seconds, so t > after exactly when t's
	// seconds exceed after's (Unix floors, for negative instants too).
	floor := after.Unix()
	var best time.Time
	found := false
	for h := 0; h < 24; h++ {
		if hour&(1<<uint(h)) == 0 {
			continue
		}
		for m := 0; m < 60; m++ {
			if minute&(1<<uint(m)) == 0 {
				continue
			}
			w := base + int64(h*3600+m*60)
			if found && w-int64(hi) >= best.Unix() {
				return best, true // no later wall time can fire earlier
			}
			if w-int64(lo) <= floor {
				continue // every instant of w is at or before `after`
			}
			for _, t := range resolve(day.Year(), day.Month(), day.Day(), h, m, loc, periodic) {
				if t.After(after) && (!found || t.Before(best)) {
					best, found = t, true
				}
			}
		}
	}
	return best, found
}

// offsetBounds returns the smallest and largest UTC offsets (seconds) loc
// is at from two days before the civil day starting at base (Unix seconds
// of its midnight read as UTC) to three days after it. That window holds
// every instant resolve reads an offset at for a wall time of the day (a
// day either side of it), so every instant resolve returns for the day's
// wall times lies within [wall-hi, wall-lo]. It walks loc's zone periods
// with ZoneBounds: one or two for most days.
func offsetBounds(base int64, loc *time.Location) (lo, hi int) {
	end := base + 3*86400
	t := time.Unix(base-2*86400, 0).In(loc)
	_, lo = t.Zone()
	hi = lo
	for range 64 { // a zone changes a handful of times in five days at most
		_, until := t.ZoneBounds()
		if until.IsZero() || until.Unix() > end || !until.After(t) {
			break
		}
		t = until
		_, off := t.Zone()
		lo, hi = min(lo, off), max(hi, off)
	}
	return lo, hi
}

// resolve maps a wall time in loc to the instants it fires at.
//
// Invariant: the result has 0, 1 or 2 ascending instants. An ordinary wall
// time yields one. A wall time in a spring-forward gap yields the instant
// the gap ends for a fixed-time schedule, nothing for a periodic one. A wall
// time in a fall-back overlap yields its first occurrence for a fixed-time
// schedule, both occurrences for a periodic one.
func resolve(y int, mo time.Month, d, h, mi int, loc *time.Location, periodic bool) []time.Time {
	wall := time.Date(y, mo, d, h, mi, 0, 0, time.UTC).Unix()
	// The offsets in force a day either side cover any transition near this
	// wall time (offsets never exceed a day, and zones change at most once
	// within a couple of days).
	before := offsetAt(wall-86400, loc)
	after := offsetAt(wall+86400, loc)
	var out []time.Time
	for _, off := range uniqueOffsets(before, offsetAt(wall, loc), after) {
		t := wall - int64(off)
		if offsetAt(t, loc) == off {
			out = append(out, time.Unix(t, 0))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Before(out[j]) })
	switch {
	case len(out) == 0:
		if periodic {
			return nil
		}
		// Applying the pre-gap offset lands inside the post-gap period;
		// that period's start is the first valid instant after the gap.
		start, _ := time.Unix(wall-int64(before), 0).In(loc).ZoneBounds()
		return []time.Time{start}
	case len(out) > 1 && !periodic:
		return out[:1]
	}
	return out
}

func offsetAt(unix int64, loc *time.Location) int {
	_, off := time.Unix(unix, 0).In(loc).Zone()
	return off
}

func uniqueOffsets(offs ...int) []int {
	var out []int
	for _, o := range offs {
		dup := false
		for _, p := range out {
			dup = dup || p == o
		}
		if !dup {
			out = append(out, o)
		}
	}
	return out
}
