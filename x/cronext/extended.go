package cronext

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/workflow/cron"
)

// ParseExtended reads the five fields of cron.Parse, the macros and "@every"
// included, and these day items besides:
//
// Day of month:
//   - "L": the last day of the month.
//   - "L-n": n days before the last day (n 0-30; "L-1" is the day before the
//     last). A month too short for it does not fire.
//   - "nW": the weekday (Monday to Friday) nearest day n (1-31) of the month,
//     never in another month: a Saturday 1st fires on Monday the 3rd, and a
//     Sunday that ends the month on the Friday before. A month without day n
//     does not fire.
//   - "LW": the last weekday of the month.
//
// Day of week:
//   - "d#n": the n-th weekday d of the month (n 1-5; "MON#1", "5#3"). A month
//     without a fifth d does not fire for "#5".
//   - "dL": the last weekday d of the month ("FRIL", "5L").
//
// They mix with ordinary items in a list ("1,15,L", "MON#1,FRIL"). A field with
// one of them counts as restricted for the rule that either day field is enough:
// "0 0 L * FRI" fires on the last day of every month and on every Friday. An
// expression without one of them parses to what cron.Parse returns.
func ParseExtended(expr string) (cron.Schedule, error) {
	parts := strings.Fields(expr)
	if len(parts) != len(standard) || strings.HasPrefix(parts[0], "@") {
		return cron.Parse(expr)
	}
	s := &extSpec{expr: strings.TrimSpace(expr), minute: parts[0], hour: parts[1]}
	domText, dom, perr := splitDOM(parts[2])
	if perr != nil {
		return nil, about(expr, perr)
	}
	dowText, dow, perr := splitDOW(parts[4])
	if perr != nil {
		return nil, about(expr, perr)
	}
	if len(dom) == 0 && len(dow) == 0 {
		return cron.Parse(expr)
	}
	plain := slices.Clone(parts)
	plain[2], plain[4] = cmp.Or(domText, "*"), cmp.Or(dowText, "*")
	if _, err := cron.Parse(strings.Join(plain, " ")); err != nil {
		return nil, about(expr, err)
	}
	s.dom, s.dow = dom, dow
	s.months, _ = standard[3].values(parts[3])
	if domText != "" { // else the special items are all there is
		s.days, _ = standard[2].values(domText)
	}
	if dowText != "" {
		s.weekdays, _ = standard[4].values(dowText)
	}
	// A special item restricts its field, so "*" counts only when the field has
	// none.
	s.domStar = len(dom) == 0 && strings.HasPrefix(parts[2], "*")
	s.dowStar = len(dow) == 0 && strings.HasPrefix(parts[4], "*")
	return s, nil
}

// domKind is the kind of a special day-of-month item.
type domKind int

const (
	domLast        domKind = iota // "L" and "L-n"
	domNearest                    // "nW"
	domLastWeekday                // "LW"
)

type domItem struct {
	kind domKind
	n    int // days before the last for domLast, the day for domNearest
}

// dowItem is "d#n" (nth 1-5) or "dL" (nth 0: the last).
type dowItem struct {
	day time.Weekday
	nth int
}

// splitDOM separates the special items of a day-of-month field from the
// ordinary ones, which it rejoins.
func splitDOM(text string) (string, []domItem, *cron.ParseError) {
	f := standard[2]
	var plain []string
	var special []domItem
	for _, item := range strings.Split(text, ",") {
		up := strings.ToUpper(item)
		switch {
		case up == "L":
			special = append(special, domItem{kind: domLast})
		case up == "LW":
			special = append(special, domItem{kind: domLastWeekday})
		case strings.HasPrefix(up, "L-"):
			n, err := strconv.Atoi(up[2:])
			if err != nil || n < 0 || n > 30 {
				return "", nil, &cron.ParseError{Field: f.name, Value: item, Reason: "L-n needs n from 0 to 30"}
			}
			special = append(special, domItem{kind: domLast, n: n})
		case strings.HasSuffix(up, "W"):
			n, err := strconv.Atoi(up[:len(up)-1])
			if err != nil || n < 1 || n > 31 {
				return "", nil, &cron.ParseError{Field: f.name, Value: item, Reason: "nW needs a day from 1 to 31"}
			}
			special = append(special, domItem{kind: domNearest, n: n})
		case strings.Contains(up, "L") || strings.Contains(up, "#"):
			return "", nil, &cron.ParseError{Field: f.name, Value: item, Reason: "not a day-of-month item (L, L-n, nW and LW are the special ones)"}
		default:
			plain = append(plain, item)
		}
	}
	return strings.Join(plain, ","), special, nil
}

// splitDOW separates the "d#n" and "dL" items of a day-of-week field.
func splitDOW(text string) (string, []dowItem, *cron.ParseError) {
	f := standard[4]
	var plain []string
	var special []dowItem
	for _, item := range strings.Split(text, ",") {
		up := strings.ToUpper(item)
		switch {
		case strings.Contains(up, "#"):
			d, n, _ := strings.Cut(up, "#")
			day, err := parseWeekday(d)
			if err != nil {
				return "", nil, &cron.ParseError{Field: f.name, Value: item, Reason: err.Error()}
			}
			nth, aerr := strconv.Atoi(n)
			if aerr != nil || nth < 1 || nth > 5 {
				return "", nil, &cron.ParseError{Field: f.name, Value: item, Reason: "d#n needs n from 1 to 5"}
			}
			special = append(special, dowItem{day: day, nth: nth})
		case up == "L":
			return "", nil, &cron.ParseError{Field: f.name, Value: item, Reason: "a bare L is ambiguous here; write dL (\"FRIL\", \"5L\") for the last such weekday of the month"}
		case strings.HasSuffix(up, "L"):
			day, err := parseWeekday(up[:len(up)-1])
			if err != nil {
				return "", nil, &cron.ParseError{Field: f.name, Value: item, Reason: err.Error()}
			}
			special = append(special, dowItem{day: day})
		default:
			plain = append(plain, item)
		}
	}
	return strings.Join(plain, ","), special, nil
}

// parseWeekday reads one weekday, a number 0-7 (7 is Sunday) or a name.
func parseWeekday(text string) (time.Weekday, error) {
	v, err := standard[4].value(text)
	if err != nil {
		return 0, err
	}
	return time.Weekday(v % 7), nil
}

// extSpec is an expression with special day items. minute and hour are as they
// were written: the time of day is cron.Parse's to work out, on each day.
type extSpec struct {
	expr             string
	minute, hour     string
	months           []int
	days, weekdays   []int // the ordinary day items
	dom              []domItem
	dow              []dowItem
	domStar, dowStar bool // the field starts with "*": both day fields must match
}

// lastDay is the number of days in day's month.
func lastDay(day time.Time) int {
	return time.Date(day.Year(), day.Month()+1, 0, 0, 0, 0, 0, time.UTC).Day()
}

// nearestWeekday is the weekday of day's month nearest day n, or 0 when the
// month has no day n.
func nearestWeekday(day time.Time, n int) int {
	last := lastDay(day)
	if n > last {
		return 0
	}
	switch time.Date(day.Year(), day.Month(), n, 0, 0, 0, 0, time.UTC).Weekday() {
	case time.Saturday:
		if n == 1 {
			return 3 // Monday the 3rd: never the month before
		}
		return n - 1
	case time.Sunday:
		if n == last {
			return n - 2 // Friday: never the month after
		}
		return n + 1
	}
	return n
}

// lastWeekday is the last Monday-to-Friday day of day's month.
func lastWeekday(day time.Time) int {
	last := lastDay(day)
	switch time.Date(day.Year(), day.Month(), last, 0, 0, 0, 0, time.UTC).Weekday() {
	case time.Saturday:
		return last - 1
	case time.Sunday:
		return last - 2
	}
	return last
}

func (s *extSpec) dayMatches(day time.Time) bool {
	dom := slices.Contains(s.days, day.Day()) || slices.ContainsFunc(s.dom, func(it domItem) bool { return it.matches(day) })
	dow := slices.Contains(s.weekdays, int(day.Weekday())) || day.Weekday() == time.Sunday && slices.Contains(s.weekdays, 7) ||
		slices.ContainsFunc(s.dow, func(it dowItem) bool { return it.matches(day) })
	if s.domStar || s.dowStar {
		return dom && dow
	}
	return dom || dow
}

func (it domItem) matches(day time.Time) bool {
	switch it.kind {
	case domNearest:
		return day.Day() == nearestWeekday(day, it.n)
	case domLastWeekday:
		return day.Day() == lastWeekday(day)
	default:
		return day.Day() == lastDay(day)-it.n
	}
}

func (it dowItem) matches(day time.Time) bool {
	switch {
	case day.Weekday() != it.day:
		return false
	case it.nth == 0:
		return day.Day()+7 > lastDay(day)
	}
	return (day.Day()-1)/7+1 == it.nth
}

// searchYears is how far Next looks, as far as package cron does: a 29 February on
// one weekday comes back after at most 40 years.
const searchYears = 41

// Next implements cron.Schedule. It walks the days, and asks cron.Parse for the
// times of one that matches.
func (s *extSpec) Next(after time.Time, loc *time.Location) time.Time {
	if loc == nil {
		loc = time.UTC
	}
	local := after.In(loc)
	// A day early: the end of a gap at midnight is on the next day.
	day := time.Date(local.Year(), local.Month(), local.Day()-1, 0, 0, 0, 0, time.UTC)
	for end := day.AddDate(searchYears, 0, 0); !day.After(end); day = day.AddDate(0, 0, 1) {
		best := s.onDay(day, after, loc)
		if best.IsZero() {
			continue
		}
		// The next day too: where the clock goes back over midnight, one of its
		// times may come first.
		if t := s.onDay(day.AddDate(0, 0, 1), after, loc); !t.IsZero() && t.Before(best) {
			return t
		}
		return best
	}
	return time.Time{}
}

// onDay is the first time of the civil day after the given one, or the zero time.
func (s *extSpec) onDay(day, after time.Time, loc *time.Location) time.Time {
	if !slices.Contains(s.months, int(day.Month())) || !s.dayMatches(day) {
		return time.Time{}
	}
	one, err := cron.Parse(fmt.Sprintf("%s %s %d %d *", s.minute, s.hour, day.Day(), day.Month()))
	if err != nil { // ParseExtended has read both texts
		return time.Time{}
	}
	// The expression has no year: only a time near the day is one of this year.
	const near = 48 * time.Hour
	if from := day.Add(-near); after.Before(from) {
		after = from
	}
	if t := one.Next(after, loc); !t.IsZero() && t.Before(day.Add(24*time.Hour+near)) {
		return t
	}
	return time.Time{}
}

// Between implements cron.Schedule.
func (s *extSpec) Between(from, to time.Time, loc *time.Location, limit int) []time.Time {
	return between(s, from, to, loc, limit)
}

// String implements cron.Schedule.
func (s *extSpec) String() string { return s.expr }
