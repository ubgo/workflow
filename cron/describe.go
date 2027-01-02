package cron

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Describe returns an English description of a five-field expression, a
// macro or "@every <duration>", for a settings page or an admin list:
//
//	"0 9 * * MON-FRI"  At 09:00, Monday through Friday
//	"*/15 * * * *"     Every 15 minutes
//	"5 * * * *"        At minute 5 past every hour
//	"*/45 * * * *"     At minutes 0 and 45 past every hour
//	"@every 1h30m"     Every 1 hour and 30 minutes
//
// When both day fields are restricted the description says "or", as cron fires on
// either. Times are the schedule's wall clock, 24-hour; the text names no zone,
// since the expression has none. A bad expression returns the *ParseError of
// Parse.
func Describe(expr string) (string, error) {
	trimmed := strings.TrimSpace(expr)
	if _, err := Parse(expr); err != nil {
		return "", err
	}
	if strings.HasPrefix(trimmed, "@") {
		return describeMacro(trimmed)
	}
	return describeFields(strings.Fields(trimmed)), nil
}

func describeMacro(trimmed string) (string, error) {
	parts := strings.Fields(trimmed)
	if strings.ToLower(parts[0]) == everyPrefix {
		d, _ := time.ParseDuration(parts[1]) // validated by the parser
		return "Every " + durationWords(d), nil
	}
	return describeFields(strings.Fields(macros[strings.ToLower(parts[0])])), nil
}

// durationWords writes d as "1 hour and 30 minutes".
func durationWords(d time.Duration) string {
	var out []string
	for _, u := range []struct {
		d    time.Duration
		name string
	}{{24 * time.Hour, "day"}, {time.Hour, "hour"}, {time.Minute, "minute"}, {time.Second, "second"}} {
		if n := int64(d / u.d); n > 0 {
			out = append(out, plural(int(n), u.name))
			d -= time.Duration(n) * u.d
		}
	}
	return joinList(out)
}

func (it item) single() bool { return it.form == formValue }

// readItems reads a field that Parse has accepted, as what it fires at. Sunday given as
// 7 reads as 0, and a range over both, "0-7", as 0-6. What is written twice is named once.
// A step that goes past the end of its range leaves the first value alone, and one that
// does not divide its field is no period: "*/45" is the minutes 0 and 45, 45 minutes and
// then 15 apart.
func readItems(text string, position int) []item {
	f := fields[position]
	items, _ := parseItems(text, f)
	var out []item
	spread := false
	for _, it := range items {
		if position == fieldDOW && it.lo == 0 && it.hi == sundayAs7 {
			it.hi-- // the same days: of the steps only 1 and 7 meet the 7, which is the 0 again
		}
		switch {
		case it.single() && it.lo == sundayAs7 && position == fieldDOW:
			out = append(out, valueItem(0))
		case it.step > it.hi-it.lo:
			out = append(out, valueItem(it.lo))
		case isPeriodic(position) && it.lo == f.min && it.hi == f.max && (f.max-f.min+1)%it.step != 0:
			spread = true
			for v := it.lo; v <= it.hi; v += it.step {
				out = append(out, valueItem(v))
			}
		default:
			out = append(out, it)
		}
	}
	if _, ok := singles(out); ok && spread { // "10,*/45": in order, each once
		slices.SortFunc(out, func(a, b item) int { return a.lo - b.lo })
	}
	var once []item
	for _, it := range out {
		if !slices.Contains(once, it) {
			once = append(once, it)
		}
	}
	return once
}

func valueItem(v int) item { return item{lo: v, hi: v, step: 1, form: formValue} }

// isPeriodic reports whether a step in the field is described as a period, as in "every
// 15 minutes". A step of days is not: it is "every 2nd day of the month".
func isPeriodic(position int) bool {
	return position == fieldMinute || position == fieldHour || position == fieldMonth
}

// singles returns the values when every item is a plain value.
func singles(items []item) ([]int, bool) {
	var out []int
	for _, it := range items {
		if !it.single() {
			return nil, false
		}
		out = append(out, it.lo)
	}
	return out, true
}

func isStar(items []item) bool {
	return len(items) == 1 && items[0].form == formStar && items[0].step == 1
}

func describeFields(parts []string) string {
	minute := readItems(parts[fieldMinute], fieldMinute)
	hour := readItems(parts[fieldHour], fieldHour)
	out := describeTime(minute, hour)
	if day := describeDays(parts[fieldDOM], parts[fieldDOW]); day != "" {
		out += ", " + day
	}
	if month := describeMonths(parts[fieldMonth]); month != "" {
		out += ", " + month
	}
	r := []rune(out)
	r[0] = unicode.ToUpper(r[0])
	return string(r)
}

// maxTimes is how many clock times "At 09:00, 12:00 and 17:00" lists
// before the description switches to field phrases.
const maxTimes = 8

func describeTime(minute, hour []item) string {
	mins, mOK := singles(minute)
	hours, hOK := singles(hour)
	if mOK && hOK && len(mins)*len(hours) <= maxTimes {
		var times []string
		for _, h := range hours {
			for _, m := range mins {
				times = append(times, fmt.Sprintf("%02d:%02d", h, m))
			}
		}
		return "at " + joinList(times)
	}
	if mOK && len(mins) == 1 && mins[0] == 0 {
		switch {
		case isStar(hour):
			return "every hour"
		case len(hour) == 1 && hour[0].form == formStar:
			return "every " + plural(hour[0].step, "hour")
		}
	}
	phrase := minutePhrase(minute)
	return phrase + hourQualifier(hour, strings.HasPrefix(phrase, "at "))
}

// minutePhrase describes the minutes when they make no short list of times.
func minutePhrase(items []item) string {
	texts := itemTexts(items, strconv.Itoa)
	if len(items) != 1 {
		return "at minutes " + joinList(texts)
	}
	it := items[0]
	switch {
	case it.single():
		return "at minute " + texts[0]
	case it.form == formStar && it.step == 1:
		return "every minute"
	case it.form == formStar:
		return "every " + plural(it.step, "minute")
	case it.step == 1:
		return fmt.Sprintf("every minute from %d through %d", it.lo, it.hi)
	default:
		return fmt.Sprintf("every %s from minute %d through %d", plural(it.step, "minute"), it.lo, it.hi)
	}
}

// itemTexts writes each item of a mixed list.
func itemTexts(items []item, name func(int) string) []string {
	out := make([]string, len(items))
	for i, it := range items {
		switch {
		case it.form == formStar && it.step == 1:
			out[i] = "every value"
		case it.form == formStar:
			out[i] = "every " + ordinal(it.step)
		case it.single():
			out[i] = name(it.lo)
		case it.step == 1:
			out[i] = name(it.lo) + " through " + name(it.hi)
		default:
			out[i] = "every " + ordinal(it.step) + " from " + name(it.lo) + " through " + name(it.hi)
		}
	}
	return out
}

func hourQualifier(items []item, minuteAt bool) string {
	hh := func(h int) string { return fmt.Sprintf("%02d", h) }
	if isStar(items) {
		if minuteAt {
			return " past every hour"
		}
		return ""
	}
	lead := ", "
	if minuteAt {
		lead = " past every hour, "
	}
	if len(items) == 1 {
		it := items[0]
		switch {
		case it.form == formStar && minuteAt:
			return ", every " + plural(it.step, "hour")
		case it.form == formStar:
			return ", during every " + ordinal(it.step) + " hour"
		case it.step == 1:
			return lead + fmt.Sprintf("between %02d:00 and %02d:59", it.lo, it.hi)
		default:
			return fmt.Sprintf(", every %s between %02d:00 and %02d:59", plural(it.step, "hour"), it.lo, it.hi)
		}
	}
	if minuteAt {
		return " past hours " + joinList(itemTexts(items, hh))
	}
	return ", during hours " + joinList(itemTexts(items, hh))
}

func describeDays(domText, dowText string) string {
	domStar := strings.HasPrefix(domText, "*")
	dowStar := strings.HasPrefix(dowText, "*")
	dom, dow := "", ""
	if !isStar(readItems(domText, fieldDOM)) {
		dom = describeDOM(domText)
	}
	if !isStar(readItems(dowText, fieldDOW)) {
		dow = describeDOW(dowText)
	}
	switch {
	case dom != "" && dow != "" && !domStar && !dowStar:
		return dom + " or " + dow
	case dom != "" && dow != "":
		return dom + ", " + onlyOn(dow)
	}
	return dom + onlyOn(dow)
}

// onlyOn reads "on Monday" as "only on Monday" where no OR follows.
func onlyOn(dow string) string {
	if strings.HasPrefix(dow, "on ") {
		return "only " + dow
	}
	return dow
}

func describeDOM(text string) string {
	items := readItems(text, fieldDOM)
	if len(items) == 1 && items[0].form == formStar {
		return "every " + ordinal(items[0].step) + " day of the month"
	}
	days := itemTexts(items, strconv.Itoa)
	if len(days) == 1 && !strings.Contains(days[0], " ") {
		return "on day " + days[0] + " of the month"
	}
	return "on days " + joinList(days) + " of the month"
}

func describeDOW(text string) string {
	day := func(v int) string { return time.Weekday(v % 7).String() }
	items := readItems(text, fieldDOW)
	switch {
	case len(items) == 1 && items[0].form == formStar:
		return "every " + ordinal(items[0].step) + " day of the week"
	case len(items) == 1 && items[0].form == formRange && items[0].step == 1:
		return day(items[0].lo) + " through " + day(items[0].hi)
	}
	return "on " + joinList(itemTexts(items, day))
}

func describeMonths(text string) string {
	items := readItems(text, fieldMonth)
	if isStar(items) {
		return ""
	}
	month := func(v int) string { return time.Month(v).String() }
	switch {
	case len(items) == 1 && items[0].form == formStar:
		return "every " + plural(items[0].step, "month")
	case len(items) == 1 && items[0].form == formRange && items[0].step == 1:
		return month(items[0].lo) + " through " + month(items[0].hi)
	}
	return "only in " + joinList(itemTexts(items, month))
}

// joinList writes "a", "a and b", "a, b and c".
func joinList(xs []string) string {
	switch len(xs) {
	case 0:
		return ""
	case 1:
		return xs[0]
	}
	return strings.Join(xs[:len(xs)-1], ", ") + " and " + xs[len(xs)-1]
}

func plural(n int, unit string) string {
	if n == 1 {
		return "1 " + unit
	}
	return strconv.Itoa(n) + " " + unit + "s"
}

// ordinal writes 2 as "2nd", 3 as "3rd", 11 as "11th".
func ordinal(n int) string {
	suffix := "th"
	if n%100 < 11 || n%100 > 13 {
		switch n % 10 {
		case 1:
			suffix = "st"
		case 2:
			suffix = "nd"
		case 3:
			suffix = "rd"
		}
	}
	return strconv.Itoa(n) + suffix
}
