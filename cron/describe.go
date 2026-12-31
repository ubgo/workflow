package cron

import (
	"fmt"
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

// citem is one list item of a field, as parseField reads it.
type citem struct {
	star   bool
	lo, hi int
	step   int  // 1 without a step
	ranged bool // "a-b" or "a/n" (a through the field's max)
}

func (it citem) single() bool { return !it.star && !it.ranged }

// readItems splits an already validated field into items.
func readItems(text string, f field) []citem {
	var out []citem
	for _, item := range strings.Split(text, ",") {
		rng, stepText, hasStep := strings.Cut(item, "/")
		it := citem{step: 1}
		if hasStep {
			it.step, _ = strconv.Atoi(stepText)
		}
		switch {
		case rng == "*":
			it.star = true
			it.lo, it.hi = f.min, f.max
		case strings.Contains(rng, "-"):
			a, b, _ := strings.Cut(rng, "-")
			it.lo, _ = parseValue(a, f)
			it.hi, _ = parseValue(b, f)
			it.ranged = true
		default:
			it.lo, _ = parseValue(rng, f)
			it.hi = it.lo
			if hasStep {
				it.hi, it.ranged = f.max, true
			}
		}
		if f.max == 7 && it.single() { // day-of-week: Sunday-as-7 is 0
			it.lo %= 7
			it.hi = it.lo
		}
		out = append(out, it)
	}
	return out
}

// singles returns the values when every item is a plain value.
func singles(items []citem) ([]int, bool) {
	var out []int
	for _, it := range items {
		if !it.single() {
			return nil, false
		}
		out = append(out, it.lo)
	}
	return out, true
}

func isStar(items []citem) bool { return len(items) == 1 && items[0].star && items[0].step == 1 }

func describeFields(parts []string) string {
	minute := readItems(parts[0], fields[0])
	hour := readItems(parts[1], fields[1])
	out := describeTime(minute, hour)
	if day := describeDays(parts[2], parts[4]); day != "" {
		out += ", " + day
	}
	if month := describeMonths(parts[3]); month != "" {
		out += ", " + month
	}
	r := []rune(out)
	r[0] = unicode.ToUpper(r[0])
	return string(r)
}

// maxTimes is how many clock times "At 09:00, 12:00 and 17:00" lists
// before the description switches to field phrases.
const maxTimes = 8

func describeTime(minute, hour []citem) string {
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
		case len(hour) == 1 && hour[0].star:
			return "every " + plural(hour[0].step, "hour")
		}
	}
	phrase := unitPhrase(minute, "minute", strconv.Itoa)
	return phrase + hourQualifier(hour, strings.HasPrefix(phrase, "at "))
}

// unitPhrase describes a minute field.
func unitPhrase(items []citem, unit string, name func(int) string) string {
	if vals, ok := singles(items); ok {
		names := make([]string, len(vals))
		for i, v := range vals {
			names[i] = name(v)
		}
		if len(vals) == 1 {
			return "at " + unit + " " + names[0]
		}
		return "at " + unit + "s " + joinList(names)
	}
	if len(items) == 1 {
		it := items[0]
		switch {
		case it.star && it.step == 1:
			return "every " + unit
		case it.star:
			return "every " + plural(it.step, unit)
		case it.step == 1:
			return "every " + unit + " from " + name(it.lo) + " through " + name(it.hi)
		default:
			return "every " + plural(it.step, unit) + " from " + unit + " " + name(it.lo) + " through " + name(it.hi)
		}
	}
	return "at " + unit + "s " + joinList(itemTexts(items, name))
}

// itemTexts writes each item of a mixed list.
func itemTexts(items []citem, name func(int) string) []string {
	out := make([]string, len(items))
	for i, it := range items {
		switch {
		case it.star && it.step == 1:
			out[i] = "every value"
		case it.star:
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

func hourQualifier(items []citem, minuteAt bool) string {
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
		case it.star && minuteAt:
			return ", every " + plural(it.step, "hour")
		case it.star:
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
	if domText != "*" {
		dom = describeDOM(domText)
	}
	if dowText != "*" {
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
	items := readItems(text, fields[2])
	if len(items) == 1 && items[0].star {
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
	items := readItems(text, fields[4])
	switch {
	case len(items) == 1 && items[0].star:
		return "every " + ordinal(items[0].step) + " day of the week"
	case len(items) == 1 && items[0].ranged && items[0].step == 1:
		return day(items[0].lo) + " through " + day(items[0].hi)
	}
	return "on " + joinList(itemTexts(items, day))
}

func describeMonths(text string) string {
	if text == "*" {
		return ""
	}
	items := readItems(text, fields[3])
	month := func(v int) string { return time.Month(v).String() }
	switch {
	case len(items) == 1 && items[0].star:
		return "every " + plural(items[0].step, "month")
	case len(items) == 1 && items[0].ranged && items[0].step == 1:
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
