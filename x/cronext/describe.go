package cronext

import (
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"github.com/ubgo/workflow/cron"
)

// Describe is cron.Describe for what ParseExtended reads: "0 0 L * *" is "At
// 00:00, on the last day of the month".
func Describe(expr string) (string, error) {
	if _, err := ParseExtended(expr); err != nil {
		return "", err
	}
	parts := strings.Fields(expr)
	if len(parts) != len(standard) { // a macro
		return cron.Describe(expr)
	}
	domPlain, dom, _ := splitDOM(parts[2])
	dowPlain, dow, _ := splitDOW(parts[4])
	if len(dom) == 0 && len(dow) == 0 {
		return cron.Describe(expr)
	}
	out, err := cron.Describe(parts[0] + " " + parts[1] + " * * *")
	if err != nil {
		return "", err
	}
	monthDays, weekDays := domPhrase(domPlain, dom), dowPhrase(dowPlain, dow)
	domStar, dowStar := len(dom) == 0 && strings.HasPrefix(parts[2], "*"), len(dow) == 0 && strings.HasPrefix(parts[4], "*")
	switch {
	case monthDays != "" && weekDays != "" && !domStar && !dowStar:
		out += ", " + monthDays + " or " + weekDays
	default:
		for _, days := range []string{monthDays, onlyOn(weekDays)} {
			if days != "" {
				out += ", " + days
			}
		}
	}
	if month := phraseOf("0 0 * " + parts[3] + " *"); month != "" {
		out += ", " + month
	}
	return out, nil
}

// midnight begins what cron.Describe says of an expression at 00:00.
const midnight = "At 00:00"

// phraseOf is what cron.Describe says of the days of an expression at 00:00; ""
// when it names none.
func phraseOf(expr string) string {
	text, _ := cron.Describe(expr)
	return strings.TrimPrefix(strings.TrimPrefix(text, midnight), ", ")
}

func domPhrase(plain string, special []domItem) string {
	var out []string
	if plain != "" && plain != "*" {
		out = append(out, phraseOf("0 0 "+plain+" * *"))
	}
	for _, it := range special {
		switch {
		case it.kind == domNearest:
			out = append(out, "on the weekday nearest day "+strconv.Itoa(it.n)+" of the month")
		case it.kind == domLastWeekday:
			out = append(out, "on the last weekday of the month")
		case it.n == 0:
			out = append(out, "on the last day of the month")
		case it.n == 1:
			out = append(out, "1 day before the last day of the month")
		default:
			out = append(out, strconv.Itoa(it.n)+" days before the last day of the month")
		}
	}
	return list(out)
}

func dowPhrase(plain string, special []dowItem) string {
	var out []string
	if plain != "" && plain != "*" {
		out = append(out, strings.TrimPrefix(phraseOf("0 0 * * "+plain), "only "))
	}
	for _, it := range special {
		which := [...]string{"last", "first", "second", "third", "fourth", "fifth"}[it.nth]
		out = append(out, "on the "+which+" "+it.day.String()+" of the month")
	}
	return list(out)
}

// onlyOn reads "on Monday" as "only on Monday", where no "or" follows.
func onlyOn(days string) string {
	if strings.HasPrefix(days, "on ") && !strings.HasPrefix(days, "on the ") {
		return "only " + days
	}
	return days
}

// list writes "a", "a and b", "a, b and c".
func list(xs []string) string {
	if len(xs) < 2 {
		return strings.Join(xs, "")
	}
	return strings.Join(xs[:len(xs)-1], ", ") + " and " + xs[len(xs)-1]
}

var (
	// clockTimes splits "At 09:00 and 17:00, Monday through Friday".
	clockTimes = regexp.MustCompile(`^At (\d\d:\d\d(?:(?:, | and )\d\d:\d\d)*)(.*)$`)
	clockTime  = regexp.MustCompile(`\d\d:\d\d`)
)

// DescribeSeconds is cron.Describe for what ParseSeconds reads: "*/10 * * * * *"
// is "Every 10 seconds", and "30 0 9 * * MON-FRI" is "At 09:00:30, Monday through
// Friday".
func DescribeSeconds(expr string) (string, error) {
	if _, err := ParseSeconds(expr); err != nil {
		return "", err
	}
	parts := strings.Fields(expr)
	if len(parts) != 6 { // a macro
		return cron.Describe(expr)
	}
	rest, err := cron.Describe(strings.Join(parts[1:], " "))
	if err != nil {
		return "", err
	}
	at, numErr := strconv.Atoi(parts[0])
	one := numErr == nil
	if one && at == 0 {
		return rest, nil
	}
	times := clockTimes.FindStringSubmatch(rest)
	if one && times != nil {
		second := ":" + strconv.Itoa(at/10) + strconv.Itoa(at%10)
		return "At " + clockTime.ReplaceAllString(times[1], "$0"+second) + times[2], nil
	}
	// A list of seconds reads as one of minutes does.
	seconds, err := cron.Describe(parts[0] + " * * * *")
	if err != nil {
		return "", err
	}
	seconds = strings.TrimSuffix(strings.ReplaceAll(seconds, "minute", "second"), " past every hour")
	switch {
	case times != nil:
		return seconds + ", during " + times[1] + times[2], nil
	case parts[1] == "*":
		return seconds + strings.TrimPrefix(rest, "Every minute"), nil
	}
	r := []rune(rest)
	r[0] = unicode.ToLower(r[0])
	return seconds + ", " + string(r), nil
}
