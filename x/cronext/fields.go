package cronext

import (
	"slices"
	"strings"

	"github.com/ubgo/workflow/cron"
)

// Fields is a parsed expression as the values each field matches, for code
// that writes the schedule in another scheduler's format (a Kubernetes
// CronJob, a systemd timer). Translating the values instead of the text
// is what keeps such a writer honest: names, macros, steps and Sunday as 7
// are already resolved, and the day rule is stated, not re-derived from
// the text.
//
// Every list is ascending with no duplicates.
type Fields struct {
	// Second lists seconds 0-59; a five-field expression fires at second 0.
	Second []int
	// Minute lists minutes 0-59.
	Minute []int
	// Hour lists hours 0-23.
	Hour []int
	// DayOfMonth lists days 1-31.
	DayOfMonth []int
	// Month lists months 1-12.
	Month []int
	// DayOfWeek lists weekdays 0-6, Sunday 0.
	DayOfWeek []int
	// Year lists the matching years for a ParseYear expression; nil means
	// every year with no end.
	Year []int
	// DayOr is the day rule: true when both day fields were restricted
	// (neither started with "*"), so a day matches when EITHER matches
	// (the Vixie rule); false when both must match.
	DayOr bool
}

// macros are the ones cron.Parse reads that stand for five fields.
var macros = map[string]string{
	"@yearly": "0 0 1 1 *", "@annually": "0 0 1 1 *", "@monthly": "0 0 1 * *", "@weekly": "0 0 * * 0",
	"@daily": "0 0 * * *", "@midnight": "0 0 * * *", "@hourly": "0 * * * *",
}

// FieldsOf returns the fields of a schedule from cron.Parse, ParseSeconds or
// ParseYear, a macro included. It reports false for an "@every" interval, which
// has none, for one from ParseExtended with a special day item, and for a
// schedule of another parser, unless that one has a method Fields() Fields.
func FieldsOf(s cron.Schedule) (Fields, bool) {
	switch v := s.(type) {
	case interface{ Fields() Fields }:
		return v.Fields(), true
	case *secSpec:
		f, ok := FieldsOf(v.minutes)
		f.Second = slices.Clone(v.seconds)
		return f, ok
	case *yearSpec:
		f, ok := FieldsOf(v.inner)
		f.Year = slices.Clone(v.years)
		return f, ok
	}
	text := s.String()
	if std, ok := macros[strings.ToLower(text)]; ok {
		text = std
	}
	parts := strings.Fields(text)
	if len(parts) != len(standard) {
		return Fields{}, false
	}
	var vals [5][]int
	for i, f := range standard {
		v, err := f.values(parts[i])
		if err != nil {
			return Fields{}, false
		}
		vals[i] = v
	}
	if days := vals[4]; days[len(days)-1] == 7 { // Sunday is 0
		vals[4] = slices.Compact(append([]int{0}, days[:len(days)-1]...))
	}
	return Fields{
		Second: []int{0}, Minute: vals[0], Hour: vals[1], DayOfMonth: vals[2], Month: vals[3], DayOfWeek: vals[4],
		DayOr: !strings.HasPrefix(parts[2], "*") && !strings.HasPrefix(parts[4], "*"),
	}, true
}
