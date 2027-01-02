package cron

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// minEvery is the shortest "@every" interval. Fire times are computed at
// one-second resolution, and a sub-second interval would turn a scheduler
// loop into a busy loop.
const minEvery = time.Second

// ParseError reports an invalid expression and names the offending field,
// so a typo fails loudly at registration instead of silently at run time.
type ParseError struct {
	Expr   string // the full expression as given
	Field  string // "minute", "hour", "day-of-month", "month", "day-of-week", "macro" or "expression"
	Value  string // the offending text within the field
	Reason string // what is wrong with it
}

// Error implements error.
func (e *ParseError) Error() string {
	if e.Value == "" {
		return fmt.Sprintf("cron: invalid %s in %q: %s", e.Field, e.Expr, e.Reason)
	}
	return fmt.Sprintf("cron: invalid %s %q in %q: %s", e.Field, e.Value, e.Expr, e.Reason)
}

// field describes one of the five positional fields.
type field struct {
	name     string
	min, max int
	names    map[string]int // accepted symbolic names, upper case
}

// The positions of the five fields in an expression.
const (
	fieldMinute = iota
	fieldHour
	fieldDOM
	fieldMonth
	fieldDOW
)

// sundayAs7 is the other number of Sunday, and so the highest of its field.
const sundayAs7 = 7

var (
	monthNames = map[string]int{"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6, "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12}
	dowNames   = map[string]int{"SUN": 0, "MON": 1, "TUE": 2, "WED": 3, "THU": 4, "FRI": 5, "SAT": 6}

	// Day-of-week allows 7 so "MON-SUN" and "5-7" work; 7 is folded onto 0.
	fields = [5]field{
		fieldMinute: {name: "minute", min: 0, max: 59},
		fieldHour:   {name: "hour", min: 0, max: 23},
		fieldDOM:    {name: "day-of-month", min: 1, max: 31},
		fieldMonth:  {name: "month", min: 1, max: 12, names: monthNames},
		fieldDOW:    {name: "day-of-week", min: 0, max: sundayAs7, names: dowNames},
	}

	macros = map[string]string{
		"@yearly":   "0 0 1 1 *",
		"@annually": "0 0 1 1 *",
		"@monthly":  "0 0 1 * *",
		"@weekly":   "0 0 * * 0",
		"@daily":    "0 0 * * *",
		"@midnight": "0 0 * * *",
		"@hourly":   "0 * * * *",
	}
)

const everyPrefix = "@every"

// Parse parses a five-field cron expression, a macro, or "@every <duration>", which counts from
// 1970 in UTC (see the package doc). Every error is a *ParseError naming the bad field.
func Parse(expr string) (Schedule, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return nil, &ParseError{Expr: expr, Field: "expression", Reason: "empty expression"}
	}
	if strings.HasPrefix(trimmed, "@") {
		return parseMacro(expr, trimmed)
	}
	return parseFields(expr, trimmed, trimmed)
}

func parseMacro(expr, trimmed string) (Schedule, error) {
	parts := strings.Fields(trimmed)
	name := strings.ToLower(parts[0])
	if name == everyPrefix {
		if len(parts) != 2 {
			return nil, &ParseError{Expr: expr, Field: "macro", Value: trimmed, Reason: "want \"@every <duration>\", e.g. \"@every 90s\""}
		}
		d, err := time.ParseDuration(parts[1])
		if err != nil {
			return nil, &ParseError{Expr: expr, Field: "macro", Value: parts[1], Reason: err.Error()}
		}
		if d < minEvery || d%time.Second != 0 {
			return nil, &ParseError{Expr: expr, Field: "macro", Value: parts[1], Reason: "interval must be a whole number of seconds, at least 1s"}
		}
		return &every{expr: trimmed, step: int64(d / time.Second)}, nil
	}
	std, ok := macros[name]
	if !ok || len(parts) != 1 {
		return nil, &ParseError{Expr: expr, Field: "macro", Value: parts[0], Reason: "unknown macro"}
	}
	return parseFields(expr, trimmed, std)
}

func parseFields(expr, trimmed, std string) (Schedule, error) {
	parts := strings.Fields(std)
	if len(parts) != len(fields) {
		return nil, &ParseError{Expr: expr, Field: "expression", Reason: fmt.Sprintf("want 5 fields (minute hour day-of-month month day-of-week), got %d", len(parts))}
	}
	s := &spec{expr: trimmed}
	var bits [5]uint64
	for i, f := range fields {
		b, err := parseField(parts[i], f)
		if err != nil {
			err.Expr = expr
			return nil, err
		}
		bits[i] = b
	}
	s.minute, s.hour, s.dom, s.month = bits[fieldMinute], bits[fieldHour], bits[fieldDOM], bits[fieldMonth]
	// Fold Sunday-as-7 onto 0 so matching only checks bits 0-6.
	s.dow = bits[fieldDOW] | bits[fieldDOW]>>sundayAs7&1
	s.dow &^= 1 << sundayAs7
	s.domStar = strings.HasPrefix(parts[fieldDOM], "*")
	s.dowStar = strings.HasPrefix(parts[fieldDOW], "*")
	return s, nil
}

// parseField returns the bitset of values the field matches.
func parseField(text string, f field) (uint64, *ParseError) {
	items, err := parseItems(text, f)
	if err != nil {
		return 0, err
	}
	var bits uint64
	for _, it := range items {
		for v := it.lo; ; v += it.step {
			bits |= 1 << uint(v)
			if it.step > it.hi-v { // asked before the sum, which a huge step would wrap
				break
			}
		}
	}
	return bits, nil
}

// item is one part of a field's comma list: the values lo to hi, step apart.
type item struct {
	lo, hi, step int
	form         itemForm
}

// itemForm is how an item was written. The fire times do not depend on it;
// Describe does.
type itemForm int

const (
	formValue itemForm = iota // "5"
	formStar                  // "*" or "*/15"
	formRange                 // "1-10", "1-10/2", or "5/20": 5 to the highest value
)

// parseItems reads the comma list of a field.
func parseItems(text string, f field) ([]item, *ParseError) {
	var items []item
	for _, part := range strings.Split(text, ",") {
		if part == "" {
			return nil, &ParseError{Field: f.name, Value: text, Reason: "empty list item"}
		}
		it, err := parseItem(part, f)
		if err != nil {
			return nil, &ParseError{Field: f.name, Value: part, Reason: err.Error()}
		}
		items = append(items, it)
	}
	return items, nil
}

func parseItem(text string, f field) (item, error) {
	it := item{step: 1}
	rng, stepText, hasStep := strings.Cut(text, "/")
	if hasStep {
		n, err := parseNumber(stepText)
		if err != nil || n < 1 {
			return item{}, errors.New("step must be a positive integer")
		}
		it.step = n
	}
	if rng == "*" {
		it.form, it.lo, it.hi = formStar, f.min, f.max
		if f.max == sundayAs7 { // "*" is 0-6: 7 would be Sunday again
			it.hi = 6
		}
		return it, nil
	}
	from, to, isRange := strings.Cut(rng, "-")
	var err error
	if it.lo, err = parseValue(from, f); err != nil {
		return item{}, err
	}
	switch {
	case isRange:
		it.form = formRange
		if it.hi, err = parseValue(to, f); err != nil {
			return item{}, err
		}
		if it.lo > it.hi {
			return item{}, fmt.Errorf("range start %d is after end %d", it.lo, it.hi)
		}
	case hasStep:
		it.form, it.hi = formRange, f.max
	default:
		it.hi = it.lo
	}
	return it, nil
}

func parseValue(text string, f field) (int, error) {
	if v, ok := f.names[strings.ToUpper(text)]; ok {
		return v, nil
	}
	v, err := parseNumber(text)
	if err != nil {
		return 0, errors.New("not a number or a known name")
	}
	if v < f.min || v > f.max {
		return 0, fmt.Errorf("value %d out of range %d-%d", v, f.min, f.max)
	}
	return v, nil
}

// parseNumber reads a number of digits only: a sign, which strconv.Atoi takes,
// is an error.
func parseNumber(text string) (int, error) {
	if !allDigits(text) {
		return 0, errors.New("not a number")
	}
	return strconv.Atoi(text)
}
