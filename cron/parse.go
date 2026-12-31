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

var (
	monthNames = map[string]int{"JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6, "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12}
	dowNames   = map[string]int{"SUN": 0, "MON": 1, "TUE": 2, "WED": 3, "THU": 4, "FRI": 5, "SAT": 6}

	// Day-of-week allows 7 so "MON-SUN" and "5-7" work; 7 is folded onto 0.
	fields = [5]field{
		{name: "minute", min: 0, max: 59},
		{name: "hour", min: 0, max: 23},
		{name: "day-of-month", min: 1, max: 31},
		{name: "month", min: 1, max: 12, names: monthNames},
		{name: "day-of-week", min: 0, max: 7, names: dowNames},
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

// Parse parses a five-field cron expression, a macro, or "@every
// <duration>". Every error is a *ParseError naming the bad field.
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
	s.minute, s.hour, s.dom, s.month = bits[0], bits[1], bits[2], bits[3]
	// Fold Sunday-as-7 onto 0 so matching only checks bits 0-6.
	s.dow = bits[4] | bits[4]>>7&1
	s.dow &^= 1 << 7
	s.domStar = strings.HasPrefix(parts[2], "*")
	s.dowStar = strings.HasPrefix(parts[4], "*")
	return s, nil
}

// parseField returns the bitset of values the field matches.
func parseField(text string, f field) (uint64, *ParseError) {
	fail := func(value, reason string) *ParseError {
		return &ParseError{Field: f.name, Value: value, Reason: reason}
	}
	var bits uint64
	for _, item := range strings.Split(text, ",") {
		if item == "" {
			return 0, fail(text, "empty list item")
		}
		rng, stepText, hasStep := strings.Cut(item, "/")
		step := 1
		if hasStep {
			n, err := strconv.Atoi(stepText)
			if err != nil || n < 1 {
				return 0, fail(item, "step must be a positive integer")
			}
			step = n
		}
		var lo, hi int
		switch {
		case rng == "*":
			lo, hi = f.min, f.max
			if f.max == 7 { // day-of-week: "*" is 0-6, 7 would duplicate Sunday
				hi = 6
			}
		case strings.Contains(rng, "-"):
			a, b, _ := strings.Cut(rng, "-")
			var err error
			if lo, err = parseValue(a, f); err != nil {
				return 0, fail(item, err.Error())
			}
			if hi, err = parseValue(b, f); err != nil {
				return 0, fail(item, err.Error())
			}
			if lo > hi {
				return 0, fail(item, fmt.Sprintf("range start %d is after end %d", lo, hi))
			}
		default:
			v, err := parseValue(rng, f)
			if err != nil {
				return 0, fail(item, err.Error())
			}
			lo, hi = v, v
			if hasStep { // "5/20" means 5-max/20
				hi = f.max
			}
		}
		for v := lo; v <= hi; v += step {
			bits |= 1 << uint(v)
		}
	}
	return bits, nil
}

func parseValue(text string, f field) (int, error) {
	if v, ok := f.names[strings.ToUpper(text)]; ok {
		return v, nil
	}
	v, err := strconv.Atoi(text)
	if err != nil {
		return 0, errors.New("not a number or a known name")
	}
	if v < f.min || v > f.max {
		return 0, fmt.Errorf("value %d out of range %d-%d", v, f.min, f.max)
	}
	return v, nil
}
