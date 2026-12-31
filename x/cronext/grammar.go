package cronext

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/workflow/cron"
)

// Parser turns an expression into a schedule: cron.Parse is one, and so are the
// parsers here.
type Parser func(expr string) (cron.Schedule, error)

// field is one positional field of an expression.
type field struct {
	name     string
	min, max int
	names    []string // symbolic names, upper case; the first one is min
}

var (
	second = field{name: "second", max: 59}
	year   = field{name: "year", min: MinYear, max: MaxYear}

	// standard are the five fields cron.Parse reads. Day-of-week takes 7 for
	// Sunday too.
	standard = [5]field{
		{name: "minute", max: 59},
		{name: "hour", max: 23},
		{name: "day-of-month", min: 1, max: 31},
		{name: "month", min: 1, max: 12, names: []string{"JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"}},
		{name: "day-of-week", max: 7, names: []string{"SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"}},
	}
)

// value reads one value of the field, a number or a name.
func (f field) value(text string) (int, error) {
	if i := slices.Index(f.names, strings.ToUpper(text)); i >= 0 {
		return f.min + i, nil
	}
	v, err := number(text)
	if err != nil {
		return 0, errors.New("not a number or a known name")
	}
	if v < f.min || v > f.max {
		return 0, fmt.Errorf("value %d out of range %d-%d", v, f.min, f.max)
	}
	return v, nil
}

// values reads a whole field, a list of "*", values and ranges with an optional
// step, and returns what it matches in ascending order.
func (f field) values(text string) ([]int, *cron.ParseError) {
	var out []int
	for item := range strings.SplitSeq(text, ",") {
		if item == "" {
			return nil, f.fail(text, "empty list item")
		}
		lo, hi, step, err := f.item(item)
		if err != nil {
			return nil, f.fail(item, err.Error())
		}
		for v := lo; v <= hi; v += step {
			out = append(out, v)
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// item reads one item of a list as a range and a step.
func (f field) item(text string) (lo, hi, step int, err error) {
	span, by, hasStep := strings.Cut(text, "/")
	step = 1
	if hasStep {
		if step, err = number(by); err != nil || step < 1 {
			return 0, 0, 0, errors.New("step must be a positive integer")
		}
	}
	from, to, isRange := strings.Cut(span, "-")
	switch {
	case span == "*":
		return f.min, f.max, step, nil
	case isRange:
		if lo, err = f.value(from); err == nil {
			hi, err = f.value(to)
		}
		if err == nil && lo > hi {
			err = fmt.Errorf("range start %d is after end %d", lo, hi)
		}
		return lo, hi, step, err
	}
	lo, err = f.value(span)
	if hi = lo; hasStep { // "5/20" is 5 to the last one, every 20
		hi = f.max
	}
	return lo, hi, step, err
}

func (f field) fail(value, reason string) *cron.ParseError {
	return &cron.ParseError{Field: f.name, Value: value, Reason: reason}
}

// about names expr, what the caller wrote, in an error about a part of it.
func about(expr string, err error) error {
	var pe *cron.ParseError
	if !errors.As(err, &pe) {
		return err
	}
	named := *pe
	named.Expr = expr
	return &named
}

// between lists the times of s in (from, to], at most limit of them.
func between(s cron.Schedule, from, to time.Time, loc *time.Location, limit int) []time.Time {
	var out []time.Time
	for t := s.Next(from, loc); len(out) < limit && !t.IsZero() && !t.After(to); t = s.Next(t, loc) {
		out = append(out, t)
	}
	return out
}

// number reads a number of digits only, as package cron does: a sign, which
// strconv.Atoi takes, is an error.
func number(text string) (int, error) {
	if strings.Trim(text, "0123456789") != "" {
		return 0, errors.New("not a number")
	}
	return strconv.Atoi(text)
}
