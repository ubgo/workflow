package main

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

// scenario is one benchmark: the columns of its table and the function that
// runs it once. A run creates its storage and removes it when it ends, pass
// or fail.
type scenario struct {
	cols []string // after "scenario" and "system"
	run  runFunc
	// noRiver says what River lacks that the scenario measures, "" when
	// River is measured too. On River the row then reads n/a.
	noRiver string
}

// result is what one run of a scenario prints: its rows, and notes printed
// under the table (a query plan). A run that found a fault returns its rows
// beside the error, so the numbers behind the fault are seen.
type result struct {
	rows  [][]cell
	notes []string
}

// one is a result of one row.
func one(cells ...cell) result { return result{rows: [][]cell{cells}} }

// cell is one value of a row: a label or size, the same in every repeat, or
// a measured number.
type cell struct {
	text string
	num  bool
	v    float64
	f    func(float64) string
}

func txt(s string) cell               { return cell{text: s} }
func count[T ~int | ~int64](n T) cell { return cell{text: strconv.FormatInt(int64(n), 10)} }

// num is a measured number printed with digits decimals and a unit.
func num(v float64, digits int, unit string) cell {
	return cell{num: true, v: v, f: func(v float64) string { return strconv.FormatFloat(v, 'f', digits, 64) + unit }}
}

// dur is a measured duration in milliseconds.
func dur(d time.Duration) cell { return num(float64(d)/float64(time.Millisecond), 2, " ms") }

// micros is a measured duration in microseconds.
func micros(d time.Duration) cell { return num(float64(d)/float64(time.Microsecond), 1, " µs") }

// secs is a measured duration in seconds.
func secs(d time.Duration) cell { return num(d.Seconds(), 1, " s") }

// na is a value this system or engine does not have.
func na() cell { return txt("n/a") }

func (c cell) String() string {
	if c.num {
		return c.f(c.v)
	}
	return c.text
}

// merge is one cell of several repeats: a label once, a number as its median
// and range.
func merge(cs []cell) string {
	var said []string
	nums := true
	for _, c := range cs {
		nums = nums && c.num
		if s := c.String(); !slices.Contains(said, s) {
			said = append(said, s)
		}
	}
	if len(said) == 1 {
		return said[0]
	}
	if !nums {
		return strings.Join(said, "; ")
	}
	vs := make([]float64, len(cs))
	for i, c := range cs {
		vs[i] = c.v
	}
	slices.Sort(vs)
	mid := vs[len(vs)/2]
	if len(vs)%2 == 0 {
		mid = (vs[len(vs)/2-1] + mid) / 2
	}
	return cs[0].f(mid) + " (" + cs[0].f(vs[0]) + " to " + cs[0].f(vs[len(vs)-1]) + ")"
}

// header prints the scenario's table head.
func (r *report) header(s scenario) {
	r.printf("| scenario | system | %s |\n|---|---|%s\n", strings.Join(s.cols, " | "), strings.Repeat("---:|", len(s.cols)))
}

// table prints the rows of the repeats of one run, merged, then the first
// repeat's notes.
func (r *report) table(name, system string, runs []result) {
	if len(runs) == 0 {
		return
	}
	for i := range runs[0].rows {
		var line []string
		for j := range runs[0].rows[i] {
			var cs []cell
			for _, res := range runs {
				if i < len(res.rows) { // a repeat that failed may have fewer rows
					cs = append(cs, res.rows[i][j])
				}
			}
			line = append(line, merge(cs))
		}
		r.printf("| %s | %s | %s |\n", name, system, strings.Join(line, " | "))
	}
	for _, n := range runs[0].notes {
		r.printf("\n%s\n\n", n)
	}
}
