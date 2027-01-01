package hostkit

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ubgo/workflow/journal"
)

// The longest texts of an app that a run is searched by. Every backend keeps them in
// an index, and an index of Postgres holds no more than about 2,700 bytes in one row.
const (
	maxLabelName  = 128
	maxLabelValue = 1000
	maxQueue      = 128
	maxFlow       = 128 // as in the root package, which checks the names it is given (validID)
	maxNode       = 128
)

// CheckLabels refuses labels that some backend could not keep.
func CheckLabels(m map[string]string) error {
	for _, name := range slices.Sorted(maps.Keys(m)) { // the same answer each time
		v := m[name]
		if err := checkText("a label's name", name, maxLabelName); err != nil {
			return err
		}
		if err := checkText(fmt.Sprintf("the value of label %q", name), v, maxLabelValue); err != nil {
			return err
		}
	}
	return nil
}

// CheckQueue refuses the name of a queue that some backend could not keep.
func CheckQueue(name string) error { return checkText("a queue's name", name, maxQueue) }

// CheckPriority refuses the lowest int. A backend may order by the negated number, and
// that one number has none: it would go first instead of last.
func CheckPriority(p int) error {
	if p == math.MinInt {
		return fmt.Errorf("%w: a priority of math.MinInt: the lowest is math.MinInt+1", journal.ErrMisuse)
	}
	return nil
}

// CheckStartTime refuses a time of start that no store could keep: a saved run is JSON,
// and that has years of four digits. Such a time is mostly meant as "never", and a run
// that starts on another day instead would be worse than an error.
func CheckStartTime(t time.Time) error {
	if y := t.UTC().Year(); y < 0 || y > 9999 {
		return fmt.Errorf("%w: a start in the year %d: it may be from the year 0 to the end of 9999 (UTC)", journal.ErrMisuse, y)
	}
	return nil
}

// CheckFlow refuses the name of a flow that some backend could not look for.
func CheckFlow(name string) error { return checkText("a flow's name", name, maxFlow) }

// CheckNode refuses the name of a worker that some backend could not keep.
func CheckNode(name string) error { return checkText("a worker's name", name, maxNode) }

// CheckText refuses a text of any length that Postgres could not keep.
func CheckText(what, s string) error { return checkText(what, s, len(s)) }

// CheckName is CheckText for a name that is saved and compared later, which cannot be
// empty either.
func CheckName(what, s string) error {
	if s == "" {
		return fmt.Errorf("%w: %s is empty", journal.ErrMisuse, what)
	}
	return CheckText(what, s)
}

// CheckCodec refuses a codec whose names would come back from a store as another text:
// nobody could read what it wrote. The id of a hash key may be empty: a run saves it behind
// a word of its own.
func CheckCodec(c journal.Codec) error {
	if err := CheckName("the name of the codec", c.Name()); err != nil {
		return err
	}
	if k, ok := c.(journal.KeyHasher); ok {
		return CheckText("the id of the codec's hash key", k.KeyHashID())
	}
	return nil
}

func checkText(what, s string, most int) error {
	switch {
	case len(s) > most:
		return fmt.Errorf("%w: %s, %.20q..., is %d bytes, the limit is %d", journal.ErrMisuse, what, s, len(s), most)
	case !utf8.ValidString(s):
		return fmt.Errorf("%w: %s, %.20q, is not UTF-8", journal.ErrMisuse, what, s)
	case strings.IndexByte(s, 0) >= 0:
		return fmt.Errorf("%w: %s, %.20q, has a zero byte, which Postgres does not keep", journal.ErrMisuse, what, s)
	}
	return nil
}
