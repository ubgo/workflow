// Package shares cuts the long tables of the tests into shares, which several machines play
// side by side: WF_PART=2/7 is the second of seven.
package shares

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Share is one of several that together hold every row of a table once.
type Share struct {
	First int // the first row that it has, from 0
	Of    int // how many shares there are; it has every one so many rows after First
}

// Has reports whether row i, from 0, is of the share.
func (s Share) Has(i int) bool { return i%s.Of == s.First }

// Env reads WF_PART. Without it one share has every row.
func Env() (Share, error) { return Parse(os.Getenv("WF_PART")) }

// Parse reads a share as WF_PART has it.
func Parse(part string) (Share, error) {
	if part == "" {
		return Share{0, 1}, nil
	}
	a, b, _ := strings.Cut(part, "/")
	first, ferr := strconv.Atoi(a)
	of, oerr := strconv.Atoi(b)
	if ferr != nil || oerr != nil || first < 1 || first > of {
		return Share{}, fmt.Errorf("WF_PART is %q, not a share like 2/7", part)
	}
	return Share{first - 1, of}, nil
}
