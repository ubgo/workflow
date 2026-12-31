// Package semver is the little of version numbers the repository's checks
// need: vMAJOR.MINOR.PATCH, read and compared. A pre-release (v0.3.0-rc.1) is
// not a version here: no app is told to use one, so nothing is compared with
// it.
package semver

import (
	"cmp"
	"fmt"
	"strconv"
	"strings"
)

// Version is a released version.
type Version struct{ Major, Minor, Patch int }

// Parse reads "v1.2.3".
func Parse(s string) (Version, bool) {
	rest, ok := strings.CutPrefix(s, "v")
	parts := strings.Split(rest, ".")
	if !ok || len(parts) != 3 {
		return Version{}, false
	}
	var n [3]int
	for i, p := range parts {
		v, err := strconv.ParseUint(p, 10, 31)
		if err != nil || strconv.FormatUint(v, 10) != p {
			return Version{}, false
		}
		n[i] = int(v)
	}
	return Version{n[0], n[1], n[2]}, true
}

// String is "v1.2.3".
func (v Version) String() string { return fmt.Sprintf("v%d.%d.%d", v.Major, v.Minor, v.Patch) }

// Compare is negative when v is older than w.
func (v Version) Compare(w Version) int {
	return cmp.Or(cmp.Compare(v.Major, w.Major), cmp.Compare(v.Minor, w.Minor), cmp.Compare(v.Patch, w.Patch))
}

// MayBreak reports whether a release of v after last may remove API or
// change a schema: before v1 the minor version rises, from v1 on the major.
func (v Version) MayBreak(last Version) bool {
	return v.Major > last.Major || last.Major == 0 && v.Major == 0 && v.Minor > last.Minor
}
