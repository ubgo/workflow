package shares_test

import (
	"fmt"
	"testing"

	"github.com/ubgo/workflow/internal/shares"
)

// The shares 1/n to n/n have each row once, and together all.
func TestSharesHaveEachRowOnce(t *testing.T) {
	for _, of := range []int{1, 2, 7} {
		had := map[int]int{}
		for i := range of {
			s, err := shares.Parse(fmt.Sprintf("%d/%d", i+1, of))
			if err != nil {
				t.Fatal(err)
			}
			for row := range 100 {
				if s.Has(row) {
					had[row]++
				}
			}
		}
		for row := range 100 {
			if had[row] != 1 {
				t.Errorf("%d shares have row %d %d times", of, row, had[row])
			}
		}
	}
	if s, err := shares.Parse(""); err != nil || !s.Has(0) || !s.Has(1) {
		t.Errorf("without a share: %v, %v; want all rows", s, err)
	}
	for _, bad := range []string{"0/7", "8/7", "7", "a/7", "1/b", "/"} {
		if _, err := shares.Parse(bad); err == nil {
			t.Errorf("WF_PART=%s is taken for a share", bad)
		}
	}
}
