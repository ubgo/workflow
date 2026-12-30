package semver

import "testing"

func TestParse(t *testing.T) {
	if v, ok := Parse("v0.12.3"); !ok || v != (Version{0, 12, 3}) || v.String() != "v0.12.3" {
		t.Errorf("v0.12.3 = %v, %v", v, ok)
	}
	for _, bad := range []string{"", "0.1.2", "v0.1", "v0.1.2.x", "v0.3.0-rc.1", "v01.2.3", "v0.-1.2", "v0.+1.2"} {
		if v, ok := Parse(bad); ok {
			t.Errorf("Parse(%q) = %v, want no version", bad, v)
		}
	}
}

func TestOrderAndBreaks(t *testing.T) {
	for _, c := range []struct {
		last, next string
		older      bool
		breaks     bool
	}{
		{"v0.3.9", "v0.3.10", true, false},
		{"v0.3.9", "v0.4.0", true, true},
		{"v0.4.0", "v0.3.9", false, false},
		{"v0.9.0", "v1.0.0", true, true},
		{"v1.2.0", "v1.3.0", true, false},
		{"v1.2.0", "v2.0.0", true, true},
	} {
		last, _ := Parse(c.last)
		next, _ := Parse(c.next)
		if got := last.Compare(next) < 0; got != c.older {
			t.Errorf("%s older than %s = %v", c.last, c.next, got)
		}
		if got := next.MayBreak(last); got != c.breaks {
			t.Errorf("%s after %s may break = %v, want %v", c.next, c.last, got, c.breaks)
		}
	}
}
