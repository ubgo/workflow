package backend_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow/cron"
	_ "github.com/ubgo/workflow/cron/tzdata"
	"github.com/ubgo/workflow/engine/backend"
)

// A saved zone reads back with the same offset in winter and in summer.
func TestAZoneKeepsItsOffsets(t *testing.T) {
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	for what, loc := range map[string]*time.Location{
		"no zone":                              nil,
		"UTC":                                  time.UTC,
		"one of the database":                  berlin,
		"a fixed one named as one with summer": time.FixedZone("CET", 3600),
		"a fixed one of no known name":         time.FixedZone("east", 5*3600+1800),
		"a fixed one without a name":           time.FixedZone("", -1800),
		"a fixed one that is UTC":              time.FixedZone("Z", 0),
	} {
		got, err := backend.ZoneOf(loc).Location()
		if err != nil {
			t.Errorf("%s: %v", what, err)
			continue
		}
		if got == nil {
			got = time.UTC
		}
		if loc == nil {
			loc = time.UTC
		}
		if got.String() != loc.String() {
			t.Errorf("%s: named %q, want %q", what, got, loc)
		}
		for _, month := range []time.Month{time.January, time.July} {
			at := time.Date(2027, month, 1, 0, 0, 0, 0, time.UTC)
			_, g := at.In(got).Zone()
			if _, w := at.In(loc).Zone(); g != w {
				t.Errorf("%s: %d seconds east in %s, want %d", what, g, month, w)
			}
		}
	}
}

// A name this process does not know is an error, never another zone.
func TestAnUnknownZoneIsAnError(t *testing.T) {
	if loc, err := (backend.Zone{Name: "Mars/Olympus", Offset: 3600}).Location(); !errors.Is(err, cron.ErrZone) {
		t.Errorf("%v, %v; want ErrZone", loc, err)
	}
}
