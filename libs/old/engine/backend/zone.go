package backend

import (
	"time"

	"github.com/ubgo/workflow/cron"
)

// Zone is the time zone of a schedule as a backend may save it. A *time.Location
// cannot be saved, and its name alone does not say which hours it means:
// time.FixedZone("CET", 3600) has no summer time, and the zone CET has.
type Zone struct {
	Name   string // the zone's name; "" without Fixed is UTC
	Fixed  bool   // the zone has one offset all year
	Offset int    // that offset, in seconds east of UTC; 0 without Fixed
}

// ZoneOf is loc as it is saved. A nil loc is UTC.
func ZoneOf(loc *time.Location) Zone {
	if loc == nil {
		return Zone{}
	}
	z := Zone{Name: loc.String()}
	at := time.Unix(0, 0).In(loc)
	// A zone that has never changed its offset, and never will, has no bounds.
	if start, end := at.ZoneBounds(); start.IsZero() && end.IsZero() {
		_, z.Offset = at.Zone()
		z.Fixed = z.Offset != 0 || z.Name != "" && z.Name != "UTC"
	}
	return z
}

// Location is the time zone again: nil for a Zone without a name, which is UTC.
// The error, which wraps cron.ErrZone, says that this process does not know the
// zone. Do not go on with another one then: the schedule would fire at the wrong
// hour.
func (z Zone) Location() (*time.Location, error) {
	switch {
	case z.Fixed:
		return time.FixedZone(z.Name, z.Offset), nil
	case z.Name == "":
		return nil, nil
	}
	return cron.LoadZone(z.Name)
}
