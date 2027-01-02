package journal

import (
	"slices"
	"strings"
)

// Feature is one of the few things that truly differ between hosts. A flow
// never asks: every call works on every host. A test compares what its
// schedules need with what the production host has (workflowtest.Requires).
type Feature string

const (
	Durable       Feature = "durable"        // runs survive the process
	MultiNode     Feature = "multi-node"     // several workers share runs
	Schedules     Feature = "schedules"      // cron schedules fire
	ScheduleZones Feature = "schedule-zones" // in a zone other than UTC
	InstantWake   Feature = "instant-wake"   // a signal from another process wakes a run within a second
	TxStart       Feature = "tx-start"       // a start inside the app's own transaction
	RunHistory    Feature = "history"        // finished runs and their calls can be read
)

// Features is what one host has. A backend package exports its own as a value.
type Features []Feature

// Has reports whether the host has a feature.
func (f Features) Has(x Feature) bool { return slices.Contains(f, x) }

// String is the names of the features, with commas between them.
func (f Features) String() string {
	names := make([]string, len(f))
	for i, x := range f {
		names[i] = string(x)
	}
	return strings.Join(names, ", ")
}
