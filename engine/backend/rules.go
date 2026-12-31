package backend

import (
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The rules every backend applies alike. They read no storage: a backend gives
// them what it read inside its own write.

// LiveNode reports whether a node last seen at seen counts as live for a flow:
// within its LiveWithin; 0: always.
func LiveNode(seen, now time.Time, within time.Duration) bool {
	return within <= 0 || now.Sub(seen) <= within
}

// FleetVersion is the current version of a flow in fleet mode: the highest one
// that every live node can run, with a body of it or one that upgrades from it.
// live is what each live node serves of the flow. It is 0 when they share none;
// then the flow keeps the version it has.
func FleetVersion(live []ServedFlow) int {
	best := 0
	for _, f := range live {
		for _, v := range f.Versions {
			if v.Version > best && everyRuns(live, v.Version) {
				best = v.Version
			}
		}
	}
	return best
}

func everyRuns(live []ServedFlow, version int) bool {
	for _, f := range live {
		if _, ok := f.Body(version); !ok {
			return false
		}
	}
	return true
}

// VersionFor is the version the setting gives a new run that names none: the
// ramp's for the share of runs it takes, else the current one.
func (v FlowVersions) VersionFor(id workflow.RunID) int {
	if v.Ramp > 0 && RampShare(id) < v.RampPct {
		return v.Ramp
	}
	return v.Current
}

// RampShare is a run's place, 0 to 99, in a ramp. It comes from the id alone,
// so the same run always lands on the same side.
func RampShare(id workflow.RunID) int {
	h := uint32(2166136261)
	for i := 0; i < len(id); i++ {
		h = (h ^ uint32(id[i])) * 16777619
	}
	return int(h % 100)
}

// ContinueFrom is the oldest pin whose next generation may move to version
// (journal.Continue.ContinueFrom): the highest one a live node's body of it
// declares, since all must accept the run. It is 0, no pin at all, when one of
// them declares none or no live node has a body of it.
func ContinueFrom(live []ServedFlow, version int) int {
	from := 0
	for _, f := range live {
		for _, v := range f.Versions {
			if v.Version != version {
				continue
			}
			if v.ContinueFrom == 0 {
				return 0
			}
			from = max(from, v.ContinueFrom)
		}
	}
	return from
}

// maxVersionLog is how many changes a flow's version log keeps.
const maxVersionLog = 100

// LogVersion adds a change to a flow's version log, which keeps the last 100.
func LogVersion(log []VersionChange, c VersionChange) []VersionChange {
	log = append(log, c)
	return log[max(0, len(log)-maxVersionLog):]
}

// Needs is what a worker must hold to open a run (ClaimRequest.Holds): the hash
// key its keys are made with and every key it was given back for, sorted, each
// once. keyHash and needsKey are the run's own (RunRow).
func Needs(keyHash string, needsKey []string) []string {
	needs := slices.Clone(needsKey)
	if id, ok := journal.HashKeyID(keyHash); ok {
		needs = append(needs, journal.NeedHash(id))
	}
	slices.Sort(needs)
	return slices.Compact(needs)
}

// Opens reports whether a worker that holds these values can work on a run with
// these Needs.
func Opens(holds, needs []string) bool {
	return !slices.ContainsFunc(needs, func(n string) bool { return !slices.Contains(holds, n) })
}

// ReservedLimit reports whether a limit key is one of the library's own, such as
// a schedule's SkipIfRunning slot. No body names it, so a run keeps it whatever
// keys an Admission has.
func ReservedLimit(key string) bool { return strings.HasPrefix(key, "~") }
