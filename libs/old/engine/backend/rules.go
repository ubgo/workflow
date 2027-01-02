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

// LiveNode reports whether a worker seen last at seen counts as live. within is
// the LiveWithin of its claims; when that is 0 it always does.
func LiveNode(seen, now time.Time, within time.Duration) bool {
	return within <= 0 || now.Sub(seen) <= within
}

// FleetVersion chooses the current version of a flow under ModeFleet: the
// highest version that every live worker can run, with a body of that version or
// one that upgrades from it. live is what each live worker serves of the flow.
// It returns 0 when they have none in common; then the current version stays as
// it is.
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

// VersionFor returns the version of a new run that names none: the version of
// the ramp for the share of runs it has, else the current one.
func (v FlowVersions) VersionFor(id workflow.RunID) int {
	if v.Ramp > 0 && RampShare(id) < v.RampPct {
		return v.Ramp
	}
	return v.Current
}

// RampShare places a run in a ramp, from 0 to 99: runs below
// FlowVersions.RampPct get the ramp's version. It depends on the id alone, so
// asking twice gives the same answer.
func RampShare(id workflow.RunID) int {
	h := uint32(2166136261)
	for i := 0; i < len(id); i++ {
		h = (h ^ uint32(id[i])) * 16777619
	}
	return int(h % 100)
}

// ContinueFrom fills in journal.Continue.ContinueFrom: the oldest version whose
// next generation may move to version. live is what each live worker serves of
// the flow. Every one of them must accept the run, so it is the highest value
// their bodies of that version declare. It returns 0, which lets no run move,
// when one of them declares none or no live worker has that version.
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

// LogVersion adds a change to the log of a flow's versions, which keeps the last
// 100. It may change the array of log.
func LogVersion(log []VersionChange, c VersionChange) []VersionChange {
	log = append(log, c)
	return log[max(0, len(log)-maxVersionLog):]
}

// Needs lists what a worker must hold to open a run, in the form of
// ClaimRequest.Holds: the key that hashes its keys, and everything a worker
// lacked before. keyHash and needsKey are RunRow.KeyHash and RunRow.NeedsKey.
// The list is sorted and has each need once, so runs with equal lists can be
// claimed by the same workers. An empty text is no need.
func Needs(keyHash string, needsKey []string) []string {
	needs := slices.DeleteFunc(slices.Clone(needsKey), func(n string) bool { return n == "" })
	if id, ok := journal.HashKeyID(keyHash); ok {
		needs = append(needs, journal.NeedHash(id))
	}
	slices.Sort(needs)
	return slices.Compact(needs)
}

// Opens reports whether a worker may claim a run with these Needs: holds, its
// ClaimRequest.Holds, says yes to each. It asks nothing about a run that needs
// nothing, and a nil holds has nothing.
func Opens(holds func(need string) bool, needs []string) bool {
	return !slices.ContainsFunc(needs, func(n string) bool { return holds == nil || !holds(n) })
}

// ReservedLimit reports whether a limit key belongs to the library, such as the
// slot of a schedule with SkipIfRunning. No flow names it, so an Admission does
// not have it, and the backend must keep it with the run and add it itself.
func ReservedLimit(key string) bool { return strings.HasPrefix(key, "~") }
