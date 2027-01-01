package recorder

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/ubgo/workflow"
)

// Retention is how long a store keeps runs that ended (done or cancelled), in
// two stages, so the heavy part goes first and the row a runs page lists
// stays longer:
//
//   - after Calls, the run's calls are dropped (Run.Trimmed);
//   - after Runs, the run row is deleted, after Archive (when set) took it.
//
// Ages count from Run.Ended. A failed or changed run waits for a person and
// is never pruned, as on the engine. A zero age keeps that stage forever.
type Retention struct {
	Rule
	PerFlow map[string]Rule // overrides Rule for the named flows

	// Archive, when set, is handed each batch of runs, with the calls they still
	// have, before they are deleted. An error stops the prune and deletes nothing
	// of that batch. Delivery is at least once (a crash between the archive and
	// the delete hands the batch over again), so key what it writes by run id. A
	// run written while Archive ran is handed over again, by this prune or the
	// next, before it is deleted, so the later copy replaces the earlier. A late
	// notice of a run already pruned makes a bare row (Synced "", no calls, no
	// output), which comes here too: do not let it replace the full copy.
	Archive func(ctx context.Context, runs []Run) error

	// Batch is how many runs one step of a prune handles; 0: DefaultBatch.
	Batch int
}

// Rule is the two ages of a Retention.
type Rule struct {
	Calls time.Duration // 0: keep the calls
	Runs  time.Duration // 0: keep the run
}

// Prune batch sizes.
const (
	DefaultBatch = 500
	MaxBatch     = 10000
)

// RuleFor is the rule of a flow.
func (r Retention) RuleFor(flow string) Rule {
	if rule, ok := r.PerFlow[flow]; ok {
		return rule
	}
	return r.Rule
}

// BatchSize checks the retention and returns its batch size.
func (r Retention) BatchSize() (int, error) {
	check := func(name string, rule Rule) error {
		if rule.Calls < 0 || rule.Runs < 0 {
			return fmt.Errorf("%w: recorder: retention %s has a negative age", workflow.ErrMisuse, name)
		}
		return nil
	}
	if err := check("rule", r.Rule); err != nil {
		return 0, err
	}
	for _, flow := range slices.Sorted(maps.Keys(r.PerFlow)) {
		if err := check("of "+flow, r.PerFlow[flow]); err != nil {
			return 0, err
		}
	}
	switch {
	case r.Batch < 0 || r.Batch > MaxBatch:
		return 0, fmt.Errorf("%w: recorder: retention batch %d is not in 0..%d", workflow.ErrMisuse, r.Batch, MaxBatch)
	case r.Batch == 0:
		return DefaultBatch, nil
	}
	return r.Batch, nil
}

// Due reports which stages are due for a run at now.
func (r Retention) Due(run Run, now time.Time) (trim, drop bool) {
	if !run.Status.Ended() || run.Ended.IsZero() {
		return false, false
	}
	rule := r.RuleFor(run.Flow)
	age := now.Sub(run.Ended)
	drop = rule.Runs > 0 && age >= rule.Runs
	trim = !drop && !run.Trimmed && rule.Calls > 0 && age >= rule.Calls
	return trim, drop
}

// OrphanAge is how long a store keeps the calls of a run it holds no row
// for (a run whose status notices were all lost, or that was pruned before
// late notices came), counted from their latest write (Call.At): the longest
// Runs age of the retention. ok is false when a rule keeps runs forever, and
// then such calls are kept too, since their run may be one of its flows.
func (r Retention) OrphanAge() (age time.Duration, ok bool) {
	if r.Rule.Runs == 0 {
		return 0, false
	}
	age = r.Rule.Runs
	for _, rule := range r.PerFlow {
		if rule.Runs == 0 {
			return 0, false
		}
		age = max(age, rule.Runs)
	}
	return age, true
}

// PruneResult says what a prune did.
type PruneResult struct {
	Trimmed  int // runs whose calls were dropped
	Deleted  int // runs deleted
	Archived int // runs handed to Archive
	Orphans  int // calls deleted whose run the store held no row for
}
