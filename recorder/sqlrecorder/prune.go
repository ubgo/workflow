package sqlrecorder

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

// Prune implements recorder.Store: first what is left of the runs an earlier
// one archived (WithArchiveTable); then the calls of runs the store holds
// no row for, once older than the retention's OrphanAge; then the runs past
// their run age are deleted (after the archive took them); then the calls of
// the runs past their call age are dropped. Each of them goes over its
// runs once. Each run is locked, checked again and pruned in a transaction of
// its own, or one for each part of a big run, so a run no longer due is kept, one that changed since the
// retention's Archive took it is left for the next Prune to hand over again,
// no lock is held for longer than one run takes, and two prunes never prune
// one run twice. A run that fails is kept, and its error returned once the
// others are pruned. A run whose commit landed though its answer was lost is
// pruned but not counted.
func (s *Store) Prune(ctx context.Context, now time.Time, ret recorder.Retention) (recorder.PruneResult, error) {
	batch, err := ret.BatchSize()
	if err != nil {
		return recorder.PruneResult{}, err
	}
	p := &pruning{s: s, now: now, ret: fitRetention(ret), batch: batch}
	for _, stage := range []func(context.Context) error{p.leftovers, p.orphans, p.runs, p.calls} {
		if err = stage(ctx); err != nil {
			break
		}
	}
	return p.res, p.failed(err)
}

// maxNamed is how many runs that failed the error of a Prune names.
const maxNamed = 10

// pruning is one Prune at work.
type pruning struct {
	s     *Store
	now   time.Time
	ret   recorder.Retention
	batch int
	res   recorder.PruneResult
	kept  []error // the runs that failed, up to maxNamed
	more  int     // and how many more
}

// mark is a run a stage found, and its place in the stage's order.
type mark struct {
	at int64
	id workflow.RunID
}

// pass gives work the runs find finds, batch after batch. Each starts after
// the last run of the one before, so a run that stays is not met again.
func (p *pruning) pass(find func(after mark) ([]mark, error), work func(ids []workflow.RunID) error) error {
	found := []mark{{at: math.MinInt64}}
	for {
		var err error
		if found, err = find(found[len(found)-1]); err != nil || len(found) == 0 {
			return err
		}
		ids := make([]workflow.RunID, len(found))
		for i, m := range found {
			ids[i] = m.id
		}
		if err := work(ids); err != nil || len(found) < p.batch {
			return err
		}
	}
}

// each gives work one run after another. One that fails is kept, and the
// next follows, as long as ctx lives and the database answers.
func (p *pruning) each(ctx context.Context, ids []workflow.RunID, work func(ctx context.Context, id workflow.RunID) error) error {
	for _, id := range ids {
		err := work(ctx, id)
		if err == nil {
			continue
		}
		if ctx.Err() != nil || !p.s.pool.Answers(ctx) {
			return err
		}
		if len(p.kept) < maxNamed {
			p.kept = append(p.kept, err)
		} else {
			p.more++
		}
	}
	return nil
}

// failed is the error of a prune that end ended, if anything did.
func (p *pruning) failed(end error) error {
	if p.more > 0 {
		p.kept = append(p.kept, fmt.Errorf("sqlrecorder: prune: %d more runs failed", p.more))
	}
	return errors.Join(append(p.kept, end)...)
}
