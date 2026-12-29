package sqlrecorder

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

// archive writes a run to the archive table. A run archived before (a late
// notice made its row again after the prune) is merged with this one.
func (s *Store) archive(ctx context.Context, tx *sql.Tx, r recorder.Run) error {
	old, err := s.archived(ctx, tx, r.ID)
	switch {
	case err == nil:
		r = mergeArchived(old, r)
	case !errors.Is(err, workflow.ErrNotFound):
		return err
	}
	body, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table("archive")+" WHERE id = ?"), string(r.ID)); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, s.d.bind("INSERT INTO "+s.table("archive")+" (id, flow, ended, body) VALUES (?, ?, ?, ?)"),
		string(r.ID), r.Flow, nanos(r.Ended), body)
	return err
}

// Archived reads a run the archive table holds, with its calls.
func (s *Store) Archived(ctx context.Context, id workflow.RunID) (recorder.Run, error) {
	return s.archived(ctx, s.db, id)
}

func (s *Store) archived(ctx context.Context, q rowQuerier, id workflow.RunID) (recorder.Run, error) {
	var body []byte
	err := q.QueryRowContext(ctx, s.d.bind("SELECT body FROM "+s.table("archive")+" WHERE id = ?"), string(id)).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return recorder.Run{}, fmt.Errorf("%w: sqlrecorder: archived run %s", workflow.ErrNotFound, id)
	}
	if err != nil {
		return recorder.Run{}, err
	}
	var r recorder.Run
	return r, json.Unmarshal(body, &r)
}

type rowQuerier interface {
	QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row
}

// mergeArchived is what the archive keeps of a run pruned again. A run that
// ended never runs again, so a row the Reconciler did not copy in full (a
// late notice's: no key, labels or output) adds only its calls to a copy
// that is full; other rows merge as the live ones do. No call is lost.
func mergeArchived(old, r recorder.Run) recorder.Run {
	out := old
	if old.Synced == "" || r.Synced != "" {
		out = recorder.MergeRun(&old, r)
	}
	at := map[recorder.CallIdentity]int{}
	out.Calls = nil
	for _, c := range slices.Concat(old.Calls, r.Calls) {
		if i, ok := at[c.Identity()]; ok {
			out.Calls[i] = recorder.MergeCall(&out.Calls[i], c)
			continue
		}
		at[c.Identity()] = len(out.Calls)
		out.Calls = append(out.Calls, c)
	}
	recorder.SortCalls(out.Calls)
	out.Trimmed = len(out.Calls) == 0 && (old.Trimmed || r.Trimmed)
	return out
}
