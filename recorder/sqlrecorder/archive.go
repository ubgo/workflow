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
	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// archive writes a run to the archive table. A run archived before (a late
// notice made its row again after the prune) is merged with this one.
func (s *Store) archive(ctx context.Context, c *dbconn.Conn, r recorder.Run) error {
	size := 0
	for _, call := range r.Calls {
		size += len(call.Output)
	}
	if err := c.Expect(ctx, size); err != nil { // before the run is made ready: that takes time too
		return err
	}
	old, err := s.archived(ctx, c, r.ID)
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
	if _, err := c.Do(ctx, "DELETE FROM "+s.table("archive")+" WHERE id = ?", string(r.ID)); err != nil {
		return err
	}
	_, err = c.Do(ctx, "INSERT INTO "+s.table("archive")+" (id, flow, ended, body) VALUES (?, ?, ?, ?)",
		string(r.ID), r.Flow, nanos(r.Ended), body)
	return err
}

// Archived reads a run the archive table holds, with its calls.
func (s *Store) Archived(ctx context.Context, id workflow.RunID) (recorder.Run, error) {
	var r recorder.Run
	err := s.pool.Read(ctx, ctx, "read an archived run", func(ctx context.Context, c *dbconn.Conn) (err error) {
		r, err = s.archived(ctx, c, id)
		return err
	})
	return r, err
}

func (s *Store) archived(ctx context.Context, c *dbconn.Conn, id workflow.RunID) (recorder.Run, error) {
	var body []byte
	err := c.Row(ctx, "SELECT body FROM "+s.table("archive")+" WHERE id = ?", string(id)).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return recorder.Run{}, fmt.Errorf("%w: archived run %s", workflow.ErrNotFound, id)
	}
	if err != nil {
		return recorder.Run{}, err
	}
	var r recorder.Run
	return r, json.Unmarshal(body, &r)
}

// mergeArchived is what the archive keeps of a run pruned again. A run that
// ended never runs again, so a row the Reconciler did not copy in full (a
// late notice's: no key, labels or output) adds only its calls to a copy
// that is full; other rows merge as the live ones do. No call is lost.
func mergeArchived(old, r recorder.Run) recorder.Run {
	out := old
	if old.Synced == "" || r.Synced != "" {
		w := recorder.RunWrite{Run: r, Kind: recorder.FromNotice}
		if !r.Copied.IsZero() { // it took a copy while it was in the history
			w.Kind = recorder.FromCopy
		}
		out = recorder.MergeRun(&old, w)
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
