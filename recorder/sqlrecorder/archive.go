package sqlrecorder

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// archivedHead is what the table archive holds of a run: all but the calls,
// which are in archive_calls. A row an earlier build wrote has its calls here.
type archivedHead struct {
	recorder.Run
	there  bool // there is a row
	copies int  // how many copies of calls count: those numbered below it
}

// archivedHead reads a run's row in archive, or none.
func (s *Store) archivedHead(ctx context.Context, c *dbconn.Conn, id workflow.RunID) (archivedHead, error) {
	var h archivedHead
	var body, output, input []byte
	err := c.Row(ctx, "SELECT body, output, input, copies FROM "+s.table("archive")+" WHERE id = ?", string(id)).Scan(&body, &output, &input, &h.copies)
	if errors.Is(err, sql.ErrNoRows) {
		return archivedHead{}, nil
	}
	if err != nil {
		return h, err
	}
	if err := json.Unmarshal(body, &h.Run); err != nil {
		return h, err
	}
	if len(output) > 0 {
		h.Output = output
	}
	if len(input) > 0 {
		h.Input = input
	}
	h.there = true
	return h, nil
}

// putHead writes a run's row in archive in place of the one there.
func (s *Store) putHead(ctx context.Context, c *dbconn.Conn, h archivedHead) error {
	r := h.Run
	r.Output, r.Input = nil, nil // as they are: in JSON they would take a third more, which may be too much for one statement
	body, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if _, err := c.Do(ctx, "DELETE FROM "+s.table("archive")+" WHERE id = ?", string(r.ID)); err != nil {
		return err
	}
	_, err = c.Do(ctx, "INSERT INTO "+s.table("archive")+" (id, flow, ended, body, output, input, copies) VALUES (?, ?, ?, ?, ?, ?, ?)",
		string(r.ID), r.Flow, nanos(r.Ended), body, h.Output, h.Input, h.copies)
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
	h, err := s.archivedHead(ctx, c, id)
	if err != nil {
		return recorder.Run{}, err
	}
	if !h.there {
		return recorder.Run{}, fmt.Errorf("%w: archived run %s", workflow.ErrNotFound, id)
	}
	r, at := h.Run, map[recorder.CallIdentity]int{}
	r.Calls = []recorder.Call{}
	add := func(c recorder.Call) {
		if i, ok := at[c.Identity()]; ok { // a later copy has it too: no call is lost
			r.Calls[i] = recorder.MergeCall(&r.Calls[i], c)
			return
		}
		at[c.Identity()] = len(r.Calls)
		r.Calls = append(r.Calls, c)
	}
	for _, c := range h.Calls {
		add(c)
	}
	if h.copies > 0 {
		err = c.Rows(ctx, func(row dbconn.Scanner) error {
			c, err := scanCall(row)
			add(c)
			return err
		}, "SELECT "+callColumns.list()+" FROM "+s.table("archive_calls")+" WHERE run_id = ? AND copy < ? ORDER BY copy", string(id), h.copies)
	}
	recorder.SortCalls(r.Calls)
	return r, err
}

// mergeHead is what the archive keeps of a run pruned again. A run that
// ended never runs again, so a row the Reconciler did not copy in full (a
// late notice's: no key, labels or output) adds only its calls to a copy
// that is full; other rows merge as the live ones do.
func mergeHead(old archivedHead, r recorder.Run) archivedHead {
	h := old
	switch {
	case !old.there:
		h.Run = r
	case old.Synced == "" || r.Synced != "":
		w := recorder.RunWrite{Run: r, Kind: recorder.FromNotice}
		if !r.Copied.IsZero() { // it took a copy while it was in the history
			w.Kind = recorder.FromCopy
		}
		h.Run = recorder.MergeRun(&old.Run, w)
	}
	h.Calls = old.Calls
	return h
}
