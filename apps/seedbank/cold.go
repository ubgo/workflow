package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
)

// The 500 places are rows, and not a limit of the library: a limit counts runs that work or
// wait, and a run that fails gives its place back although the seeds are still on the shelf.

// placeAsk asks for a place for a lot. Run is told when it gets one later.
type placeAsk struct {
	Lot  string          `json:"lot"`
	Run  workflow.RunRef `json:"run"`
	Warm bool            `json:"warm"`
}

// askPlace returns the lot's place, or 0 when the lot has to wait for one.
func (a *App) askPlace(ctx context.Context, p placeAsk) (no int, err error) {
	err = a.tx(ctx, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `SELECT no FROM places WHERE lot = ?`, p.Lot).Scan(&no)
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		err = tx.QueryRowContext(ctx, `UPDATE places SET lot = ? WHERE no = (SELECT min(no) FROM places WHERE lot IS NULL) RETURNING no`, p.Lot).Scan(&no)
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO place_queue (lot, run, warm, asked) VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`,
			p.Lot, p.Run.ID, p.Warm, a.clk.Now().UnixNano())
		return err
	})
	return no, err
}

// freePlace takes a lot off its place and hands the place to the lot that waits: the warm
// ones first, then by time. It tells each lot that has a place and is still in the queue, so
// a crash between the two loses nothing: the next try finds the lot there.
func (a *App) freePlace(ctx context.Context, lot string) (bool, error) {
	err := a.tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE places SET lot = NULL WHERE lot = ?`, lot); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE places SET lot = (SELECT lot FROM place_queue q WHERE NOT EXISTS
			(SELECT 1 FROM places p WHERE p.lot = q.lot) ORDER BY warm DESC, asked LIMIT 1)
			WHERE no = (SELECT min(no) FROM places WHERE lot IS NULL)`)
		return err
	})
	if err != nil {
		return false, err
	}
	rows, err := a.db.QueryContext(ctx, `SELECT q.lot, q.run, p.no FROM place_queue q JOIN places p ON p.lot = q.lot`)
	if err != nil {
		return false, err
	}
	type given struct {
		lot string
		run workflow.RunID
		no  int
	}
	var all []given
	for rows.Next() {
		var g given
		if err := rows.Scan(&g.lot, &g.run, &g.no); err != nil {
			return false, errors.Join(err, rows.Close())
		}
		all = append(all, g)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return false, err
	}
	for _, g := range all {
		err := workflow.Send(ctx, a.eng, workflow.RunRef{ID: g.run}, placeFree, g.no, workflow.DeliveryID(fmt.Sprint("place-", g.no)))
		if err != nil && !errors.Is(err, workflow.ErrRunEnded) {
			return false, err
		}
		if _, err := a.db.ExecContext(ctx, `DELETE FROM place_queue WHERE lot = ?`, g.lot); err != nil {
			return false, err
		}
	}
	return true, nil
}

// Visit is one visit of a person to the cold room.
type Visit struct {
	Lot  string `json:"lot"`
	Why  string `json:"why"`
	Warm bool   `json:"warm"`
}

// runVisit sends somebody in and waits until that person is out again. The run holds the one
// place of the room all that time, however long it is, so it never gives up and never fails.
func (a *App) runVisit(ctx workflow.Ctx, v Visit) (string, error) {
	if err := workflow.Event(ctx, "go-in", "cold room: "+v.Why+", lot "+v.Lot); err != nil {
		return "", err
	}
	if _, err := workflow.Do(ctx, "send-in", act[Visit, bool]{"cold.send-in", a.sendIn}, v); err != nil {
		return "", err
	}
	for {
		who, err := workflow.Select(ctx, "out",
			workflow.On(leftRoom, func(_ workflow.Ctx, who string) (string, error) { return who, nil }),
			workflow.OnTimeout(8*time.Hour, func(ctx workflow.Ctx) (string, error) {
				return "", workflow.Event(ctx, "remind", "somebody is still in the cold room, lot "+v.Lot)
			}))
		if err != nil || who != "" {
			return who, err
		}
	}
}

func (a *App) sendIn(ctx context.Context, v Visit) (bool, error) {
	a.log.InfoContext(ctx, "cold room: please go in", slog.String("lot", v.Lot), slog.String("why", v.Why))
	return true, nil
}

// inTheRoom are the visits that wait for a person to come out.
func (a *App) inTheRoom(ctx context.Context) ([]workflow.RunRef, error) {
	runs, err := a.runsOf(ctx, visitName, nil, workflow.StatusWaiting)
	var out []workflow.RunRef
	for _, r := range runs {
		out = append(out, workflow.RunRef{Flow: r.Flow, ID: r.ID})
	}
	return out, err
}
