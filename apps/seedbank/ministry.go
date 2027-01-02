package main

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"
	_ "time/tzdata" // Nairobi, also where the machine has no zones

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
)

const monthForm = "2006-01"

func nairobi() *time.Location {
	loc, err := cron.LoadZone("Africa/Nairobi")
	if err != nil {
		panic(err) // the zones are in the program
	}
	return loc
}

// firstWorkday is the moment the list of a month is due: 08:30 in Nairobi on the first day
// that is no weekend and none of Kenya's holidays with a fixed date in the first week.
func firstWorkday(year int, month time.Month) time.Time {
	d := time.Date(year, month, 1, 8, 30, 0, 0, nairobi())
	for d.Weekday() == time.Saturday || d.Weekday() == time.Sunday ||
		d.Day() == 1 && (d.Month() == time.January || d.Month() == time.May || d.Month() == time.June) {
		d = d.AddDate(0, 0, 1)
	}
	return d
}

// runMinistry sends every list that is due by its tick and was not sent, the oldest first.
// The engine makes one run for all ticks that were missed, so the order is made here; runs
// of two missed ticks would go side by side. It returns how many it sent.
func (a *App) runMinistry(ctx workflow.Ctx, _ string) (int, error) {
	tick := workflow.Info(ctx).Tick
	last, err := workflow.Run(ctx, "last", func(ctx context.Context) (last string, err error) {
		err = a.db.QueryRowContext(ctx, `SELECT max(month) FROM reports`).Scan(&last)
		return last, err
	}, workflow.ReadOnly(), own)
	if err != nil {
		return 0, err
	}
	month, err := time.ParseInLocation(monthForm, last, nairobi())
	if err != nil {
		return 0, err
	}
	sent := 0
	for {
		month = month.AddDate(0, 1, 0)
		if firstWorkday(month.Year(), month.Month()).After(tick) {
			return sent, nil
		}
		if _, err := workflow.Do(ctx, "send", act[string, bool]{"ministry.send", a.sendList}, month.Format(monthForm)); err != nil {
			return sent, err
		}
		sent++
	}
}

// sendList sends one list. The ministry files a list under its month, so a second one of the
// same month changes nothing.
func (a *App) sendList(ctx context.Context, month string) (bool, error) {
	err := a.tx(ctx, func(tx *sql.Tx) error {
		var lots int
		if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM lots WHERE gone = 0`).Scan(&lots); err != nil {
			return err
		}
		a.log.InfoContext(ctx, "ministry: the list", slog.String("month", month), slog.Int("lots", lots))
		_, err := tx.ExecContext(ctx, `INSERT INTO reports (month, lots) VALUES (?, ?) ON CONFLICT DO NOTHING`, month, lots)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("the list of %s: %w", month, err)
	}
	return true, nil
}
