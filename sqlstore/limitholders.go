package sqlstore

import (
	"context"
	"errors"

	"github.com/ubgo/workflow/engine/backend"
)

// Holders implements backend.Limiter. The slots held are read from the key's part
// of the index, so the runs that wait for the key cost nothing.
func (b *Backend) Holders(ctx context.Context, key string, n int) (out []backend.RunRow, total int, err error) {
	s := b.s
	held := " FROM " + s.name(tblRunLimits) + " l WHERE l.key_hash = ? AND l.live = 1 AND l.held = 1"
	h := hashKey(key)
	err = s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error {
		if err := x.tx.QueryRowContext(x.ctx, s.sql("SELECT COUNT(*)"+held), h).Scan(&total); err != nil || total == 0 || n < 1 {
			return err
		}
		out, err = x.runRows("r.id IN (SELECT l.run"+held+") ORDER BY r.id LIMIT ?", h, n)
		return err
	})
	return out, total, err
}

// Waiters implements backend.Limiter: the keys in the order of their hashes. Each
// key is one probe of the waiters' index per group of runs one worker can claim
// alike (wakeBlocked), however many runs wait.
func (b *Backend) Waiters(ctx context.Context, after string, n int) (out []backend.RunRow, err error) {
	s := b.s
	last := ""
	if after != "" {
		last = hashKey(after)
	}
	next := s.sql("SELECT blocked FROM " + s.name(tblRuns) + " WHERE blocked > ? ORDER BY blocked LIMIT 1")
	err = s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error {
		for len(out) < n {
			keys, err := x.strings(next, last)
			if err != nil || len(keys) == 0 {
				return err
			}
			last = keys[0]
			first, err := x.firstWaiter(last)
			if err != nil {
				return err
			}
			out = append(out, first...)
		}
		return nil
	})
	return out, err
}

// firstWaiter is the first of the runs that wait for the key, in the claim's
// order; none when a cancel already keeps every one from a claim.
func (x *sqlTx) firstWaiter(hash string) (first []backend.RunRow, err error) {
	var best candidate
	for _, paused := range []int{0, 1} {
		parts, err := x.distinct("part", "blocked = ? AND paused = ?", []any{hash, paused})
		if err != nil {
			return nil, err
		}
		for _, part := range parts {
			rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT rank, wake_at, id FROM "+x.s.name(tblRuns)+
				" WHERE blocked = ? AND paused = ? AND part = ? AND wake_at IS NOT NULL ORDER BY rank, wake_at, id LIMIT 1"), hash, paused, part)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				var c candidate
				if err := rows.Scan(&c.rank, &c.at, &c.id); err != nil {
					_ = rows.Close()
					return nil, err
				}
				if best.id == "" || c.compare(best) < 0 {
					best = c
				}
			}
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
				return nil, err
			}
		}
	}
	if best.id == "" {
		return nil, nil
	}
	return x.runRows("r.id = ?", best.id)
}

// runRows reads the rows of the runs that match, without a lock.
func (x *sqlTx) runRows(cond string, args ...any) ([]backend.RunRow, error) {
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT "+x.s.rowCols()+" FROM "+x.s.name(tblRuns)+" r WHERE "+cond), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []backend.RunRow
	for rows.Next() {
		r, err := scanRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
