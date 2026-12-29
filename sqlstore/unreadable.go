package sqlstore

import (
	"context"
	"log/slog"
	"time"

	"github.com/ubgo/workflow/journal"
)

// passOverFor is how far a claim moves the claim time of a row it cannot
// read: long enough that the row leaves the head of the queue, short
// enough that a release which reads it claims it soon after it is deployed.
const passOverFor = time.Minute

// unreadableError is a run row whose saved state or records do not decode:
// written by a newer release, or damaged. It is not a driver error, so a
// claim passes over the row instead of failing (design 6.4).
type unreadableError struct {
	run journal.RunID
	err error
}

func (e *unreadableError) Error() string {
	return "sqlstore: run " + string(e.run) + " cannot be read: " + e.err.Error()
}

func (e *unreadableError) Unwrap() error { return e.err }

// relativeError is a run a claim would end, whose parent or child, which that
// end changes, cannot be read. Its text names both runs.
type relativeError struct {
	claimed journal.RunID
	bad     *unreadableError
}

func (e *relativeError) Error() string { return "its end changes another run: " + e.bad.Error() }

// passOver moves an unreadable row's claim time passOverFor past now and
// logs it, so the claims after it are not starved by it. The row stays on
// the queue (its claim time is never cleared), and nothing else of it is
// written, since nothing else of it was read. The row is not tracked in x,
// so the claim's own save never touches it.
func (b *Backend) passOver(x *sqlTx, bad *unreadableError, now time.Time) error {
	s := b.s
	q := s.sql("UPDATE " + s.name(tblRuns) + " SET claim_at = ? WHERE id = ? AND claim_at IS NOT NULL")
	if _, err := x.tx.ExecContext(x.ctx, q, nanos(now.Add(passOverFor)), string(bad.run)); err != nil {
		return err
	}
	s.log.LogAttrs(context.Background(), slog.LevelWarn, "sqlstore: a claim passed over a run it cannot read",
		slog.String("run", string(bad.run)), slog.String("error", bad.err.Error()))
	return nil
}
