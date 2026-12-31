package sqlstore

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// unreadEvery is how often one row that cannot be read is logged: each worker comes
// to it at each poll.
const unreadEvery = 5 * time.Minute

// unreadRows holds when each row that cannot be read was last logged.
type unreadRows struct {
	mu   sync.Mutex
	last map[[2]string]time.Time // by the names of the row
}

// due reports whether the row with these names is to be logged at now, and notes it.
func (u *unreadRows) due(row [2]string, now time.Time) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	if at, ok := u.last[row]; ok && now.Sub(at) < unreadEvery {
		return false
	}
	if u.last == nil {
		u.last = map[[2]string]time.Time{}
	}
	u.last[row] = now
	return true
}

// warnUnread logs a row that cannot be read, named by a and b, once in unreadEvery.
func (s *Store) warnUnread(ctx context.Context, msg string, err error, a, b slog.Attr) {
	if s.unread.due([2]string{a.String(), b.String()}, s.clock.now()) {
		s.log.LogAttrs(ctx, slog.LevelWarn, msg, a, b, slog.String("error", err.Error()))
	}
}
