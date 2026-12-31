package sqlstore

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"
)

// TestAnUnreadRowIsLoggedOnceInAWhile: a worker comes to a bad row at each poll, and
// says so once in five minutes for each row.
func TestAnUnreadRowIsLoggedOnceInAWhile(t *testing.T) {
	var u unreadRows
	now := time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)
	a, b := [2]string{"flow=f", "schedule=a"}, [2]string{"flow=f", "schedule=b"}
	for _, c := range []struct {
		row   [2]string
		after time.Duration
		want  bool
	}{{a, 0, true}, {a, time.Second, false}, {b, time.Second, true}, {a, unreadEvery - 1, false}, {a, unreadEvery, true}, {a, unreadEvery + time.Second, false}} {
		if got := u.due(c.row, now.Add(c.after)); got != c.want {
			t.Errorf("%v after %v: logged %v, want %v", c.row, c.after, got, c.want)
		}
	}
}

// TestUnreadRowsAreForgotten: a program that runs for months meets many bad rows, and
// notes only those of the last minutes.
func TestUnreadRowsAreForgotten(t *testing.T) {
	var u unreadRows
	now := time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)
	for i := range 100 * unreadSweep {
		u.due([2]string{"flow=f", "schedule=" + strconv.Itoa(i)}, now)
		now = now.Add(unreadEvery / 100)
	}
	if n := len(u.last); n > 2*unreadSweep {
		t.Errorf("%d rows are noted, and 100 were met in the time that counts", n)
	}
}

// refusedKey is the error of a unique key on Postgres.
type refusedKey struct{}

func (refusedKey) Error() string    { return "duplicate key" }
func (refusedKey) SQLState() string { return "23505" }

// TestATakenKeyKeepsTheEndOfTheCtx: a ctx that ends between two tries is in the error.
func TestATakenKeyKeepsTheEndOfTheCtx(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	err := keyTaken(retry(ctx, uniqueViolation, func() error { cancel(); return refusedKey{} }))
	if !errors.Is(err, errTakenKey) || !errors.Is(err, context.Canceled) {
		t.Errorf("%v; want that the key was taken and that the ctx ended", err)
	}
	if other := errors.New("no space"); keyTaken(other) != other || keyTaken(nil) != nil {
		t.Error("another error is changed")
	}
}
