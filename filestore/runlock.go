package filestore

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/ubgo/workflow/journal"
)

// hold is a run's lock file while this process has the run: during a Begin,
// and then until the latest lease it gave is settled.
type hold struct {
	file   *os.File
	begins int           // Begins on their way
	lease  journal.Lease // the latest one given
}

// hold locks the run for this process, for one Begin. A second Begin here goes
// on to the journal, which refuses a second pass of RunInline while the first
// lives (design question 40) and lets any other take the run over, as another
// worker's would after a stall; an operator's is refused while a pass of this
// process may be running it.
func (t *table) hold(id journal.RunID, operator bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if h := t.held[id]; h != nil {
		if operator {
			return fmt.Errorf("%w: run %s is running in this process: cancel it, or wait for it to park", journal.ErrLeaseLost, id)
		}
		h.begins++
		return nil
	}
	if err := os.MkdirAll(t.runDir(id), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(t.runDir(id), holdFile), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	ok, err := tryLock(f)
	if err != nil || !ok {
		_ = f.Close()
		if err == nil {
			err = fmt.Errorf("%w: run %s is in use by another process", journal.ErrLeaseLost, id)
		}
		return err
	}
	t.held[id] = &hold{file: f, begins: 1}
	return nil
}

// began ends a hold's Begin with the lease it gave, empty for none.
func (t *table) began(id journal.RunID, lease journal.Lease) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h := t.held[id]
	if h == nil { // the store was closed meanwhile
		return
	}
	h.begins--
	if later(lease, h.lease) { // two Begins may come back in the other order
		h.lease = lease
	}
	t.drop(id, h)
}

// later reports whether a was given after b: leases count up.
func later(a, b journal.Lease) bool {
	x, _ := strconv.ParseInt(a.Token, 10, 64)
	y, _ := strconv.ParseInt(b.Token, 10, 64)
	return x > y
}

// free ends a lease. A stale one frees nothing: somebody here took the run
// over.
func (t *table) free(id journal.RunID, lease journal.Lease) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if h := t.held[id]; h != nil && h.lease == lease {
		h.lease = journal.Lease{}
		t.drop(id, h)
	}
}

// drop gives the lock file up once nothing here needs it (t.mu held).
func (t *table) drop(id journal.RunID, h *hold) {
	if h.begins == 0 && h.lease == (journal.Lease{}) {
		_ = h.file.Close() // closing drops the lock
		delete(t.held, id)
	}
}
