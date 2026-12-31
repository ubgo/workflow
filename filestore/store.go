package filestore

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// Store is a folder of runs. It implements journal.InlineStore, and is safe
// for concurrent use by several processes.
type Store struct {
	inner *journal.Store // the rules of a journal; what of it goes past a run's lock file stays in here
	t     *table
}

var _ journal.InlineStore = (*Store)(nil)

// Features is what a run on the file store has: it survives, on one machine,
// and nothing fires while no process runs it.
var Features = journal.Features{journal.Durable, journal.RunHistory}

// Dir returns the store in a folder. The folder is made when the store is first used, by
// a read too: only Runs leaves one that is not there as it is.
func Dir(dir string) *Store {
	t := &table{dir: dir, turn: make(chan struct{}, 1), held: map[journal.RunID]*hold{}, cache: map[journal.RunID]*cached{}, rename: os.Rename}
	return &Store{inner: journal.NewStore(t, journal.StoreOptions{Exclusive: true}), t: t}
}

// Begin takes the run's lock file and then the run. A run another process
// holds is refused.
func (s *Store) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Operator { // asking about a run must not make its folder
		if _, err := s.View(ctx, req.Run); err != nil {
			return journal.Begun{}, err
		}
	}
	if err := s.t.hold(req.Run, req.Operator); err != nil {
		return journal.Begun{}, err
	}
	returned := false
	defer func() {
		if !returned { // the table panicked: the lock file is given up, and the panic goes on
			s.t.began(req.Run, journal.Lease{})
		}
	}()
	b, err := s.inner.Begin(ctx, req)
	returned = true
	if err != nil { // a lease the failed write handed out was never saved: nothing will settle it
		s.t.began(req.Run, journal.Lease{})
		return b, err
	}
	s.t.began(req.Run, b.Lease)
	return b, nil
}

// Settle ends the pass and gives the run back, also when the write failed: the
// lease keeps a late write of this pass out whoever takes the run next.
func (s *Store) Settle(ctx context.Context, lease journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	defer s.t.free(set.Run, lease)
	return s.inner.Settle(ctx, lease, set)
}

// Reset starts the run's next attempt and gives the run back.
func (s *Store) Reset(ctx context.Context, run journal.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	changes, err := s.inner.Reset(ctx, run, lease, req)
	if err == nil {
		s.t.free(run, lease)
	}
	return changes, err
}

// Snapshot implements journal.Journal.
func (s *Store) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	return s.inner.Snapshot(ctx, run)
}

// Put implements journal.Journal.
func (s *Store) Put(ctx context.Context, run journal.RunID, lease journal.Lease, recs ...journal.Record) error {
	return s.inner.Put(ctx, run, lease, recs...)
}

// Deliver implements journal.Journal. It takes no lock file: any process may
// send a signal to a run another one holds.
func (s *Store) Deliver(ctx context.Context, run journal.RunID, sig journal.Record) ([]journal.Change, error) {
	return s.inner.Deliver(ctx, run, sig)
}

// Input implements journal.Journal.
func (s *Store) Input(ctx context.Context, run journal.RunID, key string) ([]byte, error) {
	return s.inner.Input(ctx, run, key)
}

// View implements journal.InlineStore.
func (s *Store) View(ctx context.Context, run journal.RunID) (journal.View, error) {
	return s.inner.View(ctx, run)
}

// Close gives back every run this store still holds, as the end of the process
// would. A pass still running loses its lease when another process takes its
// run. It may be called again, and the store may be used after it.
func (s *Store) Close() error {
	s.t.mu.Lock()
	defer s.t.mu.Unlock()
	var errs []error
	for id, h := range s.t.held {
		errs = append(errs, h.file.Close())
		delete(s.t.held, id)
	}
	s.inner.Forget()
	return errors.Join(errs...)
}

// Runs lists the ids of the runs in the folder, sorted. A run folder whose
// run.json cannot be read never hides the others: Runs lists every run it can
// read and returns a *DamagedError naming the folders it could not.
func (s *Store) Runs(ctx context.Context) ([]journal.RunID, error) {
	if _, err := os.Stat(s.t.dir); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	var out []journal.RunID
	err := s.t.locked(ctx, func() (err error) {
		out, err = s.t.runs()
		return err
	})
	return out, err
}

// DamagedError names the run folders Runs could not read. The ids Runs
// returned with it are the runs it could read.
type DamagedError struct {
	Folders []string // the folder names, as on disk
	Err     error    // why each could not be read
}

// Error counts and names the folders and says why each could not be read.
func (e *DamagedError) Error() string {
	return fmt.Sprintf("filestore: %d run folders cannot be read (%s): %v", len(e.Folders), strings.Join(e.Folders, ", "), e.Err)
}

// Unwrap returns Err.
func (e *DamagedError) Unwrap() error { return e.Err }
