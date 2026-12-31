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
	*journal.Store
	t *table
}

var _ journal.InlineStore = (*Store)(nil)

// Features is what a run on the file store has: it survives, on one machine,
// and nothing fires while no process runs it.
var Features = journal.Features{journal.Durable, journal.RunHistory}

// Dir returns the store in a folder, which is made at the first write.
func Dir(dir string) *Store {
	t := &table{dir: dir, held: map[journal.RunID]*hold{}, cache: map[journal.RunID]*cached{}, rename: os.Rename}
	return &Store{Store: journal.NewStore(t, journal.StoreOptions{Exclusive: true}), t: t}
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
	b, err := s.Store.Begin(ctx, req)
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
	return s.Store.Settle(ctx, lease, set)
}

// Reset starts the run's next attempt and gives the run back.
func (s *Store) Reset(ctx context.Context, run journal.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	changes, err := s.Store.Reset(ctx, run, lease, req)
	if err == nil {
		s.t.free(run, lease)
	}
	return changes, err
}

// Close gives back every run this store still holds, as the end of the process
// would. A pass still running loses its lease when another process takes its
// run.
func (s *Store) Close() error {
	s.t.mu.Lock()
	defer s.t.mu.Unlock()
	var errs []error
	for id, h := range s.t.held {
		errs = append(errs, h.file.Close())
		delete(s.t.held, id)
	}
	s.Store.Forget()
	return errors.Join(errs...)
}

// Runs lists the ids of the runs in the folder, sorted. A run folder whose
// run.json cannot be read never hides the others: Runs lists every run it can
// read and returns a *DamagedError naming the folders it could not.
func (s *Store) Runs() ([]journal.RunID, error) {
	if _, err := os.Stat(s.t.dir); errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	var out []journal.RunID
	err := s.t.locked(func() (err error) {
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

func (e *DamagedError) Error() string {
	return fmt.Sprintf("filestore: %d run folders cannot be read (%s): %v", len(e.Folders), strings.Join(e.Folders, ", "), e.Err)
}

func (e *DamagedError) Unwrap() error { return e.Err }
