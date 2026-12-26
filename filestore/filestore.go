// Package filestore keeps runs in a folder, for a laptop, a script or a CI
// job: workflow.RunInline with a Store from here survives the process, and a
// later RunInline with the same id continues the run.
//
//	store := filestore.Dir(".runs")
//	out, err := workflow.RunInline(ctx, Deploy, in, workflow.Store(store), workflow.RunIDOf("deploy-42"))
//
// Each run is a folder with one JSON file per version of a record and one
// index, run.json, that names the versions in use. A write adds the new
// record files first and then replaces the index in one rename, so a crash
// leaves the run as it was before the write or after it, never between.
//
// One process runs a run at a time: a lock file per run is held from the
// moment the run is taken until it is given back, and the system drops it when
// the process dies. Any process may deliver a signal meanwhile. Nothing here
// fires a timer: a run that sleeps goes on when somebody runs it again.
package filestore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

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
	t := &table{dir: dir, held: map[journal.RunID]*os.File{}, cache: map[journal.RunID]*cached{}}
	return &Store{Store: journal.NewStore(t, journal.StoreOptions{Exclusive: true}), t: t}
}

// Begin takes the run's lock file and then the run. A run another process
// holds is refused.
func (s *Store) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Operator && !s.t.exists(req.Run) { // asking about a run must not make its folder
		return journal.Begun{}, fmt.Errorf("%w: run %s", journal.ErrNotFound, req.Run)
	}
	taken, err := s.t.hold(req.Run)
	if err != nil {
		return journal.Begun{}, err
	}
	b, err := s.Store.Begin(ctx, req)
	if (err != nil || b.Lease == journal.Lease{}) && taken {
		s.t.free(req.Run)
	}
	return b, err
}

// Settle ends the pass and gives the run back.
func (s *Store) Settle(ctx context.Context, lease journal.Lease, set journal.Settlement) error {
	err := s.Store.Settle(ctx, lease, set)
	if err == nil {
		s.t.free(set.Run)
	}
	return err
}

// Reset starts the run's next attempt and gives the run back.
func (s *Store) Reset(ctx context.Context, run journal.RunID, lease journal.Lease, req journal.ResetRequest) error {
	err := s.Store.Reset(ctx, run, lease, req)
	if err == nil && req.Parent == "" {
		s.t.free(run)
	}
	return err
}

// Close gives back every run this store still holds, as the end of the process
// would. A pass still running loses its lease when another process takes its
// run.
func (s *Store) Close() error {
	s.t.mu.Lock()
	defer s.t.mu.Unlock()
	var errs []error
	for id, f := range s.t.held {
		errs = append(errs, f.Close())
		delete(s.t.held, id)
	}
	return errors.Join(errs...)
}

// Runs lists the ids of the runs in the folder, sorted.
func (s *Store) Runs() ([]journal.RunID, error) {
	entries, err := os.ReadDir(s.t.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []journal.RunID
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		var x index
		b, err := os.ReadFile(filepath.Join(s.t.dir, e.Name(), indexFile))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err == nil {
			err = json.Unmarshal(b, &x)
		}
		if err != nil {
			return nil, fmt.Errorf("filestore: %s: %w", e.Name(), err)
		}
		out = append(out, x.Run)
	}
	slices.Sort(out)
	return out, nil
}

const (
	indexFile  = "run.json"
	recordsDir = "records"
	holdFile   = "held" // locked while a process runs the run
	storeLock  = ".lock"
	maxName    = 200 // of a folder's name; a longer run id is hashed
)

// index is run.json: the run without its records, and which record files are
// its current ones.
type index struct {
	journal.RunState
	CallRevs   map[string]int64 `json:"callRevs,omitempty"`
	SignalRevs []int64          `json:"signalRevs,omitempty"`
	PastRevs   [][]int64        `json:"pastRevs,omitempty"`
}

// table is the journal.Table over the folder.
type table struct {
	dir string

	mu    sync.Mutex
	held  map[journal.RunID]*os.File
	cache map[journal.RunID]*cached
}

// cached are the record files this process read or wrote. A file never
// changes once it is written, so they stay true whatever other processes do.
type cached struct{ recs map[int64]*journal.Stored }

func (t *table) runDir(id journal.RunID) string {
	name := url.PathEscape(string(id))
	if len(name) > maxName {
		h := sha256.Sum256([]byte(id))
		name = name[:maxName-65] + "." + hex.EncodeToString(h[:])
	}
	if strings.HasPrefix(name, ".") {
		name = "%2E" + name[1:]
	}
	return filepath.Join(t.dir, name)
}

func (t *table) exists(id journal.RunID) bool {
	_, err := os.Stat(filepath.Join(t.runDir(id), indexFile))
	return err == nil
}

// hold locks the run for this process. It reports false when this store holds
// it already: a second Begin here takes the run over from the first.
func (t *table) hold(id journal.RunID) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.held[id] != nil {
		return false, nil
	}
	if err := os.MkdirAll(t.runDir(id), 0o755); err != nil {
		return false, err
	}
	f, err := os.OpenFile(filepath.Join(t.runDir(id), holdFile), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return false, err
	}
	ok, err := tryLock(f)
	if err != nil || !ok {
		_ = f.Close()
		if err == nil {
			err = fmt.Errorf("%w: run %s is in use by another process", journal.ErrLeaseLost, id)
		}
		return false, err
	}
	t.held[id] = f
	return true, nil
}

func (t *table) free(id journal.RunID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f := t.held[id]; f != nil {
		_ = f.Close() // closing drops the lock
		delete(t.held, id)
	}
}

// Update implements journal.Table: one writer at a time in the whole folder,
// for the length of one change.
func (t *table) Update(_ context.Context, fn func(journal.Tx) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := os.MkdirAll(t.dir, 0o755); err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(t.dir, storeLock), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	if err := waitLock(lock); err != nil {
		return err
	}
	x := &tx{t: t, runs: map[journal.RunID]*open{}}
	if err = fn(x); err == nil {
		err = x.save()
	}
	if err != nil {
		for id := range x.runs { // what it held may never have reached the disk
			delete(t.cache, id)
		}
	}
	return err
}

// tx is one Update: the runs it opened, in order.
type tx struct {
	t     *table
	runs  map[journal.RunID]*open
	order []journal.RunID
}

type open struct {
	st     *journal.RunState
	before []byte // the index as it was read; nil for a new run
}

func (x *tx) add(id journal.RunID, o *open) *journal.RunState {
	x.runs[id] = o
	x.order = append(x.order, id)
	return o.st
}

// Run implements journal.Tx.
func (x *tx) Run(id journal.RunID) (*journal.RunState, error) {
	if o := x.runs[id]; o != nil {
		return o.st, nil
	}
	b, err := os.ReadFile(filepath.Join(x.t.runDir(id), indexFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ix index
	if err := json.Unmarshal(b, &ix); err != nil {
		return nil, fmt.Errorf("filestore: run %s: %w", id, err)
	}
	if ix.Run != id {
		return nil, fmt.Errorf("filestore: the folder of run %s holds run %s", id, ix.Run)
	}
	st := ix.RunState
	st.Calls = make(map[string]*journal.Stored, len(ix.CallRevs))
	for k, rev := range ix.CallRevs {
		if st.Calls[k], err = x.t.record(id, rev); err != nil {
			return nil, err
		}
	}
	if st.Signals, err = x.t.records(id, ix.SignalRevs); err != nil {
		return nil, err
	}
	for i, p := range st.Past {
		if p.Records, err = x.t.records(id, ix.PastRevs[i]); err != nil {
			return nil, err
		}
	}
	return x.add(id, &open{st: &st, before: b}), nil
}

// Create implements journal.Tx.
func (x *tx) Create(st *journal.RunState) error {
	x.add(st.Run, &open{st: st})
	return nil
}

// save writes every run that changed. A child is opened before its parent,
// and the last opened is written first, so a crash in between leaves a parent
// that has the child's end and a child that settles, and delivers it, again.
func (x *tx) save() error {
	for _, id := range slices.Backward(x.order) {
		o := x.runs[id]
		if err := x.t.write(o.st, o.before); err != nil {
			return err
		}
	}
	return nil
}

func (t *table) write(st *journal.RunState, before []byte) error {
	ix := index{RunState: *st, CallRevs: make(map[string]int64, len(st.Calls))}
	ix.Calls, ix.Signals, ix.Past = nil, nil, nil
	var recs []*journal.Stored
	for k, c := range st.Calls {
		ix.CallRevs[k] = c.Rev
		recs = append(recs, c)
	}
	for _, s := range st.Signals {
		ix.SignalRevs = append(ix.SignalRevs, s.Rev)
		recs = append(recs, s)
	}
	for _, p := range st.Past {
		q := *p
		q.Records = nil
		ix.Past = append(ix.Past, &q)
		revs := []int64{}
		for _, r := range p.Records {
			revs = append(revs, r.Rev)
			recs = append(recs, r)
		}
		ix.PastRevs = append(ix.PastRevs, revs)
	}
	b, err := json.Marshal(ix)
	if err != nil {
		return err
	}
	if string(b) == string(before) {
		return nil
	}
	dir := t.runDir(st.Run)
	c := t.cached(st.Run)
	if len(recs) > 0 {
		if err := os.MkdirAll(filepath.Join(dir, recordsDir), 0o755); err != nil {
			return err
		}
	} else if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	var stale []int64
	used := make(map[int64]bool, len(recs))
	for _, r := range recs {
		used[r.Rev] = true
		if c.recs[r.Rev] != nil {
			continue
		}
		rb, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if err := writeFile(t.recordPath(st.Run, r.Rev), rb); err != nil {
			return err
		}
		c.recs[r.Rev] = r
	}
	if err := writeFile(filepath.Join(dir, indexFile), b); err != nil {
		return err
	}
	for rev := range c.recs {
		if !used[rev] {
			stale = append(stale, rev)
		}
	}
	for _, rev := range stale { // the index no longer names them
		delete(c.recs, rev)
		_ = os.Remove(t.recordPath(st.Run, rev)) // a file left behind is only space
	}
	return nil
}

func (t *table) cached(id journal.RunID) *cached {
	c := t.cache[id]
	if c == nil {
		c = &cached{recs: map[int64]*journal.Stored{}}
		t.cache[id] = c
	}
	return c
}

func (t *table) recordPath(id journal.RunID, rev int64) string {
	return filepath.Join(t.runDir(id), recordsDir, strconv.FormatInt(rev, 10)+".json")
}

func (t *table) records(id journal.RunID, revs []int64) ([]*journal.Stored, error) {
	var out []*journal.Stored
	for _, rev := range revs {
		r, err := t.record(id, rev)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func (t *table) record(id journal.RunID, rev int64) (*journal.Stored, error) {
	c := t.cached(id)
	if r := c.recs[rev]; r != nil {
		return r, nil
	}
	b, err := os.ReadFile(t.recordPath(id, rev))
	if err != nil {
		return nil, fmt.Errorf("filestore: run %s: %w", id, err)
	}
	r := &journal.Stored{}
	if err := json.Unmarshal(b, r); err != nil {
		return nil, fmt.Errorf("filestore: run %s, record file %d: %w", id, rev, err)
	}
	c.recs[rev] = r
	return r, nil
}

// writeFile replaces a file in one rename, after its bytes are on the disk.
func writeFile(path string, b []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}
