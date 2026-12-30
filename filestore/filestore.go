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
// leaves the run as it was before the write or after it, never between. A
// write that changes several runs (a parent and its children) first puts all
// their new indexes in one file, .commit, which the next one to come finishes.
//
// One process runs a run at a time: a lock file per run is held from the
// moment the run is taken until it is given back, and the system drops it when
// the process dies. Any process may deliver a signal meanwhile. Nothing here
// fires a timer: a run that sleeps goes on when somebody runs it again.
//
// The store needs the file locks of a Unix system (Linux, macOS, the BSDs). On
// Windows it takes no run and saves none: both return an error.
package filestore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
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

func (t *table) runs() ([]journal.RunID, error) {
	entries, err := os.ReadDir(t.dir)
	if err != nil {
		return nil, err
	}
	var out []journal.RunID
	var damaged []string
	var errs []error
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		var x index
		b, err := os.ReadFile(filepath.Join(t.dir, e.Name(), indexFile))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err == nil {
			err = json.Unmarshal(b, &x)
		}
		if err != nil {
			damaged = append(damaged, e.Name())
			errs = append(errs, fmt.Errorf("filestore: %s: %w", e.Name(), err))
			continue
		}
		out = append(out, x.Run)
	}
	slices.Sort(out)
	if len(damaged) > 0 {
		return out, &DamagedError{Folders: damaged, Err: errors.Join(errs...)}
	}
	return out, nil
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

const (
	indexFile  = "run.json"
	recordsDir = "records"
	holdFile   = "held" // locked while a process runs the run
	storeLock  = ".lock"
	commitFile = ".commit" // the new indexes of a write that changes several runs
	maxName    = 200       // of a folder's name; a longer run id is hashed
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
	held  map[journal.RunID]*hold
	cache map[journal.RunID]*cached

	unsynced string // the folder of a write whose rename may not be on the disk yet

	rename func(from, to string) error // os.Rename; a test makes it fail
}

// hold is a run's lock file while this process has the run: during a Begin,
// and then until the latest lease it gave is settled.
type hold struct {
	file   *os.File
	begins int           // Begins on their way
	lease  journal.Lease // the latest one given
}

// cached are the record files this process read or wrote. A file never
// changes once it is written, so they stay true whatever other processes do,
// until somebody deletes the folder and the run is made anew.
type cached struct {
	made string // the run's first instance, an id made with it
	recs map[int64]*journal.Stored
}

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

// Update implements journal.Table: one writer at a time in the whole folder,
// for the length of one change.
func (t *table) Update(_ context.Context, fn func(journal.Tx) error) error {
	return t.locked(func() error {
		x := &tx{t: t, runs: map[journal.RunID]*open{}}
		err := fn(x)
		if err == nil {
			err = x.save()
		}
		if err != nil {
			for id := range x.runs { // what it held may never have reached the disk
				delete(t.cache, id)
			}
		}
		return err
	})
}

// locked runs fn while nothing else reads or writes the folder, with every
// earlier write finished.
func (t *table) locked(fn func() error) error {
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
	if t.unsynced != "" {
		if err := syncDir(t.unsynced); err != nil {
			return fmt.Errorf("filestore: an earlier write is not safely on the disk: %w", err)
		}
		t.unsynced = ""
	}
	if err := t.recover(); err != nil {
		return err
	}
	return fn()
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
	x.t.of(&st)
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

// save writes every run that changed: the record files first, which nothing
// names yet, then the indexes. One index is one rename. Several go into the
// commit file first, and its rename is the moment the write happened: from
// then on it is finished, by this Update or by the next.
func (x *tx) save() error {
	c := commit{Indexes: map[journal.RunID]json.RawMessage{}}
	for _, id := range x.order {
		o := x.runs[id]
		b, err := x.t.prepare(o.st, o.before)
		if err != nil {
			return err
		}
		if b != nil {
			c.Indexes[id] = b
		}
	}
	if len(c.Indexes) > 1 {
		b, err := json.Marshal(c)
		if err != nil {
			return err
		}
		if err := x.t.put(filepath.Join(x.t.dir, commitFile), b); err != nil {
			return err
		}
		if x.t.finish(c) != nil {
			return nil // it is written: the next Update finishes it, or says why it cannot
		}
	} else {
		for id, b := range c.Indexes {
			if err := x.t.put(filepath.Join(x.t.runDir(id), indexFile), b); err != nil {
				return err
			}
			if syncDir(x.t.runDir(id)) != nil {
				x.t.unsynced = x.t.runDir(id) // it is written: the next Update syncs it first, or says why it cannot
				return nil                    // the old index may come back after a power loss: its record files stay
			}
		}
	}
	for id := range c.Indexes {
		x.t.sweep(x.runs[id].st)
	}
	return nil
}

// commit is the new indexes of one write.
type commit struct {
	Indexes map[journal.RunID]json.RawMessage `json:"indexes"`
}

// recover finishes a write whose process died, or whose disk failed, between
// two indexes.
func (t *table) recover() error {
	b, err := os.ReadFile(filepath.Join(t.dir, commitFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	var c commit
	if err == nil {
		err = json.Unmarshal(b, &c)
	}
	if err == nil {
		err = t.finish(c)
	}
	if err != nil {
		return fmt.Errorf("filestore: finishing an earlier write: %w", err)
	}
	return nil
}

// finish puts a commit file's indexes in place and removes it. Until it is
// gone no Update goes on, so it never writes over a newer index.
func (t *table) finish(c commit) error {
	if err := syncDir(t.dir); err != nil { // no index before the commit file is sure to last
		return err
	}
	if err := t.replace(c); err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(t.dir, commitFile)); err != nil {
		return err
	}
	return syncDir(t.dir)
}

func (t *table) replace(c commit) error {
	for _, id := range slices.Sorted(maps.Keys(c.Indexes)) {
		if err := t.writeFile(filepath.Join(t.runDir(id), indexFile), c.Indexes[id]); err != nil {
			return err
		}
	}
	return nil
}

// prepare writes the record files a run's new index names, and returns the
// index, nil when nothing changed.
func (t *table) prepare(st *journal.RunState, before []byte) ([]byte, error) {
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
	if err != nil || string(b) == string(before) {
		return nil, err
	}
	dir := t.runDir(st.Run)
	c := t.of(st)
	made := before == nil
	if err := os.MkdirAll(filepath.Join(dir, recordsDir), 0o755); err != nil {
		return nil, err
	}
	wrote := false
	for _, r := range recs {
		if c.recs[r.Rev] != nil {
			continue
		}
		rb, err := json.Marshal(r)
		if err != nil {
			return nil, err
		}
		if err := t.put(t.recordPath(st.Run, r.Rev), rb); err != nil {
			return nil, err
		}
		c.recs[r.Rev], wrote = r, true
	}
	if wrote {
		if err := syncDir(filepath.Join(dir, recordsDir)); err != nil {
			return nil, err
		}
	}
	if made { // the run's folder itself must last
		if err := errors.Join(syncDir(dir), syncDir(t.dir)); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// sweep removes the record files a run's index no longer names. One left
// behind is only space.
func (t *table) sweep(st *journal.RunState) {
	used := map[int64]bool{}
	for _, c := range st.Calls {
		used[c.Rev] = true
	}
	for _, s := range st.Signals {
		used[s.Rev] = true
	}
	for _, p := range st.Past {
		for _, r := range p.Records {
			used[r.Rev] = true
		}
	}
	c := t.cached(st.Run)
	for rev := range c.recs {
		if !used[rev] {
			delete(c.recs, rev)
			_ = os.Remove(t.recordPath(st.Run, rev))
		}
	}
}

// of is the cache of this very run, and not of one deleted under its name.
func (t *table) of(st *journal.RunState) *cached {
	c := t.cached(st.Run)
	if c.made != st.FirstInstance {
		c.made = st.FirstInstance
		clear(c.recs)
	}
	return c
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

// writeFile replaces a file in one rename, and returns when both the bytes and
// the rename are on the disk.
func (t *table) writeFile(path string, b []byte) error {
	if err := t.put(path, b); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

// put replaces a file in one rename, after its bytes are on the disk.
func (t *table) put(path string, b []byte) error {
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
		err = t.rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}

// syncDir puts a folder's renames on the disk: without it a power cut can
// take back a write that was reported as done.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
