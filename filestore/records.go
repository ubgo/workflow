package filestore

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/ubgo/workflow/journal"
)

// cached are the record files this process read or wrote. A file never
// changes once it is written, so they stay true whatever other processes do,
// until somebody deletes the folder and the run is made anew.
type cached struct {
	made string // the run's first instance, an id made with it
	recs map[int64]*journal.Stored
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
	if err := os.MkdirAll(filepath.Join(dir, recordsDir), 0o700); err != nil {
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
