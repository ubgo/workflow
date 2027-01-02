package sqlstore

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/ubgo/workflow/journal"
)

// core is a run's state blob: the run without its records, which are rows
// of their own (recordsTable), named here by rev in the places they hold.
type core struct {
	State   journal.RunState `json:"state"`
	Calls   map[string]int64 `json:"calls,omitempty"`
	Signals []int64          `json:"signals,omitempty"`
	Past    [][]int64        `json:"past,omitempty"`
}

// prunedState is the state blob of a pruned run whose key is kept: what tells a
// repeat of its start from another request under the key.
type prunedState struct {
	InputFP string `json:"input_fp,omitempty"`
}

// split returns st's blob and every record it holds, by rev. Two places
// holding one rev must hold the same version.
func split(st *journal.RunState) ([]byte, map[int64]*journal.Stored, error) {
	recs := map[int64]*journal.Stored{}
	add := func(s *journal.Stored) (int64, error) {
		if old := recs[s.Rev]; old != nil && old != s {
			a, _ := json.Marshal(old)
			b, _ := json.Marshal(s)
			if !bytes.Equal(a, b) {
				return 0, fmt.Errorf("sqlstore: run %s holds two versions of rev %d", st.Run, s.Rev)
			}
		}
		recs[s.Rev] = s
		return s.Rev, nil
	}
	c := core{State: *st}
	c.State.Calls, c.State.Signals, c.State.Past = nil, nil, nil
	if len(st.Calls) > 0 {
		c.Calls = make(map[string]int64, len(st.Calls))
	}
	for k, s := range st.Calls {
		rev, err := add(s)
		if err != nil {
			return nil, nil, err
		}
		c.Calls[k] = rev
	}
	for _, s := range st.Signals {
		rev, err := add(s)
		if err != nil {
			return nil, nil, err
		}
		c.Signals = append(c.Signals, rev)
	}
	for _, p := range st.Past {
		revs := make([]int64, 0, len(p.Records))
		for _, s := range p.Records {
			rev, err := add(s)
			if err != nil {
				return nil, nil, err
			}
			revs = append(revs, rev)
		}
		c.Past = append(c.Past, revs)
		cp := *p
		cp.Records = nil
		c.State.Past = append(c.State.Past, &cp)
	}
	b, err := json.Marshal(c)
	return b, recs, err
}

// join is the inverse of split: the run from its blob and its records.
func join(blob []byte, recs map[int64]*journal.Stored) (*journal.RunState, error) {
	c, err := decode(blob)
	if err != nil {
		return nil, err
	}
	return c.join(recs)
}

// decode reads a state blob; the records it names are still to be joined.
func decode(blob []byte) (*core, error) {
	c := &core{}
	return c, json.Unmarshal(blob, c)
}

// saved reports whether the run ever saved a record: each takes a rev of its
// own, so at rev 0 it has no record row.
func (c *core) saved() bool { return c.State.Rev > 0 }

// join puts the records in their places. One that is missing is an error.
func (c *core) join(recs map[int64]*journal.Stored) (*journal.RunState, error) {
	st := &c.State
	used := map[int64]bool{}
	find := func(rev int64) (*journal.Stored, error) { // a rev held in two places gets a copy in the second, as split found it
		s := recs[rev]
		if s == nil {
			return nil, fmt.Errorf("sqlstore: run %s: record rev %d is missing", st.Run, rev)
		}
		if used[rev] {
			cp := *s
			return &cp, nil
		}
		used[rev] = true
		return s, nil
	}
	if len(c.Calls) > 0 {
		st.Calls = make(map[string]*journal.Stored, len(c.Calls))
	}
	for k, rev := range c.Calls {
		s, err := find(rev)
		if err != nil {
			return nil, err
		}
		st.Calls[k] = s
	}
	for _, rev := range c.Signals {
		s, err := find(rev)
		if err != nil {
			return nil, err
		}
		st.Signals = append(st.Signals, s)
	}
	if len(c.Past) != len(st.Past) {
		return nil, fmt.Errorf("sqlstore: run %s: %d past stretches, %d record lists", st.Run, len(st.Past), len(c.Past))
	}
	for i, revs := range c.Past {
		for _, rev := range revs {
			s, err := find(rev)
			if err != nil {
				return nil, err
			}
			st.Past[i].Records = append(st.Past[i].Records, s)
		}
	}
	return st, nil
}
