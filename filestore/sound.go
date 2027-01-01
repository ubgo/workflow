package filestore

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// readIndex reads a run.json. A person may have edited it, so what is JSON and still no
// index of a run is an error too: the rules of package journal count on what is checked
// here.
func readIndex(b []byte) (index, error) {
	var ix index
	if err := json.Unmarshal(b, &ix); err != nil {
		return ix, err
	}
	if ix.Run == "" || ix.Instance == "" || ix.FirstInstance == "" || ix.Generation < 1 || ix.Attempt < 1 {
		return ix, errors.New("it does not say which run it is, or in which generation and attempt")
	}
	switch s := ix.Status; {
	case s.Stopped(), s == journal.RunQueued, s == journal.RunRunning, s == journal.RunWaiting:
	default:
		return ix, fmt.Errorf("there is no status %q", s)
	}
	if len(ix.Past) != len(ix.PastRevs) {
		return ix, fmt.Errorf("it has %d old attempts, and the record files of %d", len(ix.Past), len(ix.PastRevs))
	}
	for i, p := range ix.Past {
		if p == nil {
			return ix, fmt.Errorf("its old attempt %d is empty", i+1)
		}
	}
	for _, call := range slices.Sorted(maps.Keys(ix.Groups)) {
		if ix.Groups[call] == nil {
			return ix, fmt.Errorf("the group of call %s is empty", call)
		}
	}
	return ix, nil
}

// readRecord reads record file rev.
func readRecord(b []byte, rev int64) (*journal.Stored, error) {
	r := &journal.Stored{}
	if err := json.Unmarshal(b, r); err != nil {
		return nil, err
	}
	if r.Rev != rev || r.Record.Key == "" {
		return nil, fmt.Errorf("it holds record %d of call %q", r.Rev, r.Record.Key)
	}
	return r, nil
}

// readCommit reads the commit file. It says no more of each index than whose it is: a
// newer release may have written it, and that one reads it.
func readCommit(b []byte) (commit, error) {
	var c commit
	if err := json.Unmarshal(b, &c); err != nil {
		return c, err
	}
	if len(c.Indexes) == 0 {
		return c, errors.New("it names no run")
	}
	for _, id := range slices.Sorted(maps.Keys(c.Indexes)) {
		var of struct {
			Run journal.RunID `json:"run"`
		}
		if err := json.Unmarshal(c.Indexes[id], &of); err != nil {
			return c, fmt.Errorf("run %s: %w", id, err)
		}
		if of.Run != id {
			return c, fmt.Errorf("under run %s it has run %q", id, of.Run)
		}
	}
	return c, nil
}
