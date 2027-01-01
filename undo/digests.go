package undo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// runDigests holds, for the target and every child the plan read, a digest of
// what the run held then: its first instance, which a new run with an old id does
// not have, its status, generation and attempt, and every record's key, status,
// order and tries. A resume that ends where it began
// still adds or changes records, so it changes the digest.
type runDigests map[journal.RunID]string

// digestOf is the digest of one run.
func digestOf(v journal.View) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s|%s|%d|%d|%d|%d|%s|%s|%d|%d\n", v.FirstInstance, v.Status, v.Generation, v.Attempt, len(v.Past), len(v.Children), v.BodyKey, v.BodyEnd, v.BodyTries, v.LastPass.UnixNano())
	put := func(rs []journal.Record) {
		fmt.Fprintf(h, "%d\n", len(rs))
		for _, r := range rs {
			fmt.Fprintf(h, "%q|%s|%d|%d|%d|%t\n", r.Key, r.Status, r.Seq, r.Tries, r.Snoozes, r.Definite)
		}
	}
	put(v.Records)
	for _, s := range v.Past {
		put(s.Records)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// checkUnchanged refuses when a run that the plan read moved since (a reset or
// resume of the target or of a child): the plan may no longer match its effects.
func checkUnchanged(ctx context.Context, store journal.InlineStore, digests runDigests) error {
	for _, run := range slices.Sorted(maps.Keys(digests)) {
		v, err := store.View(ctx, run)
		if err != nil {
			return err
		}
		if digestOf(v) != digests[run] {
			return fmt.Errorf("%w: run %s changed while it was undone (now %s, generation %d, attempt %d); call Run again", ErrNotStopped, run, v.Status, v.Generation, v.Attempt)
		}
	}
	return nil
}
