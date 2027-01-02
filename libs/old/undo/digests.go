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

// runDigests holds, for the target and every child the plan read, a digest of what
// the run held then: its first instance, which a new run with an old id does not
// have, its status, generation and attempt, and every record's key, status, order and
// tries. A resume that ends where it began still adds or changes records, so it
// changes the digest. A cancel of a run that had stopped does no work, so it changes
// none (statusOf, recordsOf).
type runDigests map[journal.RunID]string

// digestOf is the digest of one run.
func digestOf(v journal.View) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s|%s|%d|%d|%d|%s|%s|%d|%d\n", v.FirstInstance, statusOf(v), v.Generation, v.Attempt, len(v.Children), v.BodyKey, v.BodyEnd, v.BodyTries, v.LastPass.UnixNano())
	put := func(rs []journal.Record) {
		rs = recordsOf(rs)
		fmt.Fprintf(h, "%d\n", len(rs))
		for _, r := range rs {
			fmt.Fprintf(h, "%q|%s|%d|%d|%d|%t\n", r.Key, r.Status, r.Seq, r.Tries, r.Snoozes, r.Definite)
		}
	}
	put(v.Records)
	for _, s := range v.Past {
		if len(recordsOf(s.Records)) == 0 { // a late end alone makes such a stretch too
			continue
		}
		fmt.Fprintf(h, "%d|%d\n", s.Generation, s.Attempt)
		put(s.Records)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// statusOf is the status of a run for its digest. One that failed or stopped as changed
// becomes cancelled without any work: the cancel is all that happened. Every other way out of
// these two goes through a pass or a reset, which the digest shows, but for a resume that is
// cancelled before its pass: that did no work either.
func statusOf(v journal.View) journal.RunStatus {
	switch v.Status {
	case journal.RunFailed, journal.RunChanged:
		return journal.RunCancelled
	}
	return v.Status
}

// recordsOf are the records without the ends that the library sends from a child to its parent:
// a child that stood changed sends one when it is cancelled. The digest of the child says
// what the child did, and a pass that takes the end leaves a record of its own.
func recordsOf(rs []journal.Record) []journal.Record {
	return slices.DeleteFunc(slices.Clone(rs), func(r journal.Record) bool {
		_, internal := journal.AddressOf(r.ID)
		return r.Kind == journal.KindSignal && internal
	})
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
