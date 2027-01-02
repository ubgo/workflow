package journal

import (
	"context"
	"testing"
	"time"
)

// MemoryJournal gives back what a store on disk would: a text that JSON changes reads
// changed here too, wherever it came in, so a test with it sees the difference.
func TestMemoryJournalGivesBackWhatJSONMakes(t *testing.T) {
	const raw, saved = "refus\xe9\xe9", "refus\uFFFD\uFFFD"
	ctx, m := context.Background(), NewMemoryJournal()
	b, err := m.Begin(ctx, BeginRequest{Run: "r", Flow: "f", Input: []byte("1"), Inline: true, Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Put(ctx, "r", b.Lease, Record{Key: "a#0", ID: "a", Kind: KindRun, Status: StatusRetry, Input: []byte(raw),
		Err: &SavedError{Msg: raw}, TryErrs: []SavedError{{Msg: raw}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Deliver(ctx, "r", Record{ID: "s", Writer: raw, Output: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	snap, err := m.Snapshot(ctx, "r")
	if err != nil || len(snap.Records) != 2 {
		t.Fatalf("setting: %+v, %v", snap.Records, err)
	}
	if r := snap.Records[0]; r.Err.Msg != saved || r.TryErrs[0].Msg != saved {
		t.Errorf("the call reads %q and %q, want %q", r.Err.Msg, r.TryErrs[0].Msg, saved)
	}
	if got := snap.Records[1].Writer; got != saved {
		t.Errorf("the signal reads %q, want %q", got, saved)
	}
	if in, err := m.Input(ctx, "r", "a#0"); err != nil || string(in) != raw {
		t.Errorf("the input reads %q, %v; it is bytes, want them as they were", in, err)
	}
	if _, err := m.Settle(ctx, b.Lease, Settlement{Run: "r", Status: RunFailed, Err: &SavedError{Msg: raw}}); err != nil {
		t.Fatal(err)
	}
	if v, err := m.View(ctx, "r"); err != nil || v.Err == nil || v.Err.Msg != saved {
		t.Errorf("the run failed with %+v, %v; want the text %q", v.Err, err, saved)
	}
}
