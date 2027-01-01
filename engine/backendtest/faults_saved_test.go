package backendtest_test

import (
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// puts changes every record a pass saves.
func puts(change func(*journal.Record)) func(*memory.Backend) on {
	return func(b *memory.Backend) on {
		return on{put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
			for i := range recs {
				change(&recs[i])
			}
			return b.Put(ctx, id, l, recs...)
		}}
	}
}

// past changes every ended stretch a view shows.
func past(change func(*journal.Stretch)) func(*memory.Backend) on {
	return always(on{view: func(v *journal.View) {
		for i := range v.Past {
			change(&v.Past[i])
		}
	}})
}

func eachRecord(v *journal.View, change func(*journal.Record)) {
	for i := range v.Records {
		change(&v.Records[i])
	}
	for _, s := range v.Past {
		for i := range s.Records {
			change(&s.Records[i])
		}
	}
}

var savedFaults = []fault{
	{"a settle loses that a try may have acted", []string{"saved/a-jobs-try-that-may-have-acted"}, settled(func(s *journal.Settlement) { s.BodyUnsure = false })},
	{"a give-back loses that its pass may have acted", []string{"saved/a-jobs-try-that-may-have-acted"}, settled(func(s *journal.Settlement) { s.BodyUnsure = s.BodyUnsure && !s.Abandon })},
	{"a row does not say that a job may have acted", []string{"saved/a-jobs-try-that-may-have-acted"}, row(func(r *backend.RunRow) { r.BodyUnsure = false })},
	{"every failed try may have acted", []string{"saved/a-jobs-try-that-may-have-acted"}, settled(func(s *journal.Settlement) {
		s.BodyUnsure = s.BodyUnsure || s.Status == journal.RunFailed
		s.BodyDefinite = false
	})},
	{"an end says that nothing stands though it may", []string{"saved/a-jobs-try-that-may-have-acted", "saved/a-call-that-may-have-acted-or-has-no-effect"}, ended(`"Status":"failed"`, `"Status":"failed","NoEffect":true`)},
	{"a settle loses that the job read its key", []string{"saved/a-job-that-read-its-key"}, settled(func(s *journal.Settlement) { s.BodyKeyed = false })},
	{"every job is taken to have read its key", []string{"saved/a-job-that-read-its-key"}, settled(func(s *journal.Settlement) { s.BodyKeyed = true })},
	{"an end never says that nothing stands", []string{"saved/a-job-that-read-its-key", "saved/a-pass-that-never-began-its-body"}, ended(`"NoEffect":true`, `"NoEffect":false`)},
	{"a call loses that a try of it may have acted", []string{"saved/a-call-that-may-have-acted-or-has-no-effect"}, puts(func(r *journal.Record) { r.Unsure = false })},
	{"a call loses that its key got no answer", []string{"saved/a-call-that-may-have-acted-or-has-no-effect"}, puts(func(r *journal.Record) { r.KeyUse = "" })},
	{"a call loses that it has no effect", []string{"saved/a-call-that-may-have-acted-or-has-no-effect"}, puts(func(r *journal.Record) { r.NoEffect = false })},
	{"a pass that ran no body counts as one", []string{"saved/a-pass-that-never-began-its-body"}, settled(func(s *journal.Settlement) { s.Unbegun = false })},
	{"a pass that ran a body counts as none", []string{"saved/a-pass-that-never-began-its-body"}, settled(func(s *journal.Settlement) { s.Unbegun = true })},
	{"the history loses the body", []string{"saved/an-ended-generations-body-and-counts"}, past(func(s *journal.Stretch) { s.BodyKey, s.BodyEnd = "", "" })},
	{"the history loses that the body read its key", []string{"saved/an-ended-generations-body-and-counts"}, past(func(s *journal.Stretch) { s.BodyKeyed = false })},
	{"the history loses whether the body saved a call", []string{"saved/an-ended-generations-body-and-counts"}, past(func(s *journal.Stretch) { s.Called = false })},
	{"the history loses the counts its requests ran under", []string{"saved/an-ended-generations-body-and-counts"}, past(func(s *journal.Stretch) { s.Declines = nil })},
	{"a pass is not told what it gave back", []string{"saved/what-was-given-back-is-owed-again"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.Owed = nil }})},
	{"a pass is not told what an older attempt did", []string{"saved/what-an-older-attempt-did-is-told"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.Stood = nil }})},
	{"a pass is not told which action an older attempt used", []string{"saved/what-an-older-attempt-did-is-told"}, always(on{claimed: stood(func(s *journal.StoodCall) { s.Action = "" })})},
	{"a pass is not told that an older attempt sent no key", []string{"saved/what-an-older-attempt-did-is-told"}, always(on{claimed: stood(func(s *journal.StoodCall) { s.NoKey = false })})},
	{"a refund loses what it gave back", []string{"saved/what-was-given-back-is-owed-again", "child/goes-no-further-after-a-refund"}, puts(func(r *journal.Record) { r.Compensates = "" })},
	{"a claim answers the first dead run only", []string{"saved/a-claim-answers-every-dead-run"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			cs, ch, err := b.Claim(ctx, r)
			return cs, ch[:min(1, len(ch))], err
		}}
	}},
	{"a claim names the runs the claim before it ended", []string{"saved/a-claim-answers-every-dead-run"}, func(b *memory.Backend) on {
		var last []journal.Change
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			cs, ch, err := b.Claim(ctx, r)
			if len(ch) == 0 { // only a claim that ends no run itself
				return cs, last, err
			}
			last = ch
			return cs, ch, err
		}}
	}},
	{"a renewal is answered and not kept", []string{"saved/a-claim-answers-every-dead-run"}, func(b *memory.Backend) on {
		return on{renew: func(context.Context, workflow.RunID, journal.Lease, time.Duration) (bool, error) { return false, nil }}
	}},
	{"a run forgets when it last acted", []string{"saved/a-refund-made-while-the-child-still-acted"}, always(on{view: func(v *journal.View) { v.LastPass = time.Time{} }})},
	{"a refund forgets when it was made", []string{"saved/a-refund-made-while-the-child-still-acted"}, always(on{view: func(v *journal.View) {
		eachRecord(v, func(r *journal.Record) { r.Started = time.Time{} })
	}})},
	{"a refund ends when the host says it did", []string{"saved/a-refund-is-over-by-the-clock-of-the-store"}, func(b *memory.Backend) on {
		said := map[string]time.Time{}
		return on{
			put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
				for _, r := range recs {
					said[r.Key] = r.Ended
				}
				return b.Put(ctx, id, l, recs...)
			},
			view: func(v *journal.View) {
				eachRecord(v, func(r *journal.Record) {
					if r.Compensates != "" {
						r.Ended = said[r.Key]
					}
				})
			},
		}
	}},
	{"a refund saved again ends again", []string{"saved/a-refund-is-over-by-the-clock-of-the-store"}, func(b *memory.Backend) on {
		var writes time.Duration
		return on{
			put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
				writes++
				return b.Put(ctx, id, l, recs...)
			},
			view: func(v *journal.View) {
				eachRecord(v, func(r *journal.Record) {
					if r.Compensates != "" && !r.Ended.IsZero() {
						r.Ended = r.Ended.Add(writes * time.Millisecond)
					}
				})
			},
		}
	}},
}

// stood changes each call of an older attempt that a pass is told of.
func stood(change func(*journal.StoodCall)) func(*backend.Claimed) {
	return func(c *backend.Claimed) {
		c.Begun.Stood = slices.Clone(c.Begun.Stood)
		for i := range c.Begun.Stood {
			change(&c.Begun.Stood[i])
		}
	}
}
