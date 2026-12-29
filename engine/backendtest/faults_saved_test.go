package backendtest_test

import (
	"bytes"
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// savedFaults lose the saved fields that say what of a run stands or may.
var savedFaults = []fault{
	{"a settle loses that a try may have acted", []string{"saved/a-jobs-try-that-may-have-acted"}, settled(func(s *journal.Settlement) { s.BodyUnsure = false })},
	{"a give-back loses that its pass may have acted", []string{"saved/a-jobs-try-that-may-have-acted"}, settled(func(s *journal.Settlement) { s.BodyUnsure = s.BodyUnsure && !s.Abandon })},
	{"a row does not say that a job may have acted", []string{"saved/a-jobs-try-that-may-have-acted"}, row(func(r *engine.RunRow) { r.BodyUnsure = false })},
	{"every failed try may have acted", []string{"saved/a-jobs-try-that-may-have-acted"}, settled(func(s *journal.Settlement) {
		s.BodyUnsure = s.BodyUnsure || s.Status == journal.RunFailed
		s.BodyDefinite = false
	})},
	{"a settle loses that the job read its key", []string{"saved/a-job-that-read-its-key"}, settled(func(s *journal.Settlement) { s.BodyKeyed = false })},
	{"every job is taken to have read its key", []string{"saved/a-job-that-read-its-key"}, settled(func(s *journal.Settlement) { s.BodyKeyed = true })},
	{"a call loses that a try of it may have acted", []string{"saved/a-call-that-may-have-acted-or-has-no-effect"}, puts(func(r *journal.Record) { r.Unsure = false })},
	{"a call loses that it has no effect", []string{"saved/a-call-that-may-have-acted-or-has-no-effect"}, puts(func(r *journal.Record) { r.NoEffect = false })},
	{"a pass that ran no body counts as one", []string{"saved/a-pass-that-never-began-its-body"}, settled(func(s *journal.Settlement) { s.Unbegun = false })},
	{"a pass that ran a body counts as none", []string{"saved/a-pass-that-never-began-its-body"}, settled(func(s *journal.Settlement) { s.Unbegun = true })},
	{"an end says that nothing stands though it may", []string{"saved/a-jobs-try-that-may-have-acted", "saved/a-call-that-may-have-acted-or-has-no-effect"}, ended(`"Status":"failed"`, `"Status":"failed","NoEffect":true`)},
	{"an end never says that nothing stands", []string{"saved/a-job-that-read-its-key", "saved/a-pass-that-never-began-its-body"}, ended(`"NoEffect":true`, `"NoEffect":false`)},
	{"the history loses the body", []string{"saved/an-ended-generations-body-and-counts"}, past(func(s *journal.Stretch) { s.BodyKey, s.BodyEnd = "", "" })},
	{"the history loses that the body read its key", []string{"saved/an-ended-generations-body-and-counts"}, past(func(s *journal.Stretch) { s.BodyKeyed = false })},
	{"the history loses whether the body saved a call", []string{"saved/an-ended-generations-body-and-counts"}, past(func(s *journal.Stretch) { s.Called = false })},
	{"the history loses the counts its requests ran under", []string{"saved/an-ended-generations-body-and-counts"}, past(func(s *journal.Stretch) { s.Declines = nil })},
	{"the marks lose what was settled", []string{"saved/what-an-operator-settled-owes-a-new-key"}, always(on{view: func(v *journal.View) {
		eachRecord(v, func(r *journal.Record) {
			for i := range r.Compensation {
				r.Compensation[i].Was = ""
			}
		})
	}})},
	{"the marks lose their attempt", []string{"saved/what-an-operator-settled-owes-a-new-key"}, always(on{view: func(v *journal.View) {
		eachRecord(v, func(r *journal.Record) {
			for i := range r.Compensation {
				r.Compensation[i].Attempt = 0
			}
		})
	}})},
	{"a refund owed a new key keeps its old one", []string{"saved/what-an-operator-settled-owes-a-new-key"}, row(func(r *engine.RunRow) { r.Declines = nil })},
	{"a run forgets when it last acted", []string{"saved/a-refund-made-while-the-child-still-acted"}, always(on{view: func(v *journal.View) { v.LastPass = time.Time{} }})},
	{"a refund forgets when it was made", []string{"saved/a-refund-made-while-the-child-still-acted"}, always(on{view: func(v *journal.View) {
		eachRecord(v, func(r *journal.Record) { r.Started = time.Time{} })
	}})},
	{"a yes to a second charge is forgotten", []string{"child/a-new-one-asks-what-stands-of-the-old-one"}, always(on{view: func(v *journal.View) { v.Accepted = nil }})},
	{"a claim answers the first dead run only", []string{"saved/a-claim-answers-every-dead-run"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r engine.ClaimRequest) ([]engine.Claimed, []journal.Change, error) {
			cs, ch, err := b.Claim(ctx, r)
			return cs, ch[:min(1, len(ch))], err
		}}
	}},
	{"a renewal is answered and not kept", []string{"saved/a-claim-answers-every-dead-run"}, func(b *memory.Backend) on {
		return on{renew: func(context.Context, workflow.RunID, journal.Lease, time.Duration) (bool, error) { return false, nil }}
	}},
}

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

// ended changes the text of the ends a parent reads.
func ended(old, text string) func(*memory.Backend) on {
	return always(on{snapshot: func(s *journal.Snapshot) {
		for i, r := range s.Records {
			if r.Kind == journal.KindSignal {
				s.Records[i].Output = bytes.Replace(r.Output, []byte(old), []byte(text), 1)
			}
		}
	}})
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
