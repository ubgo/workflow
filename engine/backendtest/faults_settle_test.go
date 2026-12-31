package backendtest_test

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var settleFaults = []fault{
	{"a run's output is lost", []string{"settle/keeps-every-field"}, row(func(r *backend.RunRow) { r.Output = nil })},
	{"a run's error is lost", []string{"settle/keeps-every-field"}, row(func(r *backend.RunRow) { r.Err = nil })},
	{"a run's progress is lost", []string{"settle/keeps-every-field"}, settled(func(s *journal.Settlement) { s.Progress = nil })},
	{"a row does not name the codec of the progress", []string{"settle/keeps-every-field"}, row(func(r *backend.RunRow) { r.ProgressCodec = "" })},
	{"a row does not say what the run waits for", []string{"settle/keeps-every-field"}, row(func(r *backend.RunRow) { r.Waits = nil })},
	{"a wait's deadline is lost", []string{"settle/waits-until-its-time", "settle/keeps-every-field", "settle/a-snooze-ends-at-the-timeout", callTimeoutCase}, settled(func(s *journal.Settlement) {
		if s.Status == journal.RunWaiting && s.Waits != nil {
			s.DueAt = time.Time{}
		}
	})},
	{"a give-back's due time is ignored", []string{"settle/give-back-with-a-delay"}, settled(func(s *journal.Settlement) {
		if s.Abandon {
			s.DueAt = time.Time{}
		}
	})},
	{"a signal makes a run given back due", []string{"settle/give-back-with-a-delay"}, settled(func(s *journal.Settlement) {
		if s.Abandon && !s.DueAt.IsZero() {
			s.Abandon, s.Status = false, journal.RunWaiting
		}
	})},
	{"a give-back counts as a lost worker", []string{"settle/give-back-with-a-delay"}, always(on{snapshot: func(s *journal.Snapshot) {
		for i := range s.Records {
			s.Records[i].Reclaims++
		}
	}})},
	{"a signal makes a job's next try due", []string{"settle/retry-waits-for-its-time"}, settled(func(s *journal.Settlement) {
		if s.Status == journal.RunQueued && s.Continue == nil {
			s.Status = journal.RunWaiting
		}
	})},
	{"a cancel request beats a finished pass", []string{"settle/done-wins-over-a-cancel-request"}, func(b *memory.Backend) on {
		return on{settled: func(s *journal.Settlement) {
			if r, _ := b.Get(context.Background(), workflow.RunRef{ID: s.Run}); r.CancelAsked && s.Status == journal.RunDone {
				s.Status = journal.RunCancelled
			}
		}}
	}},
	{"a run ends when the engine says it did", []string{"settle/commit-time"}, func(*memory.Backend) on {
		said := map[workflow.RunID]time.Time{}
		return on{settled: func(s *journal.Settlement) { said[s.Run] = s.Now }, row: func(r *backend.RunRow) {
			if !r.Ended.IsZero() {
				r.Ended = said[r.ID]
			}
		}}
	}},
}
