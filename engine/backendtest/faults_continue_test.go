package backendtest_test

import (
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var continueFaults = []fault{
	{"a continue is a plain requeue", []string{"continue/starts-the-next-generation", "continue/late-child-end-is-history", "view/whole-run"},
		settled(func(s *journal.Settlement) { s.Continue = nil })},
	{"ContinueFrom is ignored", []string{"continue/moves-only-to-a-body-that-opted-in"}, served(func(v *backend.ServedVersion) { v.ContinueFrom = 0 })},
	{"every body opted in to continued runs", []string{"continue/moves-only-to-a-body-that-opted-in"}, served(func(v *backend.ServedVersion) { v.ContinueFrom = 1 })},
}
