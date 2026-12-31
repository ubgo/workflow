package workflow

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// The end of a child that an older release saved does not say what the child left.
// A parent does not believe its mark, and no retry starts the child again.
func TestAChildEndThatDoesNotSayWhatIsLeft(t *testing.T) {
	for name, c := range map[string]struct {
		end  journal.ChildEnd
		want bool
	}{
		"says nothing of it": {journal.ChildEnd{}, false},
		"left nothing":       {journal.ChildEnd{NothingLeft: true}, true},
		"had no effect":      {journal.ChildEnd{NoEffect: true}, true},
		"is a definite no":   {journal.ChildEnd{Definite: true}, true},
	} {
		c.end.Status, c.end.Err, c.end.Code = journal.RunFailed, "no such address", "permanent"
		err := callError(nil, journal.Record{Key: "ship#0", Err: &journal.SavedError{Msg: c.end.Err, Code: c.end.Code, End: &c.end}})
		if IsPermanent(err) != c.want {
			t.Errorf("an end that %s: permanent %v, want %v", name, !c.want, c.want)
		}
		if _, again := (RetryPolicy{Attempts: 3}).nextTry(1, startOfTest, startOfTest, err); again {
			t.Errorf("an end that %s: a retry follows", name)
		}
	}
}

var startOfTest = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
