package journal

import (
	"os"
	"slices"
	"strings"
	"testing"
)

// The table at the top of record.go says what each question answers for each kind of record.
func TestTheTableOfRecordsIsTrue(t *testing.T) {
	src, err := os.ReadFile("record.go")
	if err != nil {
		t.Fatal(err)
	}
	var said [][]string
	for line := range strings.Lines(string(src)) {
		if f := strings.Fields(line); len(f) > 11 && !slices.ContainsFunc(f[len(f)-11:], func(x string) bool { return x != "x" && x != "." }) {
			said = append(said, f[len(f)-11:])
		}
	}
	const request = "i/x~h#0"
	record := func(k Kind, st Status, with func(*Record)) Record {
		r := Record{Key: "x#0", ID: "x", Kind: k, Status: st, Definite: st == StatusDone}
		if k == KindDo || k == KindCall {
			r.Request = request
		}
		if with != nil {
			with(&r)
		}
		return r
	}
	no := func(r *Record) { r.Definite, r.Err = true, &SavedError{Msg: "no", Code: "permanent"} }
	keyed := func(use KeyUse, more ...func(*Record)) func(*Record) {
		return func(r *Record) {
			r.Keyed, r.KeyUse, r.Err = true, use, &SavedError{Msg: "no answer"}
			for _, f := range more {
				f(r)
			}
		}
	}
	lost := func(r *Record) { r.Err = &SavedError{Msg: "no answer"} }
	look := func(r *Record) { r.ReadOnly = true }
	left := func(e ChildEnd) func(*Record) {
		return func(r *Record) {
			r.Definite, r.NoEffect, r.NothingLeft = r.Definite || e.Definite, e.NoEffect, e.NothingLeft
			if r.Status == StatusFailed {
				r.Err = &SavedError{Msg: "failed", End: &e}
			}
		}
	}
	both := func(a, b func(*Record)) func(*Record) { return func(r *Record) { a(r); b(r) } }
	rows := []Record{
		record(KindDo, StatusDone, func(r *Record) { r.Keyed = true }),
		record(KindDo, StatusFailed, keyed("", no)),
		record(KindDo, StatusFailed, keyed(KeyUnread, no)),
		record(KindDo, StatusFailed, keyed(KeyOpen, no)),
		record(KindDo, StatusFailed, keyed(KeyOpen)),
		record(KindDo, StatusDone, nil),
		record(KindDo, StatusFailed, no),
		record(KindDo, StatusFailed, both(no, func(r *Record) { r.Unsure = true })),
		record(KindDo, StatusFailed, lost),
		record(KindDo, StatusDone, look),
		record(KindDo, StatusFailed, both(no, look)),
		record(KindDo, StatusFailed, both(lost, look)),
		record(KindCall, StatusDone, nil),
		record(KindCall, StatusDone, left(ChildEnd{NoEffect: true, NothingLeft: true})),
		record(KindCall, StatusFailed, left(ChildEnd{Definite: true, NoEffect: true, NothingLeft: true})),
		record(KindCall, StatusFailed, left(ChildEnd{NothingLeft: true})),
		record(KindCall, StatusFailed, left(ChildEnd{})),
		record(KindSpawn, StatusDone, nil),
	}
	if len(said) != len(rows) {
		t.Fatalf("the table has %d rows, the test %d", len(said), len(rows))
	}
	for i, r := range rows {
		undoes := r
		undoes.Compensates = "y#0"
		for j, yes := range []bool{
			r.Unknown(), r.Declined(), r.IsPartial(), r.OnlyLooks(), r.mayStand(), r.isEffectWithoutKey(), r.hasInputKey(),
			r.hasMatchedKey(), r.SpeaksForKey(), r.maySendKey(), undoes.mayHaveGivenBack(),
		} {
			if (said[i][j] == "x") != yes {
				t.Errorf("row %d (%s, %s), column %d: the table says %q, the code %v", i+1, r.Kind, r.Status, j+1, said[i][j], yes)
			}
		}
	}
}
