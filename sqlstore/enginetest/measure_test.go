package enginetest_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// envMeasure runs the measurements, which take minutes and assert nothing
// but that they finish: WFTEST_MEASURE=1.
const envMeasure = "WFTEST_MEASURE"

// historySizes are the records and the bytes of an output that design 13.6
// measures a long history at.
var historySizes = struct{ records, output []int }{[]int{1000, 2000, 10000, 20000}, []int{200, 2048}}

// TestMeasureLongHistory measures what a run costs as its history grows: a
// new call (two Puts: running, then done) and a read of the whole history
// (Snapshot), which each pass begins with. The numbers set the history limits
// of design 5.4. A history is written straight into the tables, since growing
// one call by call takes the square of its length; the first size is also
// grown, and must cost about the same.
func TestMeasureLongHistory(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	each(t, func(t *testing.T, e enginetest.Engine) {
		loc := e.Loc(t)
		s := e.Open(t, loc)
		for _, size := range historySizes.output {
			grown := beginLong(t, s, size)
			for range historySizes.records[0] - 5 {
				grown.call()
			}
			grown.measure(e.Name + ", grown")
			for _, n := range historySizes.records {
				seeded := beginLong(t, s, size)
				seeded.call()
				seeded.seed(runsTable(e, loc), n-5)
				seeded.measure(e.Name)
			}
		}
	})
}

// longRun is a run whose history a measurement makes long.
type longRun struct {
	t     *testing.T
	s     *sqlstore.Store
	id    journal.RunID
	lease journal.Lease
	out   []byte
	calls int
}

func beginLong(t *testing.T, s *sqlstore.Store, size int) *longRun {
	t.Helper()
	id := journal.NewRunID()
	b, err := s.Begin(context.Background(), journal.BeginRequest{Run: id, Flow: "long", Version: 1, Input: []byte(`{}`), InputFP: "sha256:0", Now: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder // no long repeats, so a database that compresses saves little
	for i := 0; out.Len() < size; i++ {
		sum := sha256.Sum256([]byte(strconv.Itoa(i)))
		out.WriteString(hex.EncodeToString(sum[:]))
	}
	return &longRun{t: t, s: s, id: id, lease: b.Lease, out: []byte(`"` + out.String()[:size-2] + `"`)}
}

func (l *longRun) call() {
	l.t.Helper()
	l.calls++
	r := journal.Record{Key: "step#" + strconv.Itoa(l.calls), ID: "step", Kind: journal.KindDo, Action: "step", Status: journal.StatusRunning, Attempt: 1, Started: time.Now()}
	if err := l.s.Put(context.Background(), l.id, l.lease, r); err != nil {
		l.t.Fatal(err)
	}
	r.Status, r.Output, r.Ended, r.Tries, r.Definite = journal.StatusDone, l.out, time.Now(), 1, true
	if err := l.s.Put(context.Background(), l.id, l.lease, r); err != nil {
		l.t.Fatal(err)
	}
}

// seed copies the run's one record until the run has n, each under its own
// key and rev.
func (l *longRun) seed(runs string, n int) {
	l.t.Helper()
	ctx := context.Background()
	records := strings.TrimSuffix(runs, "runs") + "records"
	var blob, data []byte
	if err := l.s.DB().QueryRowContext(ctx, "SELECT r.state, c.data FROM "+runs+" r JOIN "+records+" c ON c.run = r.id WHERE r.id = $1", string(l.id)).Scan(&blob, &data); err != nil {
		l.t.Fatal(err)
	}
	var st struct {
		State map[string]json.RawMessage `json:"state"`
		Calls map[string]int64           `json:"calls"`
	}
	var stored journal.Stored
	if err := errors.Join(json.Unmarshal(blob, &st), json.Unmarshal(data, &stored)); err != nil {
		l.t.Fatal(err)
	}
	tx, err := l.s.DB().BeginTx(ctx, nil)
	if err != nil {
		l.t.Fatal(err)
	}
	defer tx.Rollback()
	seq := stored.Record.Seq
	for l.calls < n {
		l.calls++
		seq++
		stored.Rev++
		stored.Record.Seq, stored.Record.Key = seq, "step#"+strconv.Itoa(l.calls)
		st.Calls[stored.Record.Key] = stored.Rev
		b, err := json.Marshal(stored)
		if err != nil {
			l.t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+records+" (run, rev, data) VALUES ($1, $2, $3)", string(l.id), stored.Rev, b); err != nil {
			l.t.Fatal(err)
		}
	}
	st.State["rev"], st.State["seq"] = json.RawMessage(strconv.FormatInt(stored.Rev, 10)), json.RawMessage(strconv.FormatInt(int64(seq), 10))
	b, err := json.Marshal(st)
	if err != nil {
		l.t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE "+runs+" SET state = $1 WHERE id = $2", b, string(l.id)); err != nil {
		l.t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		l.t.Fatal(err)
	}
}

// measure logs what five new calls and five reads of the history cost.
func (l *longRun) measure(name string) {
	l.t.Helper()
	began := time.Now()
	for range 5 {
		l.call()
	}
	calls := time.Since(began) / 5
	began = time.Now()
	var records, size int
	for range 5 {
		h, err := l.s.Snapshot(context.Background(), l.id)
		if err != nil {
			l.t.Fatal(err)
		}
		records, size = len(h.Records), 0
		for _, r := range h.Records {
			size += len(r.Output)
		}
	}
	if records != l.calls {
		l.t.Fatalf("a history of %d records reads as %d", l.calls, records)
	}
	l.t.Logf("%s: %5d records, outputs of %4d bytes (%5.1f MB): a new call %7.2f ms, a read of the history %7.2f ms", name, records, len(l.out),
		float64(size)/1e6, float64(calls.Microseconds())/1000, float64(time.Since(began).Microseconds())/5000)
}
