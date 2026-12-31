package sqlrecorder

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
)

// scripted is a database that keeps what it was sent and answers a query with
// the row held for how it starts, or with none.
type scripted struct {
	sent []sent
	rows map[string][]driver.Value
}

// sent is one statement about the store's rows, with its arguments.
type sent struct {
	stmt string
	args []driver.Value
}

func (d *scripted) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *scripted) Driver() driver.Driver                        { return nil }
func (d *scripted) Prepare(string) (driver.Stmt, error)          { return nil, driver.ErrSkip }
func (d *scripted) Close() error                                 { return nil }
func (d *scripted) Begin() (driver.Tx, error)                    { return nil, driver.ErrSkip }

func (d *scripted) keep(stmt string, args []driver.NamedValue) {
	if !strings.Contains(stmt, " recorder_") || strings.Contains(stmt, "WHERE 1 = 0") { // the session's own
		return
	}
	s := sent{stmt: stmt}
	for _, a := range args {
		s.args = append(s.args, a.Value)
	}
	d.sent = append(d.sent, s)
}

func (d *scripted) ExecContext(_ context.Context, stmt string, args []driver.NamedValue) (driver.Result, error) {
	d.keep(stmt, args)
	return driver.RowsAffected(1), nil
}

func (d *scripted) QueryContext(_ context.Context, stmt string, args []driver.NamedValue) (driver.Rows, error) {
	d.keep(stmt, args)
	if stmt == "PRAGMA busy_timeout" {
		return &oneRow{row: []driver.Value{int64(0)}}, nil
	}
	for start, row := range d.rows {
		if strings.HasPrefix(stmt, start) {
			return &oneRow{row: row}, nil
		}
	}
	return &oneRow{done: true}, nil
}

// take returns what was sent since it was last called.
func (d *scripted) take() []sent {
	out := d.sent
	d.sent = nil
	return out
}

type oneRow struct {
	row  []driver.Value
	done bool
}

func (r *oneRow) Columns() []string { return make([]string, len(r.row)) }
func (r *oneRow) Close() error      { return nil }
func (r *oneRow) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dest, r.row)
	return nil
}

// The statements that name every column, as every dialect gets them.
const (
	readRun = "SELECT id, flow, rkey, version, instance, generation, attempt, labels, source, status, err_msg, err_code, " +
		"output, output_size, output_codec, input, input_size, input_codec, created, ended, seen, copied, synced, trimmed FROM recorder_runs"
	insertRun = "INSERT INTO recorder_runs (id, flow, rkey, version, instance, generation, attempt, labels, source, status, err_msg, err_code, " +
		"output, output_size, output_codec, input, input_size, input_codec, created, ended, seen, copied, synced, trimmed) " +
		"VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
	updateRun = "UPDATE recorder_runs SET flow = ?, rkey = ?, version = ?, instance = ?, generation = ?, attempt = ?, labels = ?, source = ?, " +
		"status = ?, err_msg = ?, err_code = ?, output = ?, output_size = ?, output_codec = ?, input = ?, input_size = ?, input_codec = ?, " +
		"created = ?, ended = ?, seen = ?, copied = ?, synced = ?, trimmed = ? WHERE id = ?"
	insertLabel = "INSERT INTO recorder_labels (run_id, kh, vh, k, v) VALUES (?, ?, ?, ?, ?)"

	readCall = "SELECT run_id, instance, attempt, ckey, cid, kind, action, status, child, tries, snoozes, output, output_size, " +
		"output_codec, err_msg, err_code, started, ended, seq, seen, unknown_outcome, unsure FROM recorder_calls"
	insertCall = "INSERT INTO recorder_calls (run_id, instance, attempt, ckey, cid, kind, action, status, child, tries, snoozes, output, output_size, " +
		"output_codec, err_msg, err_code, started, ended, seq, seen, unknown_outcome, unsure) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
	updateCall = "UPDATE recorder_calls SET cid = ?, kind = ?, action = ?, status = ?, child = ?, tries = ?, snoozes = ?, output = ?, " +
		"output_size = ?, output_codec = ?, err_msg = ?, err_code = ?, started = ?, ended = ?, seq = ?, seen = ?, unknown_outcome = ?, unsure = ? " +
		"WHERE run_id = ? AND instance = ? AND attempt = ? AND ckey = ?"
)

// at is a time n seconds into a day, and nano what the tables keep of it.
func at(n int) time.Time { return time.Date(2026, 1, 2, 0, 0, n, 0, time.UTC) }
func nano(n int) int64   { return at(n).UnixNano() }

// wholeRun is a copy with a different value in every field, and what each
// column of its row holds.
func wholeRun() (recorder.Run, map[string]driver.Value) {
	return recorder.Run{ID: "id", Flow: "flow", Key: "key", Version: 1, Instance: "instance", Generation: 2, Attempt: 3,
			Labels: map[string]string{"k": "v"}, Source: "source", Status: workflow.StatusFailed, Err: &recorder.Error{Msg: "msg", Code: "code"},
			Output: []byte("output"), OutputSize: 4, OutputCodec: "out-codec", Input: []byte("input"), InputSize: 5, InputCodec: "in-codec",
			Created: at(6), Ended: at(7), At: at(8), Copied: at(9), Synced: "synced", Trimmed: true},
		map[string]driver.Value{"id": "id", "flow": "flow", "rkey": "key", "version": int64(1), "instance": "instance", "generation": int64(2),
			"attempt": int64(3), "labels": `{"k":"v"}`, "source": "source", "status": "failed", "err_msg": "msg", "err_code": "code",
			"output": []byte("output"), "output_size": int64(4), "output_codec": "out-codec", "input": []byte("input"), "input_size": int64(5),
			"input_codec": "in-codec", "created": nano(6), "ended": nano(7), "seen": nano(8), "copied": nano(9), "synced": "synced", "trimmed": int64(1)}
}

// wholeCall is wholeRun for a call. Its two yes-or-no fields differ.
func wholeCall(unsure bool) (recorder.Call, map[string]driver.Value) {
	c := recorder.Call{Run: "id", Instance: "instance", Attempt: 1, Key: "key", ID: "call-id", Kind: journal.KindDo, Action: "action",
		Status: journal.StatusFailed, Unknown: !unsure, Unsure: unsure, Child: "child", Tries: 2, Snoozes: 3, Output: []byte("output"), OutputSize: 4,
		OutputCodec: "codec", Err: &recorder.Error{Msg: "msg", Code: "code"}, Started: at(5), Ended: at(6), Seq: 7, At: at(8)}
	return c, map[string]driver.Value{"run_id": "id", "instance": "instance", "attempt": int64(1), "ckey": "key", "cid": "call-id", "kind": string(journal.KindDo),
		"action": "action", "status": "failed", "child": "child", "tries": int64(2), "snoozes": int64(3), "output": []byte("output"), "output_size": int64(4),
		"output_codec": "codec", "err_msg": "msg", "err_code": "code", "started": nano(5), "ended": nano(6), "seq": int64(7), "seen": nano(8),
		"unknown_outcome": boolInt(!unsure), "unsure": boolInt(unsure)}
}

// noFieldForgotten fails for a field that the value above leaves empty.
func noFieldForgotten(t *testing.T, v any, but ...string) {
	t.Helper()
	r := reflect.ValueOf(v)
	for i := range r.NumField() {
		name := r.Type().Field(i).Name
		if r.Field(i).IsZero() && r.Field(i).Kind() != reflect.Bool && !strings.Contains(" "+strings.Join(but, " ")+" ", " "+name+" ") {
			t.Errorf("%T.%s has no value in this test: give it one, and a column", v, name)
		}
	}
}

var (
	insertedColumns = regexp.MustCompile(`^INSERT INTO \w+ \(([^)]*)\)`)
	setColumn       = regexp.MustCompile(`(\w+) = (?:\?|\$\d+)`)
)

// named is a write's arguments by the column each goes to.
func (s sent) named(t *testing.T) map[string]driver.Value {
	t.Helper()
	var columns []string
	if m := insertedColumns.FindStringSubmatch(s.stmt); m != nil {
		columns = strings.Split(m[1], ", ")
	} else {
		for _, m := range setColumn.FindAllStringSubmatch(s.stmt, -1) {
			columns = append(columns, m[1])
		}
	}
	out := map[string]driver.Value{}
	for i, c := range columns {
		if i < len(s.args) {
			out[c] = s.args[i]
		}
	}
	if len(columns) != len(s.args) || len(out) != len(columns) {
		t.Fatalf("%d columns, %d of them different, for %d arguments: %s", len(columns), len(out), len(s.args), s.stmt)
	}
	return out
}

func sameStatements(t *testing.T, d Dialect, what string, got []sent, want ...string) {
	t.Helper()
	for i, w := range want {
		if i >= len(got) || got[i].stmt != d.bind(w) {
			t.Fatalf("%s: statement %d is not\n%s\nin %+v", what, i, d.bind(w), got)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("%s: %d statements, want %d: %+v", what, len(got), len(want), got)
	}
}

func sameRow(t *testing.T, what string, got, want map[string]driver.Value) {
	t.Helper()
	for c, w := range want {
		if !reflect.DeepEqual(got[c], w) {
			t.Errorf("%s: %s is %#v, want %#v", what, c, got[c], w)
		}
	}
	if len(got) != len(want) {
		t.Errorf("%s: %d columns, want %d", what, len(got), len(want))
	}
}

// Every value of a run and of a call goes to its own column, in an insert and
// in an update, and comes back from it; and the text of each statement that
// names the columns is the one the database has seen before, so a prepared or
// a watched statement stays known.
func TestEveryColumnHoldsItsOwn(t *testing.T) {
	for _, d := range []Dialect{SQLite, Postgres, MySQL} {
		t.Run(d.Name(), func(t *testing.T) {
			db := &scripted{rows: map[string][]driver.Value{}}
			pool := sql.OpenDB(db)
			defer pool.Close()
			s, err := New(pool, d)
			if err != nil {
				t.Fatal(err)
			}
			ctx, lock := context.Background(), d.forUpdate
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}

			run, row := wholeRun()
			noFieldForgotten(t, run, "Calls")
			must(s.PutRun(ctx, recorder.RunWrite{Run: run, Kind: recorder.FromCopy}))
			got := db.take()
			sameStatements(t, d, "a new run", got, readRun+" WHERE id = ?"+lock, insertRun,
				"SELECT ckey FROM recorder_calls"+d.byRun+" WHERE run_id = ? ORDER BY instance"+d.collate+", attempt, ckey"+d.collate+lock, insertLabel)
			fresh := got[1].named(t)
			if fresh["trimmed"] != int64(0) {
				t.Errorf("a new run is stored as trimmed: %v", fresh["trimmed"])
			}
			fresh["trimmed"] = int64(1)
			sameRow(t, "a new run", fresh, row)

			db.rows["SELECT id, flow"] = append(got[1].args[:len(got[1].args)-1:len(got[1].args)-1], int64(1)) // trimmed since
			db.rows["SELECT id FROM"] = []driver.Value{"id"}
			must(s.PutRun(ctx, recorder.RunWrite{Run: run, Kind: recorder.FromCopy}))
			got = db.take()
			sameStatements(t, d, "a run held", got, readRun+" WHERE id = ?"+lock, updateRun)
			sameRow(t, "a run held", got[1].named(t), row)

			for _, unsure := range []bool{false, true} {
				delete(db.rows, "SELECT run_id")
				call, row := wholeCall(unsure)
				noFieldForgotten(t, call)
				open := []string{"SELECT id FROM recorder_runs WHERE id = ?" + lock, "UPDATE recorder_runs SET trimmed = 0 WHERE id = ? AND trimmed <> 0",
					readCall + " WHERE run_id = ? AND instance = ? AND attempt = ? AND ckey = ?" + lock}
				must(s.PutCalls(ctx, "id", []recorder.Call{call}))
				got = db.take()
				sameStatements(t, d, "a new call", got, append(open, insertCall)...)
				sameRow(t, "a new call", got[3].named(t), row)

				db.rows["SELECT run_id"] = got[3].args
				must(s.PutCalls(ctx, "id", []recorder.Call{call}))
				got = db.take()
				sameStatements(t, d, "a call held", got, append(open, updateCall)...)
				sameRow(t, "a call held", got[3].named(t), row)

				back, err := s.Run(ctx, "id")
				must(err)
				sameStatements(t, d, "a read", db.take(), readRun+" WHERE id = ?", readCall+d.byRun+" WHERE run_id = ?")
				want := run
				want.Calls = []recorder.Call{call}
				if !reflect.DeepEqual(back, want) {
					t.Errorf("read back\n%+v\nwant\n%+v", back, want)
				}
			}
			_, err = s.Runs(ctx, recorder.Query{})
			must(err)
			sameStatements(t, d, "a page", db.take(), readRun+" ORDER BY created DESC, id DESC LIMIT 51")
		})
	}
}

// The tables have the columns of the lists, in their order.
func TestTablesHaveTheColumns(t *testing.T) {
	for i, list := range []columns{runColumns, callColumns} {
		var made []string
		for _, line := range strings.Split(ddls[i].columns, ",\n") {
			if name := strings.Fields(line)[0]; name != "PRIMARY" {
				made = append(made, name)
			}
		}
		if got, want := strings.Join(made, ", "), list.list(); got != want {
			t.Errorf("table %s has the columns\n%s\nthe statements name\n%s", ddls[i].name, got, want)
		}
	}
}

// TestANilOptionIsPassedOver: an app may give the nil it has for an option it does not use.
func TestANilOptionIsPassedOver(t *testing.T) {
	db := sql.OpenDB(&scripted{})
	defer db.Close()
	if _, err := New(db, Postgres, nil); err != nil {
		t.Fatal(err)
	}
}
