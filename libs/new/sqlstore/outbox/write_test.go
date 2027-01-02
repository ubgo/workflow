package outbox_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// keepDriver is a database without a server: it keeps the arguments of each INSERT.
type keepDriver struct {
	driver.Conn
	inserts [][]driver.NamedValue
}

func (d *keepDriver) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *keepDriver) Driver() driver.Driver                        { return nil }
func (d *keepDriver) Close() error                                 { return nil }
func (d *keepDriver) Begin() (driver.Tx, error)                    { return keepTx{}, nil }
func (d *keepDriver) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if strings.HasPrefix(strings.TrimSpace(q), "INSERT") {
		d.inserts = append(d.inserts, args)
	}
	return driver.RowsAffected(1), nil
}

type keepTx struct{}

func (keepTx) Commit() error   { return nil }
func (keepTx) Rollback() error { return nil }

type heldToken string

func (heldToken) WorkflowSecret() {}

type anyInput struct {
	Name  string `json:"name"`
	Extra any    `json:"extra"`
}

// takingHost answers every Start, so an error of Flow.Start comes from its own checks.
type takingHost struct{ workflow.Host }

func (takingHost) Start(context.Context, workflow.StartRequest) (workflow.RunRef, error) {
	return workflow.RunRef{ID: "r"}, nil
}

// TestWriteRefusesWhatStartRefuses: what the JSON of an input no longer shows, a secret
// in an interface and a byte that is not UTF-8, is refused as Start refuses it, and
// nothing is written. A good input is kept as Start gives it to a host.
func TestWriteRefusesWhatStartRefuses(t *testing.T) {
	fl := workflow.Define("write-checks", func(workflow.Ctx, anyInput) (string, error) { return "", nil })
	for _, c := range []struct {
		name string
		in   anyInput
		want error
	}{
		{"plain", anyInput{Name: "alice", Extra: "x"}, nil},
		{"secret in an interface", anyInput{Name: "alice", Extra: heldToken("not-a-real-token")}, workflow.ErrSecret},
		{"bad UTF-8", anyInput{Name: "al\xffice", Extra: "x"}, workflow.ErrMisuse},
	} {
		t.Run(c.name, func(t *testing.T) {
			if _, err := fl.Start(t.Context(), takingHost{}, c.in); !errors.Is(err, c.want) {
				t.Fatalf("the premise is wrong: Flow.Start returned %v, want %v", err, c.want)
			}
			d := &keepDriver{}
			db := sql.OpenDB(d)
			defer db.Close()
			o, err := outbox.New(db, sqlite.Dialect{})
			if err != nil {
				t.Fatal(err)
			}
			tx, err := db.BeginTx(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback() }()
			_, err = outbox.Write(t.Context(), o, tx, fl, c.in)
			if !errors.Is(err, c.want) {
				t.Errorf("Write returned %v, want %v", err, c.want)
			}
			if want := map[bool]int{true: 1, false: 0}[c.want == nil]; len(d.inserts) != want {
				t.Fatalf("Write sent %d inserts, want %d", len(d.inserts), want)
			}
			for _, args := range d.inserts {
				if got, want := args[3].Value, `{"extra":"x","name":"alice"}`; string(got.([]byte)) != want {
					t.Errorf("the entry has the input %s, want %s", got, want)
				}
			}
		})
	}
}

// TestANilOptionIsPassedOver: an app may give the nil it has for an option it does not use.
func TestANilOptionIsPassedOver(t *testing.T) {
	fl := workflow.Define("write-nil", func(workflow.Ctx, anyInput) (string, error) { return "", nil })
	d := &keepDriver{}
	db := sql.OpenDB(d)
	defer db.Close()
	o, err := outbox.New(db, sqlite.Dialect{}, nil, outbox.WithTablePrefix("app_"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.NewRelay(takingHost{}, []outbox.Route{outbox.Target(fl)}, nil, outbox.WithBatchSize(1)); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := outbox.Write(t.Context(), o, tx, fl, anyInput{Name: "alice"}, nil, outbox.Key("k")); err != nil || len(d.inserts) != 1 {
		t.Errorf("Write with a nil option: %v, %d inserts", err, len(d.inserts))
	}
}
