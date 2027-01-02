package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// Bank is the fake bank. It keeps its books in its own SQLite file, so the web server and
// an operator's command see one bank. It does the work of one key once, as real ones do.
type Bank struct {
	db *sql.DB
	// done is called with the kind of a request after it is in the books, and before its answer.
	done func(kind string)
}

// Receipt is what the bank answers to a request that it took.
type Receipt struct {
	ID   string `json:"id" workflow:"required"`
	Held bool   `json:"held,omitempty"` // the bank looks at it for some days and then calls us
}

// Refusal is a definite no of the bank. Its text never names an account or a person.
type Refusal struct{ Why string }

func (r Refusal) Error() string { return "the bank says no: " + r.Why }

// Permanent says that no retry changes it.
func (Refusal) Permanent() bool { return true }

var (
	errNoAnswer = errors.New("bank: no answer came back")
	errBankDown = errors.New("bank: it is down")
)

// Move is one line of the bank's books. Group is our own note on it, the id of a sale or a lot.
type Move struct {
	ID, Kind, Group, Party, State, Of string
	Cents, Left                       int
}

func openBank(path string) (*Bank, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	_, err = db.Exec(`
CREATE TABLE IF NOT EXISTS moves (
  n INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, account TEXT NOT NULL,
  cents INTEGER NOT NULL, back INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL, why TEXT NOT NULL DEFAULT '',
  grp TEXT NOT NULL, party TEXT NOT NULL, ref TEXT NOT NULL, of_id TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS faults (n INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, mode TEXT NOT NULL, times INTEGER NOT NULL);`)
	return &Bank{db: db}, err
}

// The ways the fake bank misbehaves for an account.
const (
	faultLost   = "lost"   // it does the work, and the answer does not arrive
	faultDown   = "down"   // it does nothing
	faultRefuse = "refuse" // a definite no
	faultHold   = "hold"   // it looks at the payment for some days
)

// Script makes the next requests of an account go wrong; times below 0 means all of them.
func (b *Bank) Script(account, mode string, times int) error {
	if _, err := b.db.Exec(`DELETE FROM faults WHERE account = ?`, account); err != nil || times == 0 {
		return err
	}
	_, err := b.db.Exec(`INSERT INTO faults (account, mode, times) VALUES (?, ?, ?)`, account, mode, times)
	return err
}

// request is one request to the bank. Ref is given back to us in the bank's calls.
type request struct {
	Key, Kind, Account, Group, Party, Ref, Of string
	Cents                                     int
}

// send does one request once per key. For a give-back Of is the move it gives back, and
// Cents 0 means all that is left of it.
func (b *Bank) send(ctx context.Context, r request) (Receipt, error) {
	tx, err := b.db.BeginTx(ctx, nil)
	if err != nil {
		return Receipt{}, err
	}
	defer tx.Rollback()

	if r.Of != "" {
		if err := tx.QueryRowContext(ctx, `SELECT account FROM moves WHERE n = ?`, moveNo(r.Of)).Scan(&r.Account); err != nil {
			return Receipt{}, Refusal{"no such payment"}
		}
	}
	mode := ""
	var n, times int
	err = tx.QueryRowContext(ctx, `SELECT n, mode, times FROM faults WHERE account = ? AND times <> 0`, r.Account).Scan(&n, &mode, &times)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Receipt{}, err
	}
	if mode != "" && times > 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE faults SET times = times - 1 WHERE n = ?`, n); err != nil {
			return Receipt{}, err
		}
	}
	if mode == faultDown {
		return Receipt{}, errors.Join(errBankDown, tx.Commit())
	}

	rec, state, why, err := known(ctx, tx, r.Key)
	if err != nil {
		return Receipt{}, err
	}
	if state == "" {
		state = "done"
		switch mode {
		case faultRefuse:
			state, why = "refused", "this account cannot do that"
		case faultHold:
			state = "held"
		}
		if r.Of != "" && state == "done" {
			if r.Cents, err = takeBack(ctx, tx, r); err != nil {
				return Receipt{}, err
			}
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO moves (key, kind, account, cents, state, why, grp, party, ref, of_id)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, r.Key, r.Kind, r.Account, r.Cents, state, why, r.Group, r.Party, r.Ref, r.Of)
		if err != nil {
			return Receipt{}, err
		}
		id, err := res.LastInsertId()
		if err != nil {
			return Receipt{}, err
		}
		rec = Receipt{ID: fmt.Sprint("mv-", id), Held: state == "held"}
	}
	if err := tx.Commit(); err != nil {
		return Receipt{}, err
	}
	if b.done != nil {
		b.done(r.Kind)
	}
	switch {
	case mode == faultLost:
		return Receipt{}, errNoAnswer
	case state == "refused":
		return Receipt{}, Refusal{why}
	}
	return rec, nil
}

func known(ctx context.Context, tx *sql.Tx, key string) (rec Receipt, state, why string, err error) {
	var n int
	err = tx.QueryRowContext(ctx, `SELECT n, state, why FROM moves WHERE key = ?`, key).Scan(&n, &state, &why)
	if errors.Is(err, sql.ErrNoRows) {
		return Receipt{}, "", "", nil
	}
	return Receipt{ID: fmt.Sprint("mv-", n), Held: state == "held"}, state, why, err
}

// takeBack books a give-back on the move it is of, never more than what is left of it. A
// payment that was refused later moved nothing, so there is nothing left of it.
func takeBack(ctx context.Context, tx *sql.Tx, r request) (int, error) {
	var left int
	err := tx.QueryRowContext(ctx, `SELECT CASE state WHEN 'refused' THEN 0 ELSE cents - back END FROM moves WHERE n = ?`, moveNo(r.Of)).Scan(&left)
	if err != nil {
		return 0, err
	}
	if r.Cents == 0 {
		r.Cents = left
	}
	if r.Cents > left {
		return 0, Refusal{"more than what is left of that payment"}
	}
	_, err = tx.ExecContext(ctx, `UPDATE moves SET back = back + ? WHERE n = ?`, r.Cents, moveNo(r.Of))
	return r.Cents, err
}

func moveNo(id string) string { return strings.TrimPrefix(id, "mv-") }

// Settle ends a payment that the bank held back. It returns the ref the bank calls us with.
func (b *Bank) Settle(ctx context.Context, id string, ok bool) (ref string, err error) {
	state := "done"
	if !ok {
		state = "refused"
	}
	err = b.db.QueryRowContext(ctx, `UPDATE moves SET state = ? WHERE n = ? AND state = 'held' RETURNING ref`, state, moveNo(id)).Scan(&ref)
	return ref, err
}

// State says how a payment stands: done, held or refused.
func (b *Bank) State(ctx context.Context, id string) (state string, err error) {
	err = b.db.QueryRowContext(ctx, `SELECT state FROM moves WHERE n = ?`, moveNo(id)).Scan(&state)
	return state, err
}

// Moves are the lines with our note group, the oldest first. It names no account.
func (b *Bank) Moves(ctx context.Context, group string) ([]Move, error) {
	rows, err := b.db.QueryContext(ctx, `SELECT n, kind, grp, party, state, of_id, cents,
		CASE state WHEN 'refused' THEN 0 ELSE cents - back END FROM moves WHERE grp = ? ORDER BY n`, group)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Move
	for rows.Next() {
		var m Move
		var n int
		if err := rows.Scan(&n, &m.Kind, &m.Group, &m.Party, &m.State, &m.Of, &m.Cents, &m.Left); err != nil {
			return nil, err
		}
		m.ID = fmt.Sprint("mv-", n)
		out = append(out, m)
	}
	return out, rows.Err()
}
