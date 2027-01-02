package dbx

import (
	"database/sql"
	"errors"
	"fmt"
)

// Numbers reads the number columns of a row, and keeps what is wrong with them instead
// of failing the scan. SQLite holds a text in a number column when somebody writes it
// there, and a scan that fails ends the read of all the other rows. The zero value is
// ready for one row; Take readies it for the next.
type Numbers struct{ errs []error }

// Into is the target of Scan for the column named col.
func (n *Numbers) Into(col string, to *int64) sql.Scanner { return number{n, col, to, false} }

// IntoOrNull is Into for a column that may be NULL, which is 0.
func (n *Numbers) IntoOrNull(col string, to *int64) sql.Scanner { return number{n, col, to, true} }

// Take is what was wrong with the row that was scanned last; nil when nothing was.
func (n *Numbers) Take() error {
	err := errors.Join(n.errs...)
	n.errs = nil
	return err
}

type number struct {
	of   *Numbers
	col  string
	to   *int64
	null bool // it may be NULL
}

// Scan implements sql.Scanner. It returns no error: Take does.
func (c number) Scan(src any) error {
	var v sql.NullInt64
	err := v.Scan(src)
	if err == nil && !v.Valid && !c.null {
		err = errors.New("it is NULL")
	}
	if err != nil {
		c.of.errs = append(c.of.errs, fmt.Errorf("column %s holds no number: %w", c.col, err))
	}
	*c.to = v.Int64
	return nil
}
