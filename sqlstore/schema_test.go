package sqlstore

import (
	"testing"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// TestSchemaFiles: testdata/schema has the store's tables as they are declared
// (decl.CheckSchemaFile says how to write the files again).
func TestSchemaFiles(t *testing.T) {
	for _, d := range []sqlb.Dialect{sqlb.PostgresDialect{}, sqlb.SQLiteDialect{}} {
		s := &Store{base: dbx.New(d, "", DefaultTablePrefix, stems...)}
		if err := decl.CheckSchemaFile(s.base.Engine, s.Contribution()); err != nil {
			t.Error(err)
		}
	}
}

// TestNamesFitTheLongestPrefix: each prefix that WithTablePrefix takes gives names that
// Postgres takes, so no Migrate fails for the length of a name.
func TestNamesFitTheLongestPrefix(t *testing.T) {
	s := &Store{base: dbx.New(sqlb.PostgresDialect{}, "", decl.LongestPrefix, stems...)}
	if err := decl.CheckNames(s.Contribution()); err != nil {
		t.Error(err)
	}
}
