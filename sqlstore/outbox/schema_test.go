package outbox

import (
	"testing"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// TestSchemaFiles: testdata/schema has the outbox table as it is declared
// (decl.CheckSchemaFile says how to write the files again).
func TestSchemaFiles(t *testing.T) {
	for _, d := range []sqlb.Dialect{sqlb.PostgresDialect{}, sqlb.SQLiteDialect{}} {
		o, err := build(nil, d, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := decl.CheckSchemaFile(o.base.Engine, o.Contribution()); err != nil {
			t.Error(err)
		}
	}
}

// TestNamesFitTheLongestPrefix: each prefix that WithTablePrefix takes gives names that
// Postgres takes, so no Migrate fails for the length of a name.
func TestNamesFitTheLongestPrefix(t *testing.T) {
	o, err := build(nil, sqlb.PostgresDialect{}, []Option{WithTablePrefix(decl.LongestPrefix)})
	if err != nil {
		t.Fatal(err)
	}
	if err := decl.CheckNames(o.Contribution()); err != nil {
		t.Error(err)
	}
}
