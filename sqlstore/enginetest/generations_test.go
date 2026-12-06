package enginetest

import (
	"testing"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate/migratetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// TestGenerations fails when an owner's declared tables or statements
// change under the same Generation: an older release of that generation
// would otherwise read the change as its own. Raise the owner's
// generation (sqlstore.Generation, outbox.Generation) with the change, then
// rewrite testdata/generations.txt with SQLB_UPDATE_GENERATIONS=1 and
// review it.
func TestGenerations(t *testing.T) {
	for _, d := range []sqlb.Dialect{sqlb.PostgresDialect{}, sqlb.SQLiteDialect{}, sqlb.MySQLDialect{}} {
		c := offlineClient(t, d)
		db, _ := openSQLite(t)
		ob, err := outbox.New(db, d)
		if err != nil {
			t.Fatal(err)
		}
		cs := append(c.Contributions(), c.AggregateStore().Contribution(), c.LineageStore().Contribution(), c.DisableStore().Contribution(), ob.Contribution())
		migratetest.Generations(t, "testdata/generations.txt", d, cs...)
	}
}
