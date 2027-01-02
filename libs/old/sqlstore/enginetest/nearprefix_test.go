package enginetest_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// TestNearlyEqualPrefixesAreRefusedByName: two stores in one database whose table prefixes
// make one name for an index or a table. The second Migrate says which option to
// change, and the first store stays as it was.
func TestNearlyEqualPrefixesAreRefusedByName(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		loc := e.Loc(t)
		db, root := e.Open(t, loc).DB(), e.Table(loc, "")
		open := func(t *testing.T, prefix string) *sqlstore.Store {
			s, err := sqlstore.Open(db, e.Dialect(), sqlstore.WithTablePrefix(root+prefix))
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
		refused := func(t *testing.T, err error, prefix string) {
			if !errors.Is(err, migrate.ErrRefused) || !strings.Contains(err.Error(), root+prefix) || !strings.Contains(err.Error(), "WithTablePrefix") {
				t.Errorf("the second one: %v; want a refusal with the prefix and the option", err)
			}
		}
		for _, c := range []struct {
			name, one, two string
			fit            bool
		}{
			{"two names", "a_", "b_", true},
			{"one underscore more", "x1_", "x_1_", false},
			{"the beginning of a table", "y_", "y_run_", false},
		} {
			t.Run(c.name, func(t *testing.T) {
				first := open(t, c.one)
				if err := first.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				if err := open(t, c.two).Migrate(t.Context()); !c.fit {
					refused(t, err, c.two)
				} else if err != nil {
					t.Fatalf("setting: two plain prefixes: %v", err)
				}
				plan, err := migrate.PlanDB(t.Context(), db, first.MigrateConfig(), first.Contribution())
				if err != nil || len(plan) > 0 {
					t.Errorf("the first store needs %d changes, %v; want none", len(plan), err)
				}
			})
		}
		t.Run("outbox", func(t *testing.T) {
			migrated := func(prefix string) error {
				ob, err := outbox.New(db, e.Dialect(), outbox.WithTablePrefix(root+prefix))
				if err != nil {
					t.Fatal(err)
				}
				return ob.Migrate(t.Context())
			}
			if err := migrated("z1_"); err != nil {
				t.Fatal(err)
			}
			refused(t, migrated("z_1_"), "z_1_")
		})
	})
}
