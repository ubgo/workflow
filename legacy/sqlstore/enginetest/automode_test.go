package enginetest

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// The switch to contrib/migrate's auto mode, proven on every engine: a
// database the numbered releases migrated is adopted with nothing run
// again, a fresh one is created from the declarations, a database older
// than the last numbered release switches directly, and a second start
// writes nothing.

// everything is every contribution and legacy entry sqlstore has for one
// prefix: Client.Migrate's owners, the aggregate, lineage and disable
// stores, and the outbox.
func everything(t *testing.T, e engine, db *sql.DB, prefix string, opts ...sqlstore.Option) ([]migrate.Contribution, []migrate.LegacyLedger, migrate.Config) {
	t.Helper()
	c, err := sqlstore.New(db, e.dialect, append([]sqlstore.Option{sqlstore.WithTablePrefix(prefix)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	ob, err := outbox.New(db, e.dialect, outbox.WithTablePrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	cs := append(c.Contributions(), c.AggregateStore().Contribution(), c.LineageStore().Contribution(), c.DisableStore().Contribution(), ob.Contribution())
	ls := append(c.LegacyLedgers(), c.AggregateStore().LegacyLedger(), c.LineageStore().LegacyLedger(), c.DisableStore().LegacyLedger(), ob.LegacyLedger())
	cfg := c.MigrateConfig()
	cfg.Legacy = ls
	return cs, ls, cfg
}

// oldOwner is the owner a numbered release recorded an auto-mode owner's
// rows under: without the instance suffix (the tests use no schema).
func oldOwner(owner string) string {
	if i := strings.IndexByte(owner, '@'); i >= 0 {
		return owner[:i]
	}
	return owner
}

// legacyInstall builds what the numbered releases left: every numbered
// migration of ls that keep accepts, applied through the old ledger,
// <prefix>migrations, under the owner those releases recorded. It returns
// how many rows it recorded.
func legacyInstall(t *testing.T, e engine, db *sql.DB, prefix string, ls []migrate.LegacyLedger, keep func(owner, name string) bool) int {
	t.Helper()
	l, err := migrate.NewLedger(e.dialect, prefix+"migrations", migrate.EngineLock(e.dialect, prefix+"migrate"))
	if err != nil {
		t.Fatal(err)
	}
	var ms []migrate.Migration
	for _, ll := range ls {
		for _, m := range ll.Known {
			if keep(oldOwner(ll.Owner), m.Name) {
				m.Owner = oldOwner(ll.Owner)
				ms = append(ms, m)
			}
		}
	}
	applied, err := l.ApplyDB(context.Background(), db, ms...)
	if err != nil {
		t.Fatalf("the numbered migrations: %v", err)
	}
	return len(applied)
}

// applyLegacy is legacyInstall of Client.Migrate's owners, keeping the
// numbered migrations whose name keep accepts: a database an older release
// left, or one migrated with a gap.
func applyLegacy(t *testing.T, e engine, db *sql.DB, prefix string, keep func(name string) bool) {
	t.Helper()
	_, ls, _ := everything(t, e, db, prefix)
	legacyInstall(t, e, db, prefix, ls[:8], func(_, name string) bool { return keep(name) })
}

// ownerFor is base's owner for a store under prefix with no schema: the
// base name for the default prefix, base@prefix for any other.
func ownerFor(base, prefix string) string {
	if prefix == "wf_" {
		return base
	}
	return base + "@" + prefix
}

// all keeps every numbered migration.
func all(string, string) bool { return true }

// rowsOf is every row of table as text, in a stable order, to compare a
// table before and after.
func rowsOf(t *testing.T, e engine, db *sql.DB, table string) []string {
	t.Helper()
	q := e.dialect.QuoteIdent
	rows, err := db.Query("SELECT " + q("owner") + ", " + q("name") + ", " + q("checksum") + ", " + q("applied_at") + " FROM " + q(table))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var a, b, c, d string
		if err := rows.Scan(&a, &b, &c, &d); err != nil {
			t.Fatal(err)
		}
		out = append(out, a+" "+b+" "+c+" "+d)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	slices.Sort(out)
	return out
}

// isRename reports whether c is one of the naming convention's renames in place, the
// only schema change a database an earlier release made gets.
func isRename(c migrate.Change) bool {
	switch c.Kind {
	case migrate.ChangeRenameTable, migrate.ChangeRenameIndex, migrate.ChangeRenameConstraint:
		return true
	}
	return false
}

// countRows is how many rows table holds.
func countRows(t *testing.T, e engine, db *sql.DB, table string) int {
	t.Helper()
	var n int
	if err := db.QueryRow("SELECT COUNT(*) FROM " + e.dialect.QuoteIdent(table)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestAutoMode_TheCurrentReleaseIsAdoptedAndOnlyRenamed is the switch: a
// database every numbered migration made (the queue, every store and the
// outbox) is adopted row by row, its tables compare equal to the
// declarations but for their names, so the only change is the naming
// convention's renames in place (nothing created, altered or dropped), the backfills
// each numbered migration did are recorded without running, and the old
// ledger is left exactly as it was. A second start adopts and applies
// nothing.
func TestAutoMode_TheCurrentReleaseIsAdoptedAndOnlyRenamed(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			cs, ls, cfg := everything(t, e, db, prefix)
			n := legacyInstall(t, e, db, prefix, ls, all)
			old := rowsOf(t, e, db, prefix+"migrations")

			res, err := migrate.Auto(ctx, db, cfg, cs...)
			if err != nil {
				t.Fatalf("the switch: %v\napplied:\n%s", err, res.Applied.Text())
			}
			if len(res.Adopted) != n {
				t.Errorf("adopted %d rows, want the %d the numbered releases recorded", len(res.Adopted), n)
			}
			for _, f := range res.Findings {
				t.Errorf("finding: %v", f)
			}
			for _, ch := range res.Applied {
				switch {
				case ch.Kind != 0 && !isRename(ch):
					t.Errorf("the switch changed the schema: %s %s %s", ch.Owner, ch.Object, ch.Detail)
				case strings.HasPrefix(ch.Object, "statement"):
					if !strings.HasPrefix(ch.Detail, "done by migration") {
						t.Errorf("%s ran on a database its migration already backfilled: %s", ch.Object, ch.Detail)
					}
				}
			}
			if got := rowsOf(t, e, db, prefix+"migrations"); !slices.Equal(got, old) {
				t.Errorf("the old ledger changed:\n%v\nwas\n%v", got, old)
			}

			res, err = migrate.Auto(ctx, db, cfg, cs...)
			if err != nil || len(res.Applied) != 0 || len(res.Adopted) != 0 {
				t.Fatalf("a second start: adopted %d, applied\n%s%v", len(res.Adopted), res.Applied.Text(), err)
			}
			c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}
			before := countRows(t, e, db, prefix+"sqlb_migrations")
			if err := c.Migrate(ctx); err != nil {
				t.Fatalf("Client.Migrate after the switch: %v", err)
			}
			if after := countRows(t, e, db, prefix+"sqlb_migrations"); after != before {
				t.Fatalf("Client.Migrate after the switch wrote %d ledger rows", after-before)
			}
			st, err := c.MigrationStatus(ctx)
			if err != nil || st.Newer() || len(st.Pending) != 0 || len(st.Changed) != 0 {
				t.Fatalf("MigrationStatus after the switch: %+v, %v", st, err)
			}
		})
	}
}

// TestAutoMode_ClientMigrateSwitchesAlone is the switch through
// Client.Migrate and each store's own Migrate, as an app that uses
// sqlstore alone makes it: every one adopts its owner's rows and Start
// starts.
func TestAutoMode_ClientMigrateSwitchesAlone(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			_, ls, _ := everything(t, e, db, prefix)
			legacyInstall(t, e, db, prefix, ls, all)
			c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix), sqlstore.WithPollInterval(testPoll))
			if err != nil {
				t.Fatal(err)
			}
			ob, err := outbox.New(db, e.dialect, outbox.WithTablePrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}
			for name, m := range map[string]func(context.Context) error{
				"Client": c.Migrate, "AggregateStore": c.AggregateStore().Migrate, "LineageStore": c.LineageStore().Migrate,
				"DisableStore": c.DisableStore().Migrate, "outbox": ob.Migrate,
			} {
				if err := m(ctx); err != nil {
					t.Fatalf("%s.Migrate on a numbered release's database: %v", name, err)
				}
			}
			var baselines int
			q := e.dialect.QuoteIdent
			if err := db.QueryRow("SELECT COUNT(*) FROM " + q(prefix+"sqlb_migrations") + " WHERE " + q("kind") + " = 'baseline'").Scan(&baselines); err != nil {
				t.Fatal(err)
			}
			if want := countRows(t, e, db, prefix+"migrations"); baselines != want {
				t.Fatalf("%d baseline rows, want the %d numbered rows", baselines, want)
			}
			startWith(t, c)
			c.Stop()
		})
	}
}

// TestAutoMode_AFreshDatabase creates every table from the declarations,
// records each owner's state once, runs the backfills over empty tables,
// and a second Migrate writes nothing.
func TestAutoMode_AFreshDatabase(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			c := newClient(t, e, db, prefix)
			n := countRows(t, e, db, prefix+"sqlb_migrations")
			if n == 0 {
				t.Fatal("a fresh Migrate recorded nothing")
			}
			for range 2 {
				if err := c.Migrate(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if got := countRows(t, e, db, prefix+"sqlb_migrations"); got != n {
				t.Fatalf("two more Migrate calls wrote %d ledger rows", got-n)
			}
			// The numbered releases' ledger is kept complete for them
			// (LegacyLedger.Complete): every numbered migration of
			// Client.Migrate's owners, under the owner they recorded.
			_, ls, _ := everything(t, e, db, prefix)
			want := 0
			for _, l := range ls[:8] {
				want += len(l.Known)
			}
			if got := countRows(t, e, db, prefix+"migrations"); got != want {
				t.Fatalf("a fresh database's numbered ledger holds %d rows, want %d", got, want)
			}
			st, err := c.MigrationStatus(ctx)
			if err != nil || !st.Current() {
				t.Fatalf("MigrationStatus on a fresh database: %+v, %v", st, err)
			}
			startWith(t, c)
		})
	}
}

// numberedStart is the last numbered release starting: Ledger.Apply on the
// old ledger with every numbered migration of ls under the owner it
// recorded, with the bridge's RefuseUnknown when bridge is true. It
// returns what it applied.
func numberedStart(t *testing.T, e engine, db *sql.DB, prefix string, ls []migrate.LegacyLedger, bridge bool) ([]string, error) {
	t.Helper()
	l, err := migrate.NewLedger(e.dialect, prefix+"migrations", migrate.EngineLock(e.dialect, prefix+"migrate"))
	if err != nil {
		t.Fatal(err)
	}
	if bridge {
		l = l.RefuseUnknown()
	}
	var ms []migrate.Migration
	for _, ll := range ls {
		for _, m := range ll.Known {
			m.Owner = oldOwner(ll.Owner)
			ms = append(ms, m)
		}
	}
	return l.ApplyDB(context.Background(), db, ms...)
}

// TestAutoMode_ANumberedReleaseAfterAFreshInstall: the last numbered
// release and this one on a fresh database, in both orders, one after the
// other, never raced, for every store and the outbox. Started after this
// release made the database, it finds every numbered migration recorded in
// its ledger (LegacyLedger.Complete) and runs none, so no backfill runs
// again over rows this release wrote; before, it found its ledger missing
// and ran every migration again. Started first, it makes the database and
// this release adopts it with nothing to complete; started again, it runs
// nothing.
func TestAutoMode_ANumberedReleaseAfterAFreshInstall(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name+"/this release first", func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			cs, ls, cfg := everything(t, e, db, prefix)
			res, err := migrate.Auto(ctx, db, cfg, cs...)
			if err != nil || len(res.Applied) == 0 || len(res.Completed) == 0 {
				t.Fatalf("Auto on a fresh database: %d applied, %d completed: %v", len(res.Applied), len(res.Completed), err)
			}
			for _, bridge := range []bool{false, true} {
				if applied, err := numberedStart(t, e, db, prefix, ls, bridge); err != nil || len(applied) != 0 {
					t.Fatalf("the numbered release (bridge %t) after Auto applied %v: %v", bridge, applied, err)
				}
			}
			res, err = migrate.Auto(ctx, db, cfg, cs...)
			if err != nil || len(res.Applied)+len(res.Adopted)+len(res.Completed) != 0 {
				t.Fatalf("the next start: %+v: %v", res, err)
			}
		})
		t.Run(e.name+"/the numbered release first", func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			cs, ls, cfg := everything(t, e, db, prefix)
			if applied, err := numberedStart(t, e, db, prefix, ls, false); err != nil || len(applied) == 0 {
				t.Fatalf("the numbered release on a fresh database applied %v: %v", applied, err)
			}
			res, err := migrate.Auto(ctx, db, cfg, cs...)
			if err != nil || len(res.Adopted) == 0 || len(res.Completed) != 0 {
				t.Fatalf("Auto after the numbered release: %d adopted, %d completed: %v", len(res.Adopted), len(res.Completed), err)
			}
			for _, c := range res.Applied {
				if len(c.Script) != 0 && !isRename(c) {
					t.Fatalf("Auto after the numbered release changed more than names:\n%s", res.Applied.Text())
				}
			}
			if applied, err := numberedStart(t, e, db, prefix, ls, true); err != nil || len(applied) != 0 {
				t.Fatalf("the numbered release started again applied %v: %v", applied, err)
			}
		})
	}
}

// TestAutoMode_AnOlderDatabaseSwitchesDirectly is a database that stopped
// at 002_schedule_misfire, holding a run and a schedule: the switch creates
// every table added since and runs each backfill those migrations did,
// because the database is older than each of them, so the run gets its
// run_exts and run_infos rows and the schedule its schedule_lasts row.
func TestAutoMode_AnOlderDatabaseSwitchesDirectly(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			_, ls, _ := everything(t, e, db, prefix)
			legacyInstall(t, e, db, prefix, ls[:1], func(_, name string) bool { return name <= "002_schedule_misfire" })
			q := e.dialect.QuoteIdent
			ph := func(n int) string {
				out := make([]string, n)
				for i := range out {
					out[i] = e.dialect.Placeholder(i + 1)
				}
				return strings.Join(out, ", ")
			}
			if _, err := db.Exec("INSERT INTO "+q(prefix+"runs")+" (id, workflow, labels, idem_active, priority, bucket, rate_keys, status, run_at, sig_floor, created_at, finished_at, fail_until, notified, notify_until, ver) VALUES ("+ph(16)+")",
				"r1", "w", "{}", "k1", 0, "", "[]", "pending", 0, 0, 0, 0, 0, 0, 0, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("INSERT INTO "+q(prefix+"schedules")+" (id, workflow, name, cron, location, labels, next_fire, active, declared) VALUES ("+ph(9)+")",
				"s1", "w", "daily", "@daily", "UTC", "{}", 0, 1, 1); err != nil {
				t.Fatal(err)
			}
			c := newClient(t, e, db, prefix)
			var queue, idem string
			if err := db.QueryRow("SELECT queue, idem_key FROM "+q(prefix+"run_exts")+" WHERE run_id = "+e.dialect.Placeholder(1), "r1").Scan(&queue, &idem); err != nil || queue != "default" || idem != "k1" {
				t.Fatalf("the run's run_exts row: %q %q %v", queue, idem, err)
			}
			var nodes string
			if err := db.QueryRow("SELECT nodes FROM "+q(prefix+"run_infos")+" WHERE run_id = "+e.dialect.Placeholder(1), "r1").Scan(&nodes); err != nil || nodes != "[]" {
				t.Fatalf("the run's run_infos row: %q %v", nodes, err)
			}
			if n := countRows(t, e, db, prefix+"schedule_lasts"); n != 1 {
				t.Fatalf("schedule_lasts holds %d rows, want the schedule's", n)
			}
			st, err := c.MigrationStatus(ctx)
			if err != nil || !st.Current() {
				t.Fatalf("MigrationStatus after the switch: %+v, %v", st, err)
			}
		})
	}
}

// TestAutoMode_AdoptionRefusals: a numbered row whose checksum is not the
// script's refuses its owner, with nothing of that owner adopted or
// changed. (A numbered row no release of this code wrote is
// TestMigrateRefusesAnUnknownNumberedMigration.)
func TestAutoMode_AdoptionRefusals(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			_, ls, _ := everything(t, e, db, prefix)
			legacyInstall(t, e, db, prefix, ls[:2], all)
			q := e.dialect.QuoteIdent
			if _, err := db.Exec("UPDATE "+q(prefix+"migrations")+" SET "+q("checksum")+" = 'edited' WHERE "+q("name")+" = "+e.dialect.Placeholder(1), "001_initial"); err != nil {
				t.Fatal(err)
			}
			c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Migrate(ctx); !errors.Is(err, migrate.ErrChecksumMismatch) {
				t.Fatalf("Migrate over an edited numbered row: %v, want migrate.ErrChecksumMismatch", err)
			}
			var n int
			if err := db.QueryRow("SELECT COUNT(*) FROM "+q(prefix+"sqlb_migrations")+" WHERE "+q("owner")+" = "+e.dialect.Placeholder(1),
				ownerFor(sqlstore.MigrationOwner, prefix)).Scan(&n); err != nil || n != 0 {
				t.Fatalf("a refused adoption recorded %d rows of the queue's owner (%v)", n, err)
			}
		})
	}
}

// TestAutoMode_ANonDefaultPrefixKeepsItsOwnLedger: two prefixes in one
// database switch on their own: each owner ends in @<prefix>, the numbered
// rows prefix a recorded under the plain owner names are adopted under its
// @<prefix> owners, each prefix has its own ledger, and one prefix's rows
// never reach the other's.
func TestAutoMode_ANonDefaultPrefixKeepsItsOwnLedger(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, _ := e.open(t)
			a, b := "pa"+randHex(3)+"_", "pb"+randHex(3)+"_"
			quote := `"`
			if e.name == "mysql" {
				quote = "`"
			}
			t.Cleanup(func() { dropTables(db, a, quote); dropTables(db, b, quote) })
			_, ls, _ := everything(t, e, db, a)
			n := legacyInstall(t, e, db, a, ls[:8], all)
			for _, p := range []string{a, b} {
				c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(p))
				if err != nil {
					t.Fatal(err)
				}
				for _, ct := range c.Contributions() {
					if !strings.HasSuffix(ct.Owner, "@"+p) {
						t.Fatalf("owner %q under prefix %q", ct.Owner, p)
					}
				}
				if err := c.Migrate(ctx); err != nil {
					t.Fatalf("prefix %s: %v", p, err)
				}
			}
			q := e.dialect.QuoteIdent
			// baselines counts the rows adopted from an old ledger: a fresh
			// prefix's ledger also holds the baseline rows completing its
			// own old ledger wrote (made by the definitions), which are not.
			baselines := func(p string) int {
				var n int
				if err := db.QueryRow("SELECT COUNT(*) FROM " + q(p+"sqlb_migrations") + " WHERE " + q("kind") + " = 'baseline' AND " + q("detail") + " LIKE 'adopted%'").Scan(&n); err != nil {
					t.Fatal(err)
				}
				return n
			}
			if got := baselines(a); got != n {
				t.Fatalf("prefix %s adopted %d of its %d numbered rows (recorded under the owners without @%s)", a, got, n, a)
			}
			if got := baselines(b); got != 0 {
				t.Fatalf("prefix %s adopted %d rows of prefix %s", b, got, a)
			}
			if got := countRows(t, e, db, b+"migrations"); got != n {
				t.Fatalf("prefix %s's own numbered ledger holds %d rows, want its %d, kept complete for its numbered releases", b, got, n)
			}
		})
	}
}

// TestAutoMode_DefaultPrefixKeepsTheOwnerNames: with the default prefix
// and no schema the owners are the names the numbered releases used, so
// an app's ledger reads the same owners it always did.
func TestAutoMode_DefaultPrefixKeepsTheOwnerNames(t *testing.T) {
	db, _ := openSQLite(t)
	c, err := sqlstore.New(db, sqlb.SQLiteDialect{})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, ct := range c.Contributions() {
		got = append(got, ct.Owner)
	}
	want := []string{sqlstore.MigrationOwner, sqlstore.UniqueMigrationOwner, sqlstore.DebounceMigrationOwner, sqlstore.OutputMigrationOwner,
		sqlstore.JournalMigrationOwner, sqlstore.BucketMigrationOwner, sqlstore.DataMigrationOwner, sqlstore.InboxMigrationOwner}
	if !slices.Equal(got, want) {
		t.Fatalf("owners %v, want %v", got, want)
	}
	if cfg := c.MigrateConfig(); cfg.Ledger.Table != "wf_sqlb_migrations" || cfg.Ledger.Lock.Name != "wf_migrate" || len(cfg.Legacy) != len(want) {
		t.Fatalf("MigrateConfig: ledger %q lock %q, %d legacy entries", cfg.Ledger.Table, cfg.Ledger.Lock.Name, len(cfg.Legacy))
	}
}
