package enginetest

import (
	"compress/gzip"
	"context"
	"database/sql"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	drivermysql "github.com/ubgo/sqlb/contrib/driver-mysql"
	driverpgx "github.com/ubgo/sqlb/contrib/driver-pgx"
	driversqlite "github.com/ubgo/sqlb/contrib/driver-sqlite"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// The upgrade to the naming convention. Every release before it named its
// tables and indexes as it chose (wf_run_ext, wf_runs_status); this one
// names them by one convention (wf_run_exts, wfrun_status_workflow) and
// renames a database an earlier release made in place on the next Migrate.
// testdata/upgrade/v0.2.12 holds, for each engine, plain and under the t_
// prefix, the database v0.2.12 leaves: every table of sqlstore, its outbox
// and recorder/sqlrecorder (archive table included), with rows written
// through that release's API. scripts/upgrade-fixtures makes them.

// upgradeRelease is the release the fixtures were made by.
const upgradeRelease = "v0.2.12"

// fixtureTables are tables the fixture holds rows in, by their name in
// that release and their name now, both after the prefix: some the naming
// convention renames, some it keeps.
var fixtureTables = [][2]string{
	{"runs", "runs"},
	{"run_ext", "run_exts"},
	{"run_info", "run_infos"},
	{"run_labels", "run_labels"},
	{"schedules", "schedules"},
	{"schedule_last", "schedule_lasts"},
	{"outbox", "outboxes"},
	{"lineage", "lineages"},
	{"journal", "journals"},
	{"data", "data"},
	{"inbox", "inboxes"},
	{"rec_runs", "rec_runs"},
}

// newDatabase is a database of its own on e's server, dropped at the end,
// for a case that needs the default table names or a second database to
// compare with. SQLite is a file of its own.
func newDatabase(t *testing.T, e engine) *sql.DB {
	t.Helper()
	switch e.name {
	case "sqlite":
		db, err := driversqlite.Open(filepath.Join(t.TempDir(), "up.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	case "postgres":
		admin, err := driverpgx.Open(os.Getenv(envPostgresDSN))
		if err != nil {
			t.Fatal(err)
		}
		name := "wfup_" + randHex(6)
		if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
			t.Fatalf("a database of its own: %v", err)
		}
		u, err := url.Parse(os.Getenv(envPostgresDSN))
		if err != nil {
			t.Fatalf("%s is not a URL: %v", envPostgresDSN, err)
		}
		u.Path = "/" + name
		db, err := driverpgx.Open(u.String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = db.Close()
			_, _ = admin.Exec("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)")
			_ = admin.Close()
		})
		return db
	}
	cfg := mysqlConfig(t)
	admin, err := drivermysql.Open(cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	name := "wfup_" + randHex(6)
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatalf("a database of its own: %v", err)
	}
	cfg.DBName = name
	db, err := drivermysql.Open(cfg.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Close()
		_, _ = admin.Exec("DROP DATABASE IF EXISTS " + name)
		_ = admin.Close()
	})
	return db
}

// mysqlConfig is the MySQL test DSN, parsed.
func mysqlConfig(t *testing.T) *mysql.Config {
	t.Helper()
	cfg, err := mysql.ParseDSN(os.Getenv(envMySQLDSN))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// loadFixture makes the database the fixture of e and tag holds: on SQLite
// the file itself, elsewhere the dump run on a new database.
func loadFixture(t *testing.T, e engine, tag string) *sql.DB {
	t.Helper()
	name := e.name + "-" + tag + ".sql.gz"
	if e.name == "sqlite" {
		name = "sqlite-" + tag + ".db.gz"
	}
	f, err := os.Open(filepath.Join("testdata", "upgrade", upgradeRelease, name))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(z)
	if err != nil {
		t.Fatal(err)
	}
	if e.name == "sqlite" {
		path := filepath.Join(t.TempDir(), "fixture.db")
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		db, err := driversqlite.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db := newDatabase(t, e)
	loader := db
	if e.name == "mysql" {
		// One script of many statements needs multiStatements on MySQL.
		var name string
		if err := db.QueryRow("SELECT DATABASE()").Scan(&name); err != nil {
			t.Fatal(err)
		}
		cfg := mysqlConfig(t)
		cfg.DBName, cfg.MultiStatements = name, true
		multi, err := drivermysql.Open(cfg.FormatDSN())
		if err != nil {
			t.Fatal(err)
		}
		defer multi.Close()
		loader = multi
	}
	if _, err := loader.Exec(string(body)); err != nil {
		t.Fatalf("loading the %s fixture: %v", upgradeRelease, err)
	}
	return db
}

// upgradeAll is this release's next start on db under prefix: every
// sqlstore owner and the outbox in one migrate.Auto run, as Client.Migrate
// and the stores' Migrate do, then sqlrecorder's Migrate with its archive
// table. It returns the Auto run's result.
func upgradeAll(t *testing.T, e engine, db *sql.DB, prefix string) migrate.Result {
	t.Helper()
	ctx := context.Background()
	cs, _, cfg := everything(t, e, db, prefix)
	res, err := migrate.Auto(ctx, db, cfg, cs...)
	if err != nil {
		t.Fatalf("the upgrade: %v\n%s", err, res.Applied.Text())
	}
	rec, err := sqlrecorder.New(db, recorderDialect(e), sqlrecorder.WithTablePrefix(prefix+"rec_"), sqlrecorder.WithArchiveTable())
	if err != nil {
		t.Fatal(err)
	}
	if err := rec.Migrate(ctx); err != nil {
		t.Fatalf("sqlrecorder's upgrade: %v", err)
	}
	return res
}

// recorderDialect is sqlrecorder's name for e's engine.
func recorderDialect(e engine) sqlrecorder.Dialect {
	switch e.name {
	case "postgres":
		return sqlrecorder.Postgres
	case "mysql":
		return sqlrecorder.MySQL
	}
	return sqlrecorder.SQLite
}

// rowCounts is the row count of each fixture table on db, by its name in
// the fixture's release (before) or now.
func rowCounts(t *testing.T, e engine, db *sql.DB, prefix string, now bool) []int {
	t.Helper()
	var out []int
	for _, pair := range fixtureTables {
		name := prefix + pair[0]
		if now {
			name = prefix + pair[1]
		}
		out = append(out, countRows(t, e, db, name))
	}
	return out
}

// TestUpgrade_ThePreviousReleaseIsRenamedInPlace is the next start of this
// release on the database the previous release made, on every engine,
// plain and prefixed: it renames every table, index and unique key the
// naming convention changes, in place, and nothing else (every schema change is a
// rename; the backfills count as done through Formerly); every row stays;
// the database then reads exactly as a fresh install of this release
// (schemaOf: tables, columns, defaults, keys, indexes, constraints,
// sequences); a second start applies nothing; and new rows go on from the
// old ones (the serial keys' sequences continue).
func TestUpgrade_ThePreviousReleaseIsRenamedInPlace(t *testing.T) {
	for _, tag := range []string{"plain", "t"} {
		prefix := "wf_"
		if tag == "t" {
			prefix = "t_"
		}
		for _, e := range engines(t) {
			t.Run(e.name+"/"+tag, func(t *testing.T) {
				ctx := context.Background()
				db := loadFixture(t, e, tag)
				before := rowCounts(t, e, db, prefix, false)
				if slices.Contains(before, 0) {
					t.Fatalf("a fixture table holds no row: %v", before)
				}

				res := upgradeAll(t, e, db, prefix)
				for _, c := range res.Applied {
					if len(c.Script) != 0 && !isRename(c) {
						t.Errorf("the upgrade changed more than names: %s %s %s", c.Owner, c.Object, c.Detail)
					}
				}
				for _, f := range res.Findings {
					t.Errorf("finding: %v", f)
				}
				if got := rowCounts(t, e, db, prefix, true); !slices.Equal(got, before) {
					t.Errorf("rows after the upgrade %v, before %v", got, before)
				}
				if again := upgradeAll(t, e, db, prefix); len(again.Applied) != 0 {
					t.Errorf("a second start applied\n%s", again.Applied.Text())
				}

				fresh := newDatabase(t, e)
				upgradeAll(t, e, fresh, prefix)
				if got, want := schemaOf(t, e, db, false), schemaOf(t, e, fresh, false); !slices.Equal(got, want) {
					t.Errorf("the upgraded database differs from a fresh install:\n%s", lineDiff(got, want))
				}

				// New rows go on from the old ones.
				c, err := sqlstore.New(db, e.dialect, sqlstore.WithTablePrefix(prefix), sqlstore.WithEnqueueOnly())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := c.Enqueue(ctx, workflow.Job{Workflow: "invoice", IdempotencyKey: "order-2"}); err != nil {
					t.Fatalf("an enqueue after the upgrade: %v", err)
				}
				ob, err := outbox.New(db, e.dialect, outbox.WithTablePrefix(prefix))
				if err != nil {
					t.Fatal(err)
				}
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := ob.Write(ctx, tx, workflow.Job{Workflow: "notify"}); err != nil {
					t.Fatalf("an outbox write after the upgrade: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
				var maxSeq, n int
				if err := db.QueryRow("SELECT MAX(seq), COUNT(*) FROM "+e.dialect.QuoteIdent(prefix+"outboxes")).Scan(&maxSeq, &n); err != nil || maxSeq != n || n != 3 {
					t.Errorf("the outbox after a write: max seq %d of %d rows (%v), want 3 of 3", maxSeq, n, err)
				}
			})
		}
	}
}

// TestUpgrade_ANumberedInstallIsRenamedInPlace is the same for a database
// the numbered releases (up to v0.2.7) made, which this release adopts
// through the old ledger: adopted and renamed in the same start, nothing
// else changed, and then the same as a fresh install.
func TestUpgrade_ANumberedInstallIsRenamedInPlace(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db := newDatabase(t, e)
			cs, ls, cfg := everything(t, e, db, "wf_")
			legacyInstall(t, e, db, "wf_", ls, all)
			res, err := migrate.Auto(ctx, db, cfg, cs...)
			if err != nil {
				t.Fatalf("the upgrade: %v\n%s", err, res.Applied.Text())
			}
			if len(res.Adopted) == 0 {
				t.Error("nothing adopted from the numbered ledger")
			}
			for _, c := range res.Applied {
				if len(c.Script) != 0 && !isRename(c) {
					t.Errorf("the upgrade changed more than names: %s %s %s", c.Owner, c.Object, c.Detail)
				}
			}
			fresh := newDatabase(t, e)
			fcs, _, fcfg := everything(t, e, fresh, "wf_")
			if _, err := migrate.Auto(ctx, fresh, fcfg, fcs...); err != nil {
				t.Fatal(err)
			}
			if got, want := schemaOf(t, e, db, true), schemaOf(t, e, fresh, true); !slices.Equal(got, want) {
				t.Errorf("the upgraded database differs from a fresh install:\n%s", lineDiff(got, want))
			}
		})
	}
}

// schemaOf is db's schema, one sorted line per object, as the engine's
// catalogue reads it: on Postgres every column (type, NOT NULL, default),
// constraint, index and sequence of the current schema; on MySQL each
// table, column and index from information_schema; on SQLite each object's
// stored SQL. Two
// databases with the same lines have the same tables under the same names.
//
// A numbered release wrote its SQLite tables in its own text, with inline
// UNIQUE keys SQLite names sqlite_autoindex_<table>_<n>, which auto mode
// matches to its declared unique index by columns, so for such a database
// (numbered) SQLite's lines are the catalogue's structure instead: each
// column (type, NOT NULL, default, key position), each index by name and
// columns, and each unique key by its columns alone.
func schemaOf(t *testing.T, e engine, db *sql.DB, numbered bool) []string {
	t.Helper()
	var out []string
	collect := func(q string) {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
	}
	switch e.name {
	case "postgres":
		collect(`SELECT 'column ' || c.relname || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod) || ' ' || a.attnotnull || ' ' || COALESCE(pg_get_expr(d.adbin, d.adrelid), '')
			FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
			WHERE c.relnamespace = current_schema()::regnamespace AND c.relkind = 'r'`)
		collect(`SELECT 'constraint ' || c.relname || ' ' || con.conname || ' ' || pg_get_constraintdef(con.oid)
			FROM pg_constraint con JOIN pg_class c ON c.oid = con.conrelid WHERE c.relnamespace = current_schema()::regnamespace`)
		collect(`SELECT 'index ' || indexname || ' ' || indexdef FROM pg_indexes WHERE schemaname = current_schema()`)
		collect(`SELECT 'sequence ' || relname FROM pg_class WHERE relnamespace = current_schema()::regnamespace AND relkind = 'S'`)
	case "mysql":
		// From information_schema, not SHOW CREATE TABLE: a table loaded
		// from a dump prints CHARACTER SET beside each column's COLLATE
		// where a table MySQL made does not, with the same catalogue.
		collect(`SELECT CONCAT('table ', table_name, ' ', engine, ' ', table_collation) FROM information_schema.tables WHERE table_schema = DATABASE()`)
		collect(`SELECT CONCAT('column ', table_name, '.', column_name, ' ', ordinal_position, ' ', column_type, ' ', is_nullable, ' ', COALESCE(column_default, 'NULL'), ' ',
				COALESCE(collation_name, ''), ' ', extra) FROM information_schema.columns WHERE table_schema = DATABASE()`)
		collect(`SELECT CONCAT('index ', table_name, ' ', index_name, ' ', non_unique, ' ', seq_in_index, ' ', column_name, ' ', COALESCE(sub_part, ''))
			FROM information_schema.statistics WHERE table_schema = DATABASE()`)
	default:
		if !numbered {
			collect(`SELECT type || ' ' || name || ' ' || COALESCE(sql, '') FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'`)
			break
		}
		// An INTEGER PRIMARY KEY is the rowid, which holds no NULL whether
		// its declaration says NOT NULL (auto mode's) or not (the numbered
		// releases'), so its NOT NULL flag is left out.
		collect(`SELECT 'column ' || m.name || '.' || c.name || ' ' || c.type || ' ' ||
				CASE WHEN c.pk = 1 AND upper(c.type) = 'INTEGER' THEN 'rowid' ELSE c."notnull" END || ' ' || COALESCE(c.dflt_value, '') || ' ' || c.pk
			FROM sqlite_master m JOIN pragma_table_info(m.name) c WHERE m.type = 'table' AND m.name NOT LIKE 'sqlite_%'`)
		collect(`SELECT CASE WHEN i."unique" THEN 'unique ' || m.name ELSE 'index ' || m.name || ' ' || i.name END || ' (' ||
				(SELECT group_concat(name, ', ') FROM (SELECT x.name FROM pragma_index_info(i.name) x ORDER BY x.seqno)) || ')'
			FROM sqlite_master m JOIN pragma_index_list(m.name) i WHERE m.type = 'table' AND m.name NOT LIKE 'sqlite_%' AND i.origin <> 'pk'`)
	}
	slices.Sort(out)
	return out
}

// lineDiff is the lines only one of got and want has, each marked.
func lineDiff(got, want []string) string {
	var b strings.Builder
	for _, l := range got {
		if !slices.Contains(want, l) {
			fmt.Fprintf(&b, "  upgraded only: %s\n", l)
		}
	}
	for _, l := range want {
		if !slices.Contains(got, l) {
			fmt.Fprintf(&b, "  fresh only:    %s\n", l)
		}
	}
	return b.String()
}
