package enginetest

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// TestNamingConvention holds every table and index sqlstore, its outbox and
// sqlrecorder create to the naming convention, on a fresh install on SQLite,
// plain and under a prefix, read from the catalogue:
//
//   - a table's name is the snake_case plural of its type, the prefix's words
//     being part of the type (wf_run_exts is the table of WfRunExt);
//   - an index is named after the type in lower case, its words joined, then
//     its columns (wfrunext_queue), so every index of one table starts with
//     the same base, which is the prefix's words and the table's words
//     without underscores;
//   - a one-column unique key is <table>_<column>_key.
//
// The plural of each type is a decision of its own (consumeds, data), so the
// full list of names is pinned in testdata/names.txt: rewrite it with
// WFTEST_UPDATE_NAMES=1 and review the diff. The migration ledger and its
// lock are sqlb's, not declared here, and are left out.
func TestNamingConvention(t *testing.T) {
	e := engines(t)[0]
	var lines []string
	for _, prefix := range []string{"wf_", "acme_"} {
		db := newDatabase(t, e)
		upgradeAll(t, e, db, prefix)
		tables := names(t, db, "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
		checked := 0
		for _, table := range tables {
			if strings.HasSuffix(table, "migrations") || strings.HasSuffix(table, "_lock") {
				continue
			}
			checked++
			lines = append(lines, "table "+table)
			if !strings.HasPrefix(table, prefix) || strings.ToLower(table) != table {
				t.Errorf("table %s: not a snake_case name under the prefix %s", table, prefix)
			}
			// The table's words without underscores, the last one being its
			// plural: the index base is that, with the last word singular.
			flat := strings.ReplaceAll(table, "_", "")
			base := ""
			for _, ix := range indexesOf(t, db, table) {
				lines = append(lines, "index "+table+" "+ix.name+" ("+strings.Join(ix.cols, ", ")+")")
				if ix.unique && len(ix.cols) == 1 {
					if want := table + "_" + ix.cols[0] + "_key"; ix.name != want {
						t.Errorf("table %s: unique key %s over %s, want %s", table, ix.name, ix.cols[0], want)
					}
					continue
				}
				suffix := "_" + strings.Join(ix.cols, "_")
				b, ok := strings.CutSuffix(ix.name, suffix)
				switch {
				case !ok:
					t.Errorf("table %s: index %s does not end in its columns %s", table, ix.name, suffix)
				case strings.Contains(b, "_") || !strings.HasPrefix(flat, b[:len(b)-1]):
					t.Errorf("table %s: index %s starts with %q, not the table's type in lower case", table, ix.name, b)
				case base != "" && b != base:
					t.Errorf("table %s: index %s starts with %q, another index with %q", table, ix.name, b, base)
				}
				base = b
			}
		}
		if checked < 50 {
			t.Fatalf("checked %d tables under %s, want every one (more than 50): %v", checked, prefix, tables)
		}
	}
	path := filepath.Join("testdata", "names.txt")
	got := strings.Join(lines, "\n") + "\n"
	if os.Getenv("WFTEST_UPDATE_NAMES") != "" {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (write it with WFTEST_UPDATE_NAMES=1)", err)
	}
	if got != string(want) {
		t.Errorf("the names differ from %s; a name change is a breaking change (see CONTRIBUTING), rewrite the file with WFTEST_UPDATE_NAMES=1 and review it:\n%s",
			path, lineDiff(strings.Split(got, "\n"), strings.Split(string(want), "\n")))
	}
}

// sqliteIndex is one index SQLite holds, from pragma index_list.
type sqliteIndex struct {
	name   string
	unique bool
	cols   []string
}

// indexesOf is every index of table but its primary key, by name.
func indexesOf(t *testing.T, db *sql.DB, table string) []sqliteIndex {
	t.Helper()
	var out []sqliteIndex
	for _, n := range names(t, db, "SELECT name FROM pragma_index_list('"+table+"') WHERE origin <> 'pk' ORDER BY name") {
		var unique bool
		if err := db.QueryRow("SELECT \"unique\" FROM pragma_index_list('"+table+"') WHERE name = ?", n).Scan(&unique); err != nil {
			t.Fatal(err)
		}
		out = append(out, sqliteIndex{name: n, unique: unique, cols: names(t, db, "SELECT name FROM pragma_index_info('"+n+"') ORDER BY seqno")})
	}
	return out
}

// names is the one text column q returns, in order.
func names(t *testing.T, db *sql.DB, q string) []string {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	var out []string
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
	return slices.Clip(out)
}
