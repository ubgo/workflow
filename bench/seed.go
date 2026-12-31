//go:build !v02

package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow"
)

// seedClones fills the store with n copies of one queued run of fl, made by
// SQL from a template run the engine created: the run row and every row
// keyed by the run in other tables, with the template's id replaced by a
// fresh one in every text and blob column (the state blob names its run).
// A clone is a queued run a worker of fl can take like any other. Going
// through Start for a million rows would take as long as the benchmark;
// the clones only make the table that big.
func (w *wfStore) seedClones(ctx context.Context, fl workflow.Flow[msg, int], n, size int) (time.Duration, error) {
	start := time.Now()
	eng := w.newEngine(engineStartOnly()...)
	h, err := fl.Start(ctx, eng, padded(msg{K: "backlog"}, size))
	if err != nil {
		return 0, fmt.Errorf("template: %w", err)
	}
	tmpl := string(h.Ref().ID)
	tables, err := w.runTables(ctx)
	if err != nil {
		return 0, err
	}
	const chunk = 50_000
	for done := 0; done < n; done += chunk {
		k := min(chunk, n-done)
		if err := w.cloneChunk(ctx, tmpl, tables, k, done); err != nil {
			return 0, fmt.Errorf("clone rows %d..%d: %w", done, done+k, err)
		}
	}
	if err := w.analyze(ctx); err != nil {
		return 0, err
	}
	return time.Since(start), nil
}

// keyedTable is a table with rows per run: its run column and the rest.
type keyedTable struct {
	name    string
	runCol  string
	cols    []string
	textish map[string]string // text ("text") and binary ("bytea") columns: the template id is replaced in them
}

// runTables finds the runs table and every table with a column named run.
func (w *wfStore) runTables(ctx context.Context) ([]keyedTable, error) {
	names, err := w.tableNames(ctx)
	if err != nil {
		return nil, err
	}
	var out []keyedTable
	for _, t := range names {
		cols, types, err := w.columns(ctx, t)
		if err != nil {
			return nil, err
		}
		kt := keyedTable{name: t, cols: cols, textish: map[string]string{}}
		for i, c := range cols {
			ty := strings.ToLower(types[i])
			switch {
			case strings.Contains(ty, "blob") || strings.Contains(ty, "bytea"):
				kt.textish[c] = "bytea"
			case strings.Contains(ty, "text") || strings.Contains(ty, "char") || strings.Contains(ty, "json"):
				kt.textish[c] = "text"
			}
			if (t == prefix+"runs" && c == "id") || (t != prefix+"runs" && c == "run") {
				kt.runCol = c
			}
		}
		if kt.runCol != "" {
			out = append(out, kt)
		}
	}
	return out, nil
}

func (w *wfStore) tableNames(ctx context.Context) ([]string, error) {
	q := "SELECT tablename FROM pg_tables WHERE schemaname = current_schema() AND starts_with(tablename, $1)"
	if w.engine == "sqlite" {
		q = "SELECT name FROM sqlite_master WHERE type = 'table' AND substr(name, 1, length(?)) = ?"
	}
	args := []any{prefix}
	if w.engine == "sqlite" {
		args = append(args, prefix)
	}
	rows, err := w.db().QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (w *wfStore) columns(ctx context.Context, table string) (names, types []string, err error) {
	if w.engine == "postgres" {
		rows, err := w.db().QueryContext(ctx, "SELECT column_name, data_type FROM information_schema.columns"+
			" WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position", table)
		if err != nil {
			return nil, nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var n, t string
			if err := rows.Scan(&n, &t); err != nil {
				return nil, nil, err
			}
			names, types = append(names, n), append(types, t)
		}
		return names, types, rows.Err()
	}
	rows, err := w.db().QueryContext(ctx, "SELECT name, type FROM pragma_table_info(?) ORDER BY cid", table)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var n, t string
		if err := rows.Scan(&n, &t); err != nil {
			return nil, nil, err
		}
		names, types = append(names, n), append(types, t)
	}
	return names, types, rows.Err()
}

// timeCols are the run row's times; each clone gets its own, a microsecond
// apart and older than the template, so the clones are spread over the
// claim index the way runs started one after another are, not one tie.
var timeCols = map[string]bool{"claim_at": true, "wake_at": true, "due_at": true, "created_at": true}

// cloneChunk makes k clones in one transaction: k fresh ids in a temporary
// table, then each keyed table's template rows copied once per id. base is
// the number of clones made before, so every clone's times differ.
func (w *wfStore) cloneChunk(ctx context.Context, tmpl string, tables []keyedTable, k, base int) error {
	tx, err := w.db().BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	pgdb := w.engine == "postgres"
	if pgdb {
		if _, err := tx.ExecContext(ctx, "CREATE TEMP TABLE bench_ids (g bigint, nid text) ON COMMIT DROP"); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO bench_ids SELECT g + $2, 'r_' || md5(random()::text || clock_timestamp()::text || g::text)"+
			" FROM generate_series(1, $1) g", k, base); err != nil {
			return err
		}
	} else {
		if _, err := tx.ExecContext(ctx, "CREATE TEMP TABLE IF NOT EXISTS bench_ids (g integer, nid text)"); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM bench_ids"); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?)"+
			" INSERT INTO bench_ids SELECT x + ?, 'r_' || lower(hex(randomblob(16))) FROM c", k, base); err != nil {
			return err
		}
	}
	for _, t := range tables {
		sel := make([]string, len(t.cols))
		for i, c := range t.cols {
			q := `t."` + c + `"`
			switch {
			case c == t.runCol:
				sel[i] = "i.nid"
			case t.name == prefix+"runs" && timeCols[c]:
				sel[i] = q + " - i.g * 1000"
			case t.textish[c] == "bytea" && pgdb:
				sel[i] = "convert_to(replace(convert_from(" + q + ", 'UTF8'), " + w.mark(1) + ", i.nid), 'UTF8')"
			case t.textish[c] == "text" && pgdb:
				sel[i] = "replace(" + q + ", " + w.mark(1) + ", i.nid)"
			case t.textish[c] != "":
				sel[i] = "CASE WHEN typeof(" + q + ") = 'blob' " +
					"THEN CAST(replace(CAST(" + q + " AS TEXT), ?, i.nid) AS BLOB) ELSE replace(" + q + ", ?, i.nid) END"
			default:
				sel[i] = q
			}
		}
		quoted := make([]string, len(t.cols))
		for i, c := range t.cols {
			quoted[i] = `"` + c + `"`
		}
		stmt := "INSERT INTO " + t.name + " (" + strings.Join(quoted, ", ") + ") SELECT " + strings.Join(sel, ", ") +
			" FROM " + t.name + " t CROSS JOIN bench_ids i WHERE t.\"" + t.runCol + "\" = " + w.mark(1)
		var args []any
		if pgdb {
			args = []any{tmpl}
		} else {
			for range strings.Count(stmt, "?") {
				args = append(args, tmpl)
			}
		}
		if _, err := tx.ExecContext(ctx, stmt, args...); err != nil {
			return fmt.Errorf("%s: %w", t.name, err)
		}
	}
	return tx.Commit()
}
