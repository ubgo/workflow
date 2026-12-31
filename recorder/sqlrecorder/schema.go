package sqlrecorder

import (
	"fmt"
	"strings"
)

// Schema is the SQL that creates the store's tables, for a DBA's pipeline;
// Migrate runs those whose table or index is missing. Every statement is
// safe to run again.
func (s *Store) Schema() []string {
	tables, indexes := s.schema()
	var out []string
	for _, o := range append(tables, indexes...) {
		out = append(out, o.stmt)
	}
	return out
}

// object is a table or an index, by its full name, and the SQL that makes it.
type object struct{ name, stmt string }

// ddl is a table of the store: its columns and its indexes. {key}, {text} and
// {blob} stand for a dialect's types.
type ddl struct {
	name    string
	columns string
	indexes []index
}

// index is an index of a table, by its name and its columns.
type index struct{ name, columns string }

// callFields are the columns of a call but the run's id, in calls and in
// archive_calls: one that is new needs an upgrade of both.
const callFields = `  instance {key} NOT NULL,
  attempt BIGINT NOT NULL,
  ckey {key} NOT NULL,
  cid {text} NOT NULL,
  kind {key} NOT NULL,
  action {text} NOT NULL,
  status {key} NOT NULL,
  child {text} NOT NULL,
  tries BIGINT NOT NULL,
  snoozes BIGINT NOT NULL,
  output {blob},
  output_size BIGINT NOT NULL,
  output_codec {text} NOT NULL,
  err_msg {text},
  err_code {text},
  started BIGINT NOT NULL,
  ended BIGINT NOT NULL,
  seq BIGINT NOT NULL,
  seen BIGINT NOT NULL,
  unknown_outcome BIGINT NOT NULL DEFAULT 0,
  unsure BIGINT NOT NULL DEFAULT 0,
`

var ddls = []ddl{
	{"runs", `  id {key} NOT NULL PRIMARY KEY,
  flow {key} NOT NULL,
  rkey {text} NOT NULL,
  version BIGINT NOT NULL,
  instance {key} NOT NULL,
  generation BIGINT NOT NULL,
  attempt BIGINT NOT NULL,
  labels {text},
  source {key} NOT NULL,
  status {key} NOT NULL,
  err_msg {text},
  err_code {text},
  output {blob},
  output_size BIGINT NOT NULL,
  output_codec {text} NOT NULL,
  input {blob},
  input_size BIGINT NOT NULL,
  input_codec {text} NOT NULL,
  created BIGINT NOT NULL,
  ended BIGINT NOT NULL,
  seen BIGINT NOT NULL,
  copied BIGINT NOT NULL,
  synced {text} NOT NULL,
  trimmed BIGINT NOT NULL`, []index{{"runs_created", "created, id"}, {"runs_ended", "status, ended"}, {"runs_flow", "flow, created"}}},
	{"calls", "  run_id {key} NOT NULL,\n" + callFields + "  PRIMARY KEY (run_id, instance, attempt, ckey)", nil},
	// labels are found by digests of their key and value (64 hex digits
	// each), so a label of any length and case is indexed exactly; k and v
	// keep the text
	{"labels", `  run_id {key} NOT NULL,
  kh {key} NOT NULL,
  vh {key} NOT NULL,
  k {text} NOT NULL,
  v {text} NOT NULL,
  PRIMARY KEY (run_id, kh)`, []index{{"labels_kv", "kh, vh"}}},
	{"archive", `  id {key} NOT NULL PRIMARY KEY,
  flow {key} NOT NULL,
  ended BIGINT NOT NULL,
  body {blob} NOT NULL,
  output {blob},
  input {blob},
  copies BIGINT NOT NULL DEFAULT 0`, []index{{"archive_ended", "ended"}}},
	{"archive_calls", "  run_id {key} NOT NULL,\n  copy BIGINT NOT NULL,\n" + callFields + "  PRIMARY KEY (run_id, copy, instance, attempt, ckey)", nil},
	{"archive_left", "  run_id {key} NOT NULL PRIMARY KEY", nil},
}

// schema is the store's tables, and the indexes a dialect makes apart: one
// that writes them inside CREATE TABLE has none.
func (s *Store) schema() (tables, indexes []object) {
	types := strings.NewReplacer("{key}", s.d.key, "{text}", s.d.text, "{blob}", s.d.blob)
	for _, t := range ddls {
		inside := types.Replace(t.columns)
		for _, x := range t.indexes {
			name := s.table(x.name)
			if s.d.inlineIdx {
				inside += fmt.Sprintf(",\n  INDEX %s (%s)", name, x.columns)
				continue
			}
			indexes = append(indexes, object{name, fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (%s)", name, s.table(t.name), x.columns)})
		}
		tables = append(tables, object{s.table(t.name), fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (\n%s\n)%s", s.table(t.name), inside, s.d.table)})
	}
	return tables, indexes
}

// openTables takes the metadata lock of each table a write may use, before
// the write holds any row. MySQL looks for deadlocks among row locks and
// among metadata locks, never across the two: a write that held a row and
// then came to its next table could wait there behind an ALTER TABLE, the
// ALTER for another write, and that one for the row. FOR UPDATE makes it the
// lock a change needs (one for reading would have to be raised later, which
// an ALTER under way refuses as a deadlock); no row matches, so none is
// locked.
func (s *Store) openTables() string {
	q := "SELECT 1 FROM " + s.table("runs") + ", " + s.table("calls") + ", " + s.table("labels")
	if s.archiveTable {
		q += ", " + s.table("archive") + ", " + s.table("archive_calls") + ", " + s.table("archive_left")
	}
	return q + " WHERE 1 = 0 FOR UPDATE"
}
