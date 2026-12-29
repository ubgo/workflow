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

// schema is the store's tables, and the indexes a dialect makes apart.
func (s *Store) schema() (tables, indexes []object) {
	d, p := s.d, s.prefix
	k, t, bl := d.key, d.text, d.blob
	runs := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %sruns (
  id %s NOT NULL PRIMARY KEY,
  flow %s NOT NULL,
  rkey %s NOT NULL,
  version BIGINT NOT NULL,
  instance %s NOT NULL,
  generation BIGINT NOT NULL,
  attempt BIGINT NOT NULL,
  labels %s,
  source %s NOT NULL,
  status %s NOT NULL,
  err_msg %s,
  err_code %s,
  output %s,
  output_size BIGINT NOT NULL,
  output_codec %s NOT NULL,
  input %s,
  input_size BIGINT NOT NULL,
  input_codec %s NOT NULL,
  created BIGINT NOT NULL,
  ended BIGINT NOT NULL,
  seen BIGINT NOT NULL,
  copied BIGINT NOT NULL,
  synced %s NOT NULL,
  trimmed BIGINT NOT NULL%s
)`, p, k, k, t, k, t, k, k, t, t, bl, t, bl, t, t,
		s.inline("runs_created", "created, id", "runs_ended", "status, ended", "runs_flow", "flow, created"))
	calls := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %scalls (
  run_id %s NOT NULL,
  instance %s NOT NULL,
  attempt BIGINT NOT NULL,
  ckey %s NOT NULL,
  cid %s NOT NULL,
  kind %s NOT NULL,
  action %s NOT NULL,
  status %s NOT NULL,
  child %s NOT NULL,
  tries BIGINT NOT NULL,
  snoozes BIGINT NOT NULL,
  output %s,
  output_size BIGINT NOT NULL,
  output_codec %s NOT NULL,
  err_msg %s,
  err_code %s,
  started BIGINT NOT NULL,
  ended BIGINT NOT NULL,
  seq BIGINT NOT NULL,
  seen BIGINT NOT NULL,
  unknown_outcome BIGINT NOT NULL DEFAULT 0,
  unsure BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (run_id, instance, attempt, ckey)
)`, p, k, k, k, t, k, t, k, t, bl, t, t, t)
	// labels are found by digests of their key and value (64 hex digits
	// each), so a label of any length and case is indexed exactly; k and v
	// keep the text
	labels := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %slabels (
  run_id %s NOT NULL,
  kh %s NOT NULL,
  vh %s NOT NULL,
  k %s NOT NULL,
  v %s NOT NULL,
  PRIMARY KEY (run_id, kh)%s
)`, p, k, k, k, t, t, s.inline("labels_kv", "kh, vh"))
	archive := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %sarchive (
  id %s NOT NULL PRIMARY KEY,
  flow %s NOT NULL,
  ended BIGINT NOT NULL,
  body %s NOT NULL%s
)`, p, k, k, bl, s.inline("archive_ended", "ended"))
	for _, t := range []*string{&runs, &calls, &labels, &archive} {
		*t += d.table
	}
	tables = []object{{p + "runs", runs}, {p + "calls", calls}, {p + "labels", labels}, {p + "archive", archive}}
	if !d.inlineIdx {
		indexes = []object{
			s.index("runs_created", "runs", "created, id"),
			s.index("runs_ended", "runs", "status, ended"),
			s.index("runs_flow", "runs", "flow, created"),
			s.index("labels_kv", "labels", "kh, vh"),
			s.index("archive_ended", "archive", "ended"),
		}
	}
	return tables, indexes
}

// inline is the indexes a dialect writes inside CREATE TABLE, as name and
// column pairs.
func (s *Store) inline(pairs ...string) string {
	if !s.d.inlineIdx {
		return ""
	}
	var b strings.Builder
	for i := 0; i+1 < len(pairs); i += 2 {
		fmt.Fprintf(&b, ",\n  INDEX %s%s (%s)", s.prefix, pairs[i], pairs[i+1])
	}
	return b.String()
}

func (s *Store) index(name, table, cols string) object {
	return object{s.prefix + name, fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s%s ON %s%s (%s)", s.prefix, name, s.prefix, table, cols)}
}
