package sqlstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/events"
)

// LineageStore is a durable events.LineageStore: every lineage record is a
// row of the append-only table <prefix>lineages, so events.Datasets in
// every process sharing the database sees every produced version and every
// version a trigger consumed, and lineage queries (events.Producers,
// Consumers, Outputs, Inputs) answer for the whole fleet. Like
// AggregateStore it needs no running Client: build it with
// NewLineageStore over any *sql.DB (an app on Hatchet or Redis with a
// database), or take Client.LineageStore.
//
//	store := c.LineageStore() // after store.Migrate(ctx)
//	ds, err := events.NewDatasets(bus, events.WithLineage(store))
//
// Record is idempotent across processes: each row carries the SHA-256 of
// its identifying fields (Kind, Dataset, Version, Run, Workflow, Step,
// Trigger) under a unique constraint, so a second Record of the same fact,
// from this process or another, loses the insert and is ignored, keeping
// the first one's Meta and At. Find orders by At, latest first, ties in
// reverse order of recording (the auto-numbered id), with indexes for the
// queries Datasets and the lineage helpers make: by dataset and kind, by
// run, and by trigger and dataset. At is stored as Unix seconds and
// nanoseconds, so every time.Time keeps its exact instant (returned in
// UTC); Meta is stored as JSON.
//
//ds:def id=sql-lineagestore-dvvv742n owner=@khanakia stability=stable
type LineageStore struct {
	st    *store
	names *strings.Replacer // {lineages} -> quoted name
}

var _ events.LineageStore = (*LineageStore)(nil)

// LineageMigrationOwner is the ledger owner of LineageStore's migrations:
// a list of its own, applied by LineageStore.Migrate, so a database with
// no sqlstore queue gets only the lineage table. Client.Migrate does not
// apply it: call Migrate on the store.
//
//ds:def id=sql-lineagemigrationowner-sfgeqp26 owner=@khanakia stability=stable
const LineageMigrationOwner = "ubgo/workflow/sqlstore/lineage"

// tblLineage is LineageStore's table stem, resolved by the store itself
// because the table belongs to its own owner.
//
//ds:def id=sql-tbllineage-6729y5yp owner=@khanakia stability=stable
const tblLineage = "lineages"

// NewLineageStore returns the lineage store over db for dialect d. Of the
// Options, WithTablePrefix, WithSchema, WithTxAttempts and
// WithErrorClassifier apply; the others configure a Client and are
// ignored. Call Migrate before the first Record.
//
//ds:def id=sql-newlineagestore-j9tgbj56 owner=@khanakia stability=stable
func NewLineageStore(db *sql.DB, d sqlb.Dialect, opts ...Option) (*LineageStore, error) {
	c, err := New(db, d, opts...)
	if err != nil {
		return nil, err
	}
	return c.LineageStore(), nil
}

// LineageStore returns the lineage store in this client's database and
// prefix. Its table is created by the store's Migrate, not by
// Client.Migrate.
//
//ds:def id=sql-client-lineagestore-6bkqfduv owner=@khanakia stability=stable
func (c *Client) LineageStore() *LineageStore {
	return &LineageStore{st: c.st, names: strings.NewReplacer("{"+tblLineage+"}", c.st.table(tblLineage))}
}

// Migrate creates the lineage table with migrate.Auto over Contribution, under the
// same ledger and lock as Client.Migrate, adopting the rows a numbered
// release recorded, and nothing else.
//
//ds:def id=sql-lineagestore-migrate-5nmd5b3c owner=@khanakia stability=stable
func (s *LineageStore) Migrate(ctx context.Context) error { return s.st.migrateOne(ctx, s.part()) }

// Contribution is the store's tables as a contrib/migrate contribution,
// for an application's one migrate.Auto call; LegacyLedger goes in that
// call's Config.Legacy beside it.
func (s *LineageStore) Contribution() migrate.Contribution { return s.st.contribution(s.part()) }

// LegacyLedger is the store's entry in Config.Legacy: the rows its
// numbered migrations recorded in <prefix>migrations, adopted once.
func (s *LineageStore) LegacyLedger() migrate.LegacyLedger { return s.st.legacyLedger(s.part()) }

// part is the store's owner, tables and numbered history.
func (s *LineageStore) part() part {
	return part{LineageMigrationOwner, lineageTables, s.lineageMigrations}
}

// lineageIdent is the hash of l's identifying fields, each length-prefixed
// so no two different records share an encoding.
func lineageIdent(l events.Lineage) string {
	h := sha256.New()
	for _, f := range []string{string(l.Kind), l.Dataset, l.Version, string(l.Run), l.Workflow, l.Step, l.Trigger} {
		h.Write([]byte(strconv.Itoa(len(f))))
		h.Write([]byte{':'})
		h.Write([]byte(f))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Record implements events.LineageStore: an insert, ignored when the same
// fact is already recorded (see LineageStore).
func (s *LineageStore) Record(ctx context.Context, l events.Lineage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	meta := ""
	if l.Meta != nil {
		b, err := json.Marshal(l.Meta)
		if err != nil {
			return fmt.Errorf("sqlstore: lineage meta: %w", err)
		}
		meta = string(b)
	}
	err := s.st.retry(ctx, func() error {
		_, err := s.st.exec(ctx, s.st.db, s.q(`INSERT INTO {lineages} (ident, kind, ds_hash, dataset, version, run, workflow, step, trig, meta, at_s, at_n)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
			lineageIdent(l), string(l.Kind), keyHash(l.Dataset), l.Dataset, l.Version, string(l.Run), l.Workflow, l.Step, l.Trigger, meta,
			l.At.Unix(), int64(l.At.Nanosecond()))
		return err
	})
	if s.st.isUnique(err) {
		return nil // the same fact is recorded: the first one stays
	}
	if err != nil {
		return fmt.Errorf("sqlstore: record lineage: %w", err)
	}
	return nil
}

// Find implements events.LineageStore: the matching records, latest At
// first, ties latest recorded first. A negative Limit is refused with
// workflow.ErrInvalid.
func (s *LineageStore) Find(ctx context.Context, q events.LineageQuery) ([]events.Lineage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if q.Limit < 0 {
		return nil, fmt.Errorf("%w: sqlstore: lineage query Limit %d is negative", workflow.ErrInvalid, q.Limit)
	}
	var where []string
	var args []any
	if q.Kind != "" {
		where, args = append(where, "kind = ?"), append(args, string(q.Kind))
	}
	if q.Dataset != "" {
		where, args = append(where, "ds_hash = ?"), append(args, keyHash(q.Dataset))
	}
	if q.Run != "" {
		where, args = append(where, "run = ?"), append(args, string(q.Run))
	}
	if q.Trigger != "" {
		where, args = append(where, "trig = ?"), append(args, q.Trigger)
	}
	stmt := "SELECT kind, dataset, version, run, workflow, step, trig, meta, at_s, at_n FROM {lineages}"
	if len(where) > 0 {
		stmt += " WHERE " + strings.Join(where, " AND ")
	}
	stmt += " ORDER BY at_s DESC, at_n DESC, id DESC"
	if q.Limit > 0 {
		stmt, args = stmt+" LIMIT ?", append(args, q.Limit)
	}
	var out []events.Lineage
	var kind, dataset, version, run, wf, step, trig, meta string
	var atS, atN int64
	err := s.st.each(ctx, s.st.db, s.q(stmt), args, func() error {
		l := events.Lineage{Kind: events.LineageKind(kind), Dataset: dataset, Version: version, Run: workflow.RunID(run),
			Workflow: wf, Step: step, Trigger: trig, At: time.Unix(atS, atN).UTC()}
		if meta != "" {
			if err := json.Unmarshal([]byte(meta), &l.Meta); err != nil {
				return fmt.Errorf("sqlstore: lineage meta: %w", err)
			}
		}
		out = append(out, l)
		return nil
	}, &kind, &dataset, &version, &run, &wf, &step, &trig, &meta, &atS, &atN)
	if err != nil {
		return nil, fmt.Errorf("sqlstore: find lineage: %w", err)
	}
	return out, nil
}

// q resolves the store's own table stem; the client's sqlText then
// resolves placeholders.
func (s *LineageStore) q(stmt string) string { return s.names.Replace(stmt) }
