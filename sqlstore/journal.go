package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/contrib/migrate"
	"github.com/ubgo/workflow"
)

// JournalStore is a durable workflow.JournalStore: a run's memoised results
// (workflow.Memo) are rows of <prefix>journals, so a step retried after the
// process died, on any node sharing the database, gets its stored results
// back. Like UniqueStore it needs no running Client: build it with
// NewJournalStore over any *sql.DB (an app on Hatchet with a database), or
// take Client.JournalStore.
//
//	plugin := workflow.Journal(store)
//
// Save of an existing key replaces it, in one transaction (an update, then
// an insert when no row was there; a concurrent first Save of one key is
// decided by the primary key and the loser's transaction is tried again,
// up to WithTxAttempts).
//
//ds:def id=sql-journalstore-tsrb65bx owner=@khanakia stability=stable
type JournalStore struct {
	st *store
}

var _ workflow.JournalStore = (*JournalStore)(nil)

// JournalMigrationOwner is the ledger owner of JournalStore's migrations:
// a list of its own, so NewJournalStore(...).Migrate creates only the
// journal table, while Client.Migrate applies it too.
//
//ds:def id=sql-journalmigrationowner-2yavjbps owner=@khanakia stability=stable
const JournalMigrationOwner = "ubgo/workflow/sqlstore/journal"

// NewJournalStore returns the journal store over db for dialect d. Of the
// Options, WithTablePrefix, WithSchema, WithTxAttempts and
// WithErrorClassifier apply; the others configure a Client and are
// ignored. Call Migrate before the first Save.
//
//ds:def id=sql-newjournalstore-f8patmxf owner=@khanakia stability=stable
func NewJournalStore(db *sql.DB, d sqlb.Dialect, opts ...Option) (*JournalStore, error) {
	c, err := New(db, d, opts...)
	if err != nil {
		return nil, err
	}
	return c.JournalStore(), nil
}

// JournalStore returns the journal store in this client's database and
// prefix. Client.Migrate creates its table.
//
//ds:def id=sql-client-journalstore-wdbnns8s owner=@khanakia stability=stable
func (c *Client) JournalStore() *JournalStore { return &JournalStore{st: c.st} }

// Migrate creates the journal table with migrate.Auto over Contribution, under the
// same ledger and lock as Client.Migrate, adopting the rows a numbered
// release recorded, and nothing else.
//
//ds:def id=sql-journalstore-migrate-g46s2pj7 owner=@khanakia stability=stable
func (s *JournalStore) Migrate(ctx context.Context) error { return s.st.migrateOne(ctx, s.part()) }

// Contribution is the store's tables as a contrib/migrate contribution,
// for an application's one migrate.Auto call; LegacyLedger goes in that
// call's Config.Legacy beside it.
func (s *JournalStore) Contribution() migrate.Contribution { return s.st.contribution(s.part()) }

// LegacyLedger is the store's entry in Config.Legacy: the rows its
// numbered migrations recorded in <prefix>migrations, adopted once.
func (s *JournalStore) LegacyLedger() migrate.LegacyLedger { return s.st.legacyLedger(s.part()) }

// part is the store's owner, tables and numbered history.
func (s *JournalStore) part() part { return s.st.partOf(JournalMigrationOwner) }

// Load implements workflow.JournalStore.
func (s *JournalStore) Load(ctx context.Context, run workflow.RunID, key string) ([]byte, bool, error) {
	var val []byte
	err := s.st.one(ctx, s.st.db, "SELECT val FROM {journals} WHERE run_id = ? AND key_hash = ?", []any{string(run), keyHash(key)}, &val)
	if errors.Is(err, sqlb.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("sqlstore: journal load: %w", err)
	}
	return append([]byte{}, val...), true, nil
}

// Save implements workflow.JournalStore.
func (s *JournalStore) Save(ctx context.Context, run workflow.RunID, key string, val []byte) error {
	if val == nil {
		val = []byte{} // the column is NOT NULL; an empty value is a value
	}
	h := keyHash(key)
	var err error
	for range s.st.txAttempts {
		err = s.st.tx(ctx, func(tx *sql.Tx) error {
			n, err := s.st.execN(ctx, tx, "UPDATE {journals} SET val = ? WHERE run_id = ? AND key_hash = ?", val, string(run), h)
			if err != nil || n > 0 {
				return err
			}
			_, err = s.st.exec(ctx, tx, "INSERT INTO {journals} (run_id, key_hash, jkey, val) VALUES (?, ?, ?, ?)", string(run), h, key, val)
			return err
		})
		if !s.st.isUnique(err) || ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("sqlstore: journal save: %w", err)
	}
	return nil
}

// Forget implements workflow.JournalStore.
func (s *JournalStore) Forget(ctx context.Context, run workflow.RunID) error {
	if _, err := s.st.exec(ctx, s.st.db, "DELETE FROM {journals} WHERE run_id = ?", string(run)); err != nil {
		return fmt.Errorf("sqlstore: journal forget: %w", err)
	}
	return nil
}
