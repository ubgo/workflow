package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/ubgo/sqlb/contrib/migrate"
)

// WithNewerSchema lets this client run on a database a newer release of
// sqlstore migrated, as long as that release only added to the schema:
// every migration this code knows is recorded unchanged, and the ledger
// holds others besides.
//
// Why it exists: a platform that upgrades a service and moves it back to
// the previous version when the new one fails its check finds the database
// already migrated by the new version. sqlstore's migrations only add
// (tables, columns with defaults, indexes), so the previous version can run
// on that schema, but by default Migrate and Start refuse it with
// ErrSchemaTooNew, and going back would need a restore that loses
// everything written since.
//
// With the option:
//   - Migrate (Client.Migrate and every store's Migrate) applies nothing to
//     such a ledger and returns nil; the label backfill (IndexLabels) is
//     not run either, the newer release owns it.
//   - Start starts.
//   - A ledger that also lacks one of this code's migrations, or holds one
//     with another checksum, is still refused with a *SchemaTooNewError
//     whose Missing names them: the two releases disagree on what ran.
//   - A ledger that is not newer is migrated exactly as without the option.
//
// MigrationStatus says what the ledger holds, for a caller that reports it.
// The default is unchanged: without the option a newer schema is refused.
//
//ds:def id=sql-withnewerschema-ynj789gm owner=@khanakia stability=api
func WithNewerSchema() Option { return func(cl *Client) { cl.allowNewer = true } }

// MigrationStatus compares the ledger with every migration Client.Migrate
// applies (sqlstore's own and its stores' lists) without changing
// anything: no lock, no table created. Its Unknown are the recorded
// migrations of those owners this code does not know (a newer release
// applied them), Pending what Migrate would apply, Changed what it would
// refuse with migrate.ErrChecksumMismatch. Names are "owner/name".
//
//ds:def id=sql-client-migrationstatus-vrppc2d3 owner=@khanakia stability=api
func (c *Client) MigrationStatus(ctx context.Context) (migrate.Status, error) {
	return c.st.status(ctx, c.st.allMigrations())
}

// status is MigrationStatus for the owners of ms.
func (s *store) status(ctx context.Context, ms []migrate.Migration) (migrate.Status, error) {
	l, err := s.ledger()
	if err != nil {
		return migrate.Status{}, err
	}
	st, err := l.StatusDB(ctx, s.db, ms...)
	if err != nil {
		return migrate.Status{}, fmt.Errorf("sqlstore: read the migration ledger %s%s: %w", s.prefix, ledgerStem, s.mark(err))
	}
	return st, nil
}

// livesWithNewer reports, under WithNewerSchema, whether the ledger for the
// owners of ms is newer than this code and this code can live with it
// (true: apply nothing). Without the option it is always false, so the
// caller migrates or refuses as before. A newer ledger that lacks or
// changed one of this code's migrations is a *SchemaTooNewError with
// Missing set.
func (s *store) livesWithNewer(ctx context.Context, ms []migrate.Migration) (bool, error) {
	if !s.allowNewer {
		return false, nil
	}
	st, err := s.status(ctx, ms)
	if err != nil {
		return false, err
	}
	if !st.Newer() {
		return false, nil
	}
	if missing := append(append([]string{}, st.Pending...), st.Changed...); len(missing) > 0 {
		sort.Strings(missing)
		return false, &SchemaTooNewError{Unknown: s.unknownNames(st), Missing: missing}
	}
	return true, nil
}

// unknownNames is st's Unknown in checkVersion's naming: sqlstore's own
// migrations bare, another owner's with its last path element.
func (s *store) unknownNames(st migrate.Status) []string {
	out := make([]string, 0, len(st.Unknown))
	for _, r := range st.Unknown {
		out = append(out, s.displayName(r.Owner, r.Name))
	}
	sort.Strings(out)
	return out
}

// checkStartVersion is Start's version check: checkVersion's refusal of a
// newer schema, which WithNewerSchema turns into acceptance when this code
// can live with it.
func (c *Client) checkStartVersion(ctx context.Context) error {
	err := c.checkVersion(ctx)
	if err == nil || !c.allowNewer || !errors.Is(err, ErrSchemaTooNew) {
		return err
	}
	_, lerr := c.st.livesWithNewer(ctx, c.st.allMigrations())
	return lerr
}
