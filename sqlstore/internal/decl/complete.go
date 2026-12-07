package decl

import (
	"time"

	"github.com/ubgo/sqlb/contrib/migrate"
)

// LegacyCompletion keeps a store's numbered ledger, <prefix>migrations,
// complete for the numbered releases that still read it (sqlstore v0.2.7
// and earlier): set as each LegacyLedger's Complete, every Auto that leaves
// the owner as declared writes there each numbered migration the ledger
// lacks, as those releases' Ledger.Apply wrote it, under from, the owner
// they recorded, and creates the ledger when it is not there. So a numbered
// release started on a database auto mode made, or brought forward, finds
// every migration done and runs none of them again: no backfill re-run over
// rows this release wrote. Row is the inverse of the LegacyLedger's
// Translate, which gives from's rows the new owner and keeps the rest.
//
// Under WithSchema it is nil: the numbered releases found that ledger
// unqualified, on the search path, and the auto-mode release's role needs
// CREATE on its own schema only, so it may hold no rights where the search
// path leads (another instance's table, or public). A numbered release
// started there afterwards runs its migrations again; every one is guarded,
// so it changes nothing.
func LegacyCompletion(from, schema string) *migrate.LegacyCompletion {
	if schema != "" {
		return nil
	}
	return &migrate.LegacyCompletion{Row: func(m migrate.Migration, at time.Time) (migrate.LegacyRow, error) {
		return migrate.LegacyRow{Owner: from, Name: m.Name, Checksum: migrate.Checksum(m.Script), AppliedAt: at.UTC().Format(time.RFC3339Nano)}, nil
	}}
}
