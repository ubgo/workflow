package enginetest_test

import (
	"os"
	"testing"

	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestLostLinkInsideARenewal: every packet is lost while A's renewal is
// between its write and its commit. The database still holds that open
// transaction, and its lock on the run's row; B takes the run over all the same
// (design 13.4 point 2).
func TestLostLinkInsideARenewal(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out real leases; not in -short")
	}
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	lostLink(t, dsn, linkLease, linkInside, 0)
}
