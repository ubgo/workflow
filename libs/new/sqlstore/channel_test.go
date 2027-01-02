package sqlstore

import (
	"strings"
	"testing"

	"github.com/ubgo/sqlb"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// Postgres takes a channel name of 63 bytes. The longest names of a schema and a
// prefix together are longer: they are cut, and two stores still have two channels.
func TestAWakeChannelFitsPostgres(t *testing.T) {
	channel := func(schema, prefix string) string {
		for _, n := range []string{schema, prefix} {
			if err := dbx.CheckName(ErrInvalid, "name", n); err != nil {
				t.Fatal(err)
			}
		}
		s := &Store{base: dbx.New(sqlb.PostgresDialect{}, schema, prefix, stems...)}
		return s.WakeChannel()
	}
	long := strings.Repeat("a", 30)
	one, other := channel(long+"b", long+"c"), channel(long+"b", long+"d")
	if len(one) > 63 || len(other) > 63 || one == other {
		t.Errorf("%s and %s: want two names of 63 bytes at most", one, other)
	}
	if got := channel("app", "flow_"); got != "app_flow_wake" {
		t.Errorf("a short name is %s", got)
	}
}
