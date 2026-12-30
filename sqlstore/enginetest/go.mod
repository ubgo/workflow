// Module enginetest proves sqlstore on real databases: SQLite always,
// Postgres when WFTEST_PG_DSN is set. It is test-only and never released, so
// the database drivers never reach the sqlstore module.
module github.com/ubgo/workflow/sqlstore/enginetest

go 1.25.0

require (
	github.com/jackc/pgx/v5 v5.7.5
	github.com/ubgo/sqlb v0.1.20
	github.com/ubgo/workflow v0.0.0
	github.com/ubgo/workflow/lib v0.0.0
	github.com/ubgo/workflow/sqlstore v0.0.0
	github.com/ubgo/workflow/sqlstore/pgnotify v0.0.0
	github.com/ubgo/workflow/sqlstore/pgxtx v0.0.0
	modernc.org/sqlite v1.39.0
)

replace (
	github.com/ubgo/workflow => ../../
	github.com/ubgo/workflow/sqlstore => ../
	github.com/ubgo/workflow/sqlstore/pgnotify => ../pgnotify
	github.com/ubgo/workflow/sqlstore/pgxtx => ../pgxtx
)

replace github.com/ubgo/workflow/lib => ../../lib
