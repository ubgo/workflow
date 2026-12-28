// Module sqltest runs the recorder's store suite on Postgres and MySQL, each
// when its DSN is set (WFTEST_PG_DSN, WFTEST_MYSQL_DSN), and skips otherwise.
// It is test-only and never released, so the drivers stay out of
// sqlrecorder's go.mod.
module github.com/ubgo/workflow/recorder/sqlrecorder/sqltest

go 1.24.0

require (
	github.com/go-sql-driver/mysql v1.9.3
	github.com/jackc/pgx/v5 v5.7.5
	github.com/ubgo/workflow v0.0.0
	github.com/ubgo/workflow/recorder v0.0.0
	github.com/ubgo/workflow/recorder/sqlrecorder v0.0.0
)

replace (
	github.com/ubgo/workflow => ../../../
	github.com/ubgo/workflow/recorder => ../../
	github.com/ubgo/workflow/recorder/sqlrecorder => ../
)
