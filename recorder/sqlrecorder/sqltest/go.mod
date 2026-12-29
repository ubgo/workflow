// Module sqltest runs the recorder's store suite on Postgres and MySQL, each
// when its DSN is set (WFTEST_PG_DSN, WFTEST_MYSQL_DSN), and skips otherwise;
// its matrix also runs on SQLite.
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
	modernc.org/sqlite v1.46.1
)

require (
	filippo.io/edwards25519 v1.1.0 // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/ncruces/go-strftime v1.0.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/crypto v0.37.0 // indirect
	golang.org/x/exp v0.0.0-20251023183803-a4bb9ffd2546 // indirect
	golang.org/x/sync v0.17.0 // indirect
	golang.org/x/sys v0.37.0 // indirect
	golang.org/x/text v0.24.0 // indirect
	modernc.org/libc v1.67.6 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
)

replace (
	github.com/ubgo/workflow => ../../../
	github.com/ubgo/workflow/recorder => ../../
	github.com/ubgo/workflow/recorder/sqlrecorder => ../
)
