module github.com/ubgo/workflow/scripts/upgrade-fixtures

go 1.24.0

// Never released, and not in go.work: it builds against the published
// release whose database the upgrade tests start from, never this
// repository's code. Run it with make.sh.

require (
	github.com/ubgo/sqlb v0.1.11
	github.com/ubgo/sqlb/contrib/driver-mysql v0.1.1
	github.com/ubgo/sqlb/contrib/driver-pgx v0.1.1
	github.com/ubgo/sqlb/contrib/driver-sqlite v0.1.1
	github.com/ubgo/workflow v0.2.5
	github.com/ubgo/workflow/recorder v0.2.5
	github.com/ubgo/workflow/recorder/sqlrecorder v0.2.5
	github.com/ubgo/workflow/sqlstore v0.2.12
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/go-sql-driver/mysql v1.10.1 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/pgx/v5 v5.7.5 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/ncruces/go-strftime v0.1.9 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/ubgo/sqlb/contrib/migrate v0.1.21 // indirect
	golang.org/x/crypto v0.37.0 // indirect
	golang.org/x/exp v0.0.0-20250620022241-b7579e27df2b // indirect
	golang.org/x/sync v0.17.0 // indirect
	golang.org/x/sys v0.34.0 // indirect
	golang.org/x/text v0.29.0 // indirect
	modernc.org/libc v1.66.3 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
	modernc.org/sqlite v1.39.0 // indirect
)
