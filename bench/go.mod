// Module bench is the v0.3 benchmark harness: sqlstore under the engine
// against River on the same Postgres. It is a module of its own, outside
// go.work, so River and the database drivers never reach a library module.
// Build it with GOWORK=off.
module github.com/ubgo/workflow/bench

go 1.26.0

// Development inside this repository builds against the working tree.
replace (
	github.com/ubgo/workflow => ../
	github.com/ubgo/workflow/sqlstore => ../sqlstore
	github.com/ubgo/workflow/sqlstore/pgnotify => ../sqlstore/pgnotify
)

require (
	github.com/jackc/pgx/v5 v5.14.1
	github.com/riverqueue/river v0.51.3
	github.com/riverqueue/river/riverdriver/riverpgxv5 v0.51.3
	github.com/ubgo/sqlb v0.1.20
	github.com/ubgo/workflow v0.0.0
	github.com/ubgo/workflow/sqlstore v0.0.0
	github.com/ubgo/workflow/sqlstore/pgnotify v0.0.0
	modernc.org/sqlite v1.46.1
)

require (
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.4 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/riverqueue/river/riverdriver v0.51.3 // indirect
	github.com/riverqueue/river/rivershared v0.51.3 // indirect
	github.com/riverqueue/river/rivertype v0.51.3 // indirect
	github.com/tidwall/gjson v1.20.0 // indirect
	github.com/tidwall/match v1.2.0 // indirect
	github.com/tidwall/pretty v1.2.1 // indirect
	github.com/tidwall/sjson v1.2.5 // indirect
	github.com/ubgo/sqlb/contrib/migrate v0.1.39 // indirect
	golang.org/x/sync v0.24.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.43.0 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)
