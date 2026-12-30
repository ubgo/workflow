// Module examples holds the repository's own checkers (internal/bincheck,
// internal/depcheck, internal/doccheck) and the reference flows (package
// reference). Each guide in docs/ has a package of its own here, whose code it
// copies. A module of its own, so what an example needs never reaches the
// library's dependencies: the SQL store and a SQLite driver are here for the
// packages that keep runs in a database, admin and its command for the pages
// on production, operations and the admin page, otel, sentry and recorder for
// the page on observability, and sqlstore/enginetest, which brings
// a Postgres driver, for the tests of packages reference and internal/hosts.
//
// The SQLite driver is older than the one an app should use (v1.46.1 or later,
// see package sqlstore): go.work gives all modules one version, and the tests
// in sqlstore/enginetest need an old one.
module github.com/ubgo/workflow/examples

go 1.25.0

require (
	github.com/getsentry/sentry-go v0.45.1
	github.com/ubgo/sqlb v0.1.20
	github.com/ubgo/workflow v0.0.0
	github.com/ubgo/workflow/admin v0.0.0
	github.com/ubgo/workflow/cli v0.0.0
	github.com/ubgo/workflow/lib v0.0.0
	github.com/ubgo/workflow/otel v0.0.0
	github.com/ubgo/workflow/recorder v0.0.0
	github.com/ubgo/workflow/recorder/sqlrecorder v0.0.0
	github.com/ubgo/workflow/sentry v0.0.0
	github.com/ubgo/workflow/sqlstore v0.0.0
	github.com/ubgo/workflow/sqlstore/enginetest v0.0.0
	go.opentelemetry.io/otel/metric v1.38.0
	go.opentelemetry.io/otel/sdk v1.38.0
	go.opentelemetry.io/otel/sdk/metric v1.38.0
	go.opentelemetry.io/otel/trace v1.38.0
	modernc.org/sqlite v1.39.0
)

require (
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/go-logr/logr v1.4.3 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/pgx/v5 v5.7.5 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/ncruces/go-strftime v0.1.9 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/ubgo/sqlb/contrib/migrate v0.1.39 // indirect
	go.opentelemetry.io/auto/sdk v1.1.0 // indirect
	go.opentelemetry.io/otel v1.38.0 // indirect
	golang.org/x/crypto v0.37.0 // indirect
	golang.org/x/exp v0.0.0-20250620022241-b7579e27df2b // indirect
	golang.org/x/sync v0.15.0 // indirect
	golang.org/x/sys v0.38.0 // indirect
	golang.org/x/text v0.24.0 // indirect
	modernc.org/libc v1.66.3 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
)

replace (
	github.com/ubgo/workflow => ../
	github.com/ubgo/workflow/admin => ../admin
	github.com/ubgo/workflow/cli => ../cli
	github.com/ubgo/workflow/lib => ../lib
	github.com/ubgo/workflow/otel => ../otel
	github.com/ubgo/workflow/recorder => ../recorder
	github.com/ubgo/workflow/recorder/sqlrecorder => ../recorder/sqlrecorder
	github.com/ubgo/workflow/sentry => ../sentry
	github.com/ubgo/workflow/sqlstore => ../sqlstore
	github.com/ubgo/workflow/sqlstore/enginetest => ../sqlstore/enginetest
	github.com/ubgo/workflow/sqlstore/pgnotify => ../sqlstore/pgnotify
	github.com/ubgo/workflow/sqlstore/pgxtx => ../sqlstore/pgxtx
)
