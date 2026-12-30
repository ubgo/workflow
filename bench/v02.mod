// The modules of v02.go, the benchmark of the last v0.2 release. Used with
// `go build -modfile=v02.mod -tags v02`; see v02.go.
module github.com/ubgo/workflow/bench

go 1.26.0

require (
	github.com/jackc/pgx/v5 v5.14.1
	github.com/ubgo/sqlb v0.1.12
	github.com/ubgo/workflow v0.2.8
	github.com/ubgo/workflow/sqlstore v0.2.17
	github.com/ubgo/workflow/sqlstore/pgnotify v0.2.5
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.4 // indirect
	github.com/ubgo/sqlb/contrib/migrate v0.1.27 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/text v0.41.0 // indirect
)
