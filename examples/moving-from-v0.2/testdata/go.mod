// The app before the move: programs on the last release of v0.2. A program
// holds v0.2 or v0.3, never both, so they are a module of their own.
module github.com/ubgo/workflow/examples/moving-from-v0.2/testdata

go 1.25.0

require (
	github.com/ubgo/sqlb v0.1.12
	github.com/ubgo/sqlb/contrib/driver-sqlite v0.1.2
	github.com/ubgo/workflow v0.2.8
	github.com/ubgo/workflow/sqlstore v0.2.17
)

require (
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/mattn/go-isatty v0.0.20 // indirect
	github.com/ncruces/go-strftime v0.1.9 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/ubgo/sqlb/contrib/migrate v0.1.27 // indirect
	golang.org/x/exp v0.0.0-20250620022241-b7579e27df2b // indirect
	golang.org/x/sys v0.34.0 // indirect
	modernc.org/libc v1.66.3 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
	modernc.org/sqlite v1.39.0 // indirect
)
