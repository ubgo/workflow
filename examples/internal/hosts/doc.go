// Package hosts holds tests only: one run on every host of the library, which
// are RunInline on a journal in memory, RunInline on files, and a worker of the
// engine on the memory backend, on SQLite and, when WFTEST_PG_DSN names one, on
// Postgres. The library's own suites run flows on the stores of all five, and
// always inline; here the engine's worker runs them.
package hosts
