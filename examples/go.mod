// Module examples holds the repository's own checkers (internal/bincheck,
// internal/depcheck, internal/doccheck) and, from the documentation
// milestone of v0.3 on, the runnable programs the guides copy their code
// from. A module of its own, so what an example needs never reaches the
// library's dependencies.
module github.com/ubgo/workflow/examples

go 1.24.0
