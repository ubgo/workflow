// Module examples holds the repository's own checkers (internal/bincheck,
// internal/depcheck, internal/doccheck) and the reference flows (package
// reference). Each guide in docs/ has a package of its own here, whose code it copies. A module of its own, so what an example needs never reaches the
// library's dependencies.
module github.com/ubgo/workflow/examples

go 1.24.0

require github.com/ubgo/workflow v0.0.0

replace github.com/ubgo/workflow => ../
