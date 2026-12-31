# Contributing to ubgo/workflow

## The gate

```sh
task check
```

It must be green before you propose a change. It formats, vets and tests every module of `go.work` with the race detector, tries each module on the oldest Go its `go.mod` names, runs the benchmark small, and checks the guides. It stops at the first failure and takes many minutes, so run the tests of the package you touched while you work, and the gate once at the end. The GitHub workflow runs the same task and is started by hand.

## Before you start

- Go 1.21 or later. `go.work` names the release that builds and formats this repository, and the `go` command downloads it if yours is older.
- [Task](https://taskfile.dev) v3.
- Postgres only for the tests that need it. They read its address from `WFTEST_PG_DSN` and skip without it. Each test uses tables of its own and drops them. Use a database you can lose.
- Some tasks take a machine-wide lock with a tool named `testlock` when it is on your `PATH`. Without it they run as they are.
- Comments that say "design 4.6" name a section of the maintainers' design notes, which are not in this repository. The comment itself says what you need to know; the number only helps those who have the notes.

## While you work

| Command | When |
|---|---|
| `go test -race ./<package>/...` | while you work on a package, from the folder of its module |
| `task fmt` | after editing Go code: it uses the gofmt of the pinned release |
| `task build`, `task vet` | after changing an exported name, to see who uses it |
| `task gomin` | after using a newer feature of Go |
| `task deps:check` | after a new import or require in a module that is released |
| `task docs:snippets:sync` | after changing an example: it copies the marked regions into the guides again |
| `task docs:links`, `task docs:wrap` | after editing a guide |
| `task --list` | shows everything else |

A guide never holds code of its own. An example marks a region with `// snippet:<name>` and `// snippet:end`, and the guide puts `<!-- snippet: examples/<name>/main.go#<region> -->` on the line before the code block.

## The rules a change is reviewed against

**The root module imports only the standard library.** `internal/gates/deps_test.go` checks it. What needs a dependency is a module of its own.

**Dependencies flow down only.** The contract knows nothing of the engine, the engine nothing of a database. `internal/gates/layers_test.go` holds the order of the layers and fails on a wrong import.

**A promise is a test.** "One worker at a time", "nothing runs twice" and "survives a kill" are proven by tests that run several workers on a real database and kill one, never by a sentence.

**Every backend passes the same suite.** A rule of storage gets a case in `engine/backendtest`, and a rule of flows a case in `journal/journaltest`, so that every backend and every host is held to it.

**Time is given, not read.** Logic takes a `clock.Clock` and never calls `time.Now`. One exception: how long a stopped pass waits for its goroutines is measured in real time, since a fake clock would never end that wait. A schedule is worked out in a time zone somebody named, and tested where the clocks change.

**Nothing runs before `Start(ctx)`, and all of it stops with that ctx.** No hidden scheduler, no global registry, no cache files.

**Nothing of one project goes into the library.** Queue names, tenants and storage choices belong to the app.

**A saved run must stay readable.** Changing what a record means, a table or an exported name is a change for a minor release, with an "Upgrade" heading in the changelog. The note names each module it is about in a code span, such as `sqlstore`, or `workflow` for the root module: the check reads that. See [the promise](README.md#status-and-the-compatibility-promise).

## Tests

New behaviour needs a test that fails without it. Break the code once by hand and see the test fail. Never make a gate pass by a skipped test, a weaker assertion or a `//nolint`: correct the cause, or say why the tool is wrong and leave the failure for the review.

## Docs

A change that a user can see also changes the guide that describes it, the doc comment, and `CHANGELOG.md` under Unreleased. Write short, simple sentences. One paragraph, list item or table row is one line in the file.

## Commits

Say what changed and why. People read the history to find out whether something was meant.
