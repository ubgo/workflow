<!-- Thanks for contributing to ubgo/workflow! -->

## What & why

<!-- What does this change and why? Link the issue it closes. -->
Closes #

## Type of change

- [ ] Bug fix
- [ ] New feature
- [ ] Refactor / internal
- [ ] Docs
- [ ] Other:

## Checklist

- [ ] `task check` is green.
- [ ] A change to `sqlstore` was also tested on Postgres (`WFTEST_PG_DSN`).
- [ ] New logic has a test that fails without it. A rule of storage has a case in `engine/backendtest`, a rule of flows one in `journal/journaltest`.
- [ ] The root module still imports only the standard library, and no lower layer imports a higher one.
- [ ] Time comes from the given clock, and a schedule from a named time zone.
- [ ] No exported name, table or saved record changed its meaning, or the changelog has an "Upgrade" heading for it.
- [ ] No skipped test, no weaker assertion, no `//nolint`.
- [ ] The guide, the doc comments and `CHANGELOG.md` say what changed.
- [ ] No unrelated changes.
