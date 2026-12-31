# Upgrading

Three thousand of Alice's runs are waiting in the database when Bob wants the new release of this library. Two things matter to him. Does his program still compile, and do the waiting runs go on? This page says what a release may change, and how to take it.

It is about the version of the **library**. The version of your own flow is another thing, and a release never changes it. See [Changing a flow](../concepts/versions.md).

The promise holds from v0.3.0 on.

## What the number tells you

Before v1.0.0, the middle number is the one to look at.

| The release | For example | It may contain | You do |
|---|---|---|---|
| patch | v0.3.4 to v0.3.5 | fixes, and new things that change nothing old | update |
| minor | v0.3.5 to v0.4.0 | a change to the tables, a name removed or renamed, a change in what is saved | read "Upgrade" in the [changelog](../../CHANGELOG.md) first |

Every change to the tables makes a minor release, even one that only adds a column. So a patch never needs a migration.

After v1.0.0 the usual rule of Go holds: nothing is removed without a new major version, which has a new module path.

## What is promised

**The root module**, `github.com/ubgo/workflow`. It holds the contract, the engine with the small packages below it, the memory backend, the file store, and the packages for clocks, cron and tests.

- Within a minor version no exported name is removed or changed.
- A flow written for it compiles and does the same on every later patch.
- A history written by it can be read by every later version, v1 included. Your waiting runs go on.
- Old and new workers may run side by side, unless the first line of the upgrade note says otherwise.

**The modules beside it**: `sqlstore`, `lib`, `admin`, `cli`, `otel`, `sentry`, `recorder`, `recorder/sqlrecorder` and `workflowvet`.

- Within a minor version no exported name is removed, and no table changes.
- Across a minor version the upgrade note says what to do. Old and new workers may run side by side, unless its first line says otherwise.

**What is not promised**

- anything under `x/`, where experiments live. It may change or go at any time,
- speed,
- the text of log lines and errors. Compare errors with `errors.Is`,
- the look of the admin pages,
- whatever its documentation calls internal, which includes the columns of the tables. Read runs through the engine, not with SQL of your own.

## A name that goes away

It is first marked `// Deprecated:`, with its replacement, for at least one minor version. Your editor and `staticcheck` show such a mark. Then a minor release removes it, and the upgrade note names the replacement again.

## How to take a release

**A patch.** Update, run your tests, deploy.

**A minor release:**

1. Read the "Upgrade" part of the changelog. It says what the migration does, whether old workers may run beside new ones, and how to go back.
2. Update all modules of this library together. They are tested together.
3. Run your tests, with the [check of saved histories](../start/testing.md#the-check-before-a-deploy). It runs your flows over the histories you kept.
4. Make a backup of the database.
5. Call [`Migrate`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#Store.Migrate) in the deploy, before the new workers start.
6. Replace the workers, one after another. If the note says that old and new must not run together, stop the old ones first. Their runs wait and are taken up again.

A program that is older than the tables refuses to migrate them and returns [`ErrSchemaTooNew`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#ErrSchemaTooNew). That happens after a rollback. Whether the old program may still work on the new tables is in the note.

What is saved of a run, a schedule and a flow has the number of its format too. A program that meets a higher number than its own cannot know all that is in there, so it changes nothing: it passes over the row, names it in the log, and leaves it to the workers of the newer release. After a rollback such runs wait until the newer release is back.

## Do not mix two changes

Take the library's release in one deploy, and the change to your flows in another. If a run then stops as `changed`, you know which of the two did it.

## From v0.2

v0.3 is a new API with new tables. It is a move, not an upgrade: [Moving from v0.2](../guides/moving-from-v0.2.md) has the steps.

## Next

- [Known limits](limits.md): read them again with each minor release.
- [Changing a flow](../concepts/versions.md): the other kind of version.
