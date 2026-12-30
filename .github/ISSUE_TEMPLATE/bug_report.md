---
name: Bug report
about: A job, a schedule or a flow did the wrong thing
title: "[bug] "
labels: bug
---

**What happened**

A clear description of the bug, and what you expected instead.

**The flow**

The Go that defines and starts it, as short as it still goes wrong. A flow that fails under `workflow.RunInline` is the easiest to look at:

```go
var F = workflow.Define("f", func(ctx workflow.Ctx, in In) (Out, error) {
	// ...
})

out, err := workflow.RunInline(ctx, F, In{})
```

**Where it runs**

- `RunInline`, `RunInline` with `filestore`, or an engine on `memory`, SQLite or Postgres (with its version)
- Version of `github.com/ubgo/workflow` and of the other modules you use (`sqlstore`, `admin`, ...)
- Go version, from `go version`, and the operating system

**Does it happen on `memory` too?**

If it happens in one place only, say where. That finds the fault faster than anything else.

**What the run says**

The run's status, its error, and the message of a `changed` run if it is one. Leave out names, addresses and keys of real people and systems.
