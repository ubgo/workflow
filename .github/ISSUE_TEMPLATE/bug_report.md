---
name: Bug report
about: A flow, schedule or signal did the wrong thing
title: "[bug] "
labels: bug
---

**What happened**

A clear description of the bug, and what you expected instead.

**The flow**

The Go that defines and starts it, reduced as far as it still reproduces:

```go
flow := workflow.Define("...", func(ctx workflow.Ctx, in Input) (Output, error) {
	// ...
})
e := engine.New(memory.New()) // or a store from sqlstore.Open(db, dialect)
h, err := flow.Start(ctx, e, in)
```

**Backend**

- Backend: `RunInline`, memory, or sqlstore (SQLite or Postgres, with version and driver)
- Version or commit of `github.com/ubgo/workflow` and of any module used (`sqlstore`, `otel`, `admin`)
- Go version, from `go version`
- OS and architecture

**Does it reproduce on the memory backend?**

If it happens on one backend only, say which; that usually locates the problem faster than the description does.

**Does `task check` pass on your clone?**

If it fails, paste the failing output.
