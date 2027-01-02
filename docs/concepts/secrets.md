# Secrets

Alice connects her shop, acme, and types in its API token. The flow that reads her orders gets the token as input. From then on the token is in the run's history: in the database, in every backup, on the screen of anyone who looks at the run, months after she changed it.

A flow should never save a secret. This page shows how to make sure of that, and how to encrypt the rest.

## Mark the type

Give the type a method named `WorkflowSecret` ([Secret](https://pkg.go.dev/github.com/ubgo/workflow#Secret)). It does nothing; it is a mark, so the type imports nothing from this library:

<!-- snippet: examples/secrets/main.go#token -->
```go
// Token is an API token. The method says: never save me.
type Token string

func (Token) WorkflowSecret() {}

type Connect struct {
	Shop  string `json:"shop"`
	Token Token  `json:"token"`
}
```

<!-- snippet: examples/secrets/main.go#refused -->
```go
connect := workflow.Define("connect", func(ctx workflow.Ctx, in Connect) (string, error) {
	return "connected " + in.Shop, nil
})
_, err := workflow.RunInline(ctx, connect, Connect{Shop: "acme", Token: "made-up"})
fmt.Fprintln(w, err)
```

```text
workflow: a secret value would be saved: a main.Connect holds one in Token: pass a reference (a name, a vault path) and resolve it inside the action
```

The error is [ErrSecret](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables), and it names the field, never the value.

## Pass a reference

Put the token's *name* in the input, and read the token inside the action. The value then lives only in that action's memory:

<!-- snippet: examples/secrets/main.go#reference -->
```go
type Shop struct {
	Name      string `json:"name"`
	TokenName string `json:"token_name"` // where the token is, never the token
}

type Sync struct {
	vault map[string]Token // your secret store
}

func (Sync) Name() string { return "shop.sync" }

func (s Sync) Run(ctx context.Context, shop Shop) (int, error) {
	token, ok := s.vault[shop.TokenName]
	if !ok {
		return 0, fmt.Errorf("no token named %s", shop.TokenName)
	}
	return ordersOf(shop.Name, token), nil
}
```

<!-- snippet: examples/secrets/main.go#accepted -->
```go
sync := workflow.Define("sync", func(ctx workflow.Ctx, shop Shop) (int, error) {
	return workflow.Do(ctx, "sync", action, shop)
})
orders, err := workflow.RunInline(ctx, sync, Shop{Name: "acme", TokenName: "shops/acme"})
```

```text
orders: 12 <nil>
```

There is a second gain. When Alice changes her token, a run that waits for a week reads the new one.

## What is checked, and where

Every value is checked before it is saved, and before it is encrypted:

| Value | What a secret in it does |
|---|---|
| the input of a run | the run is not created |
| the input of a call | the run fails, and the action does not run |
| the result of a call | the call fails and is not retried. The action has run, so its work may stand: repeated by a person, a `Do` keeps its `CallKey`, and a `Run` gets a new one |
| the output of a run | the run fails |
| a signal, the attributes of an `Event`, a `Progress` value | it is refused |
| a registered error type | only its code is kept, never its fields, so `errors.As` does not find it later |

The check follows structs, slices, maps, pointers and interfaces, through everything that `encoding/json` writes. A field tagged `json:"-"` is not written, so it may hold a token.

The mark is all the check knows. A token in a plain `string` is **not** found.

### In doubt it refuses

The check does not guess. These are refused too:

- **An empty value.** An empty `Token` is refused like a full one, even with `omitempty`. A nil `*Token` is accepted.
- **A shadowed field.** An outer `Token string` hides the `Token` of an embedded struct, so JSON writes only the outer one. The check refuses it anyway. Rename or remove the inner field, or tag it `json:"-"`.
- **An odd tag.** Go versions do not all read an unknown option, as in `json:"token,hidden"`, the same way. The check then looks inside the field, whatever methods its type has.

### A type that writes itself

If a type has its own `MarshalJSON` or `MarshalText`, it decides what is saved, and the check does not look inside:

<!-- snippet: examples/secrets/main.go#masked -->
```go
func (m Masked) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"shop": m.Shop, "token": "(hidden)"})
}
```

This is accepted, although `Masked` has a `Token` field. If such a method writes the real token, it is saved. The flow gets what was saved, so here it reads `(hidden)`, not the token. A type that has the mark itself is refused whatever methods it has.

## Error text is saved in plain

When a call or a run fails, the text of its error is saved as it is. A registered error type is saved with its fields. **Neither is ever encrypted.** So keep tokens, addresses and card data out of errors. Look at what your HTTP client puts in its errors: a URL with a token in the query is a common leak.

## Encrypt the payloads

A name or an address is not a secret of this kind, because the flow needs it. But you may not want it readable in the database. An encrypting codec solves that. It belongs to the store, so the flow does not change:

<!-- snippet: examples/secrets/main.go#codec -->
```go
encrypted, err := codec.Encrypted(codec.JSON(), keys)
if err != nil {
	return nil, err
}
return journal.WithCodec(filestore.Dir(dir), encrypted), nil
```

[codec.Encrypted](https://pkg.go.dev/github.com/ubgo/workflow/codec#Encrypted) wraps another codec, here the JSON one, and [journal.WithCodec](https://pkg.go.dev/github.com/ubgo/workflow/journal#WithCodec) gives it to a store. When a key service is away for a moment, the result of a call cannot be saved though its work was done. With a `Retry` the action then runs again, so send its key: [what happens with and without one](errors-and-retries.md#the-key-service-is-away-when-the-work-is-done). An encrypting codec needs two kinds of keys, and you may not use one secret for both:

- **`Seal`** encrypts the payloads, with AES-256-GCM. Each secret has exactly 32 bytes.
- **`Hash`** makes the short hashes by which inputs are compared and call keys are built. Each secret has at least 32 bytes. Without it, somebody with a copy of the store could test guesses: "is this the hash of maria?"

<!-- snippet: examples/secrets/main.go#key -->
```go
// newKey makes a key of 32 random bytes. In an app, read them from your
// secret store.
func newKey(id string) codec.Key {
	secret := make([]byte, 32)
	_, _ = rand.Read(secret) // never fails
	return codec.Key{ID: id, Secret: secret}
}
```

<!-- snippet: examples/secrets/main.go#keys -->
```go
first := codec.Keys{Seal: []codec.Key{newKey("seal-1")}, Hash: []codec.Key{newKey("hash-1")}}
```

The example prints a letter for Maria, and then searches the files for her name. Then it lets a flow fail with her name in the error:

```text
plain store holds the name: true
encrypted store holds the name: false
error: no address for maria
after the error it holds the name: true
```

A payload opens only in the run it was made for, or in a later run with the same run key. One that was changed, or copied into any other run, does not open. But somebody who can write to the database can put one payload of a run in the place of another one of the same run, and it opens. So encryption keeps readers out. It does not make it safe to let others write there.

### Change a key

The first key of each list is in use. The others only read. Each payload carries the id of its key, so old and new can live side by side. Change a key in two deploys:

<!-- snippet: examples/secrets/main.go#rotate -->
```go
second := newKey("seal-2")
readBoth := codec.Keys{Seal: []codec.Key{first.Seal[0], second}, Hash: first.Hash}  // deploy 1, everywhere
useSecond := codec.Keys{Seal: []codec.Key{second, first.Seal[0]}, Hash: first.Hash} // deploy 2
tooEarly := codec.Keys{Seal: []codec.Key{second}, Hash: first.Hash}                 // the old key is gone
```

1. Add the new key in **second** place, everywhere. Now every process can read what it will meet.
2. Move it to the **first** place. New payloads use it.

Keep the old key. Saved payloads are not encrypted again, so without it they cannot be read:

```text
deploy 1: "printed for maria" <nil>
deploy 2: "printed for maria" <nil>
old key dropped: "" the output of run letter-1: workflow: the codec cannot work now: workflow: this host does not hold seal:seal-1
```

The run is not damaged: put the key back and it works again. The same steps hold for a `Hash` key. In a fleet of workers, one without the key leaves the run to a worker that has it. A codec of your own says which keys it has in [`KeyHolder`](https://pkg.go.dev/github.com/ubgo/workflow/journal#KeyHolder); without it, no worker takes the runs under a retired key. When runs of its flows are due for more than five minutes ([`UnservedAfter`](https://pkg.go.dev/github.com/ubgo/workflow/engine#UnservedAfter)) and need a key it lacks, a worker writes a warning with the flow and the id of the key, and [`Lacked`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Lacked) lists them for a check of your own. Drop an old key only when no saved run that used it will be read again. Never use an id again for another secret.

**A run that lives for years** moves to the new `Seal` key at its next [`ContinueAsNew`](waiting.md#runs-that-live-for-months). Workers without the old key run it from then on. But not all of it moves:

| Under the old key | Who opens it |
|---|---|
| the generations that ended, until the retention deletes them | a page that shows them |
| a signal that came before the change, until a wait takes it | the flow. Without the key the run waits |
| the input the run was started with, as long as the run is there | a page that shows it |
| that input, and the signals the run took | a child that starts again because its parent was reset. Without the key that child waits |

So keep the old `Seal` key while such a run is there. To find out, page through [`Query`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Query) over all runs: when none was `Created` before the last host began to seal with the new key, nothing in the store is under the old one. Leave an hour or more between the two times, since the clocks of hosts differ. Copies outside the store need the old key for as long as you keep them: a [recorder](https://pkg.go.dev/github.com/ubgo/workflow/recorder) that keeps payloads has them as they were sealed, in its archive too, and so has a backup. `Lacked` does not help to decide: it lists the runs that wait for a key now, and not those that will need one later. **If a key must be destroyed on a date**, keep the data in a table of your own, where you can seal it again, and give the flow its id. A `Hash` key never moves. A run needs the one it was started under in every generation.

### What encryption does not cover

These stay readable, because the store has to find and show runs by them:

- error text and registered error values
- the names of flows, actions, signals, queues, schedules and Go types, and call ids
- run ids and run keys
- the keys of [`LimitBy`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.LimitBy) and of a rate limit. Those of `LimitBy` stay until the last run that names them is deleted, and those of a limit that a person or [`MaxOf`](https://pkg.go.dev/github.com/ubgo/workflow/engine#MaxOf) set stay for good. Those of a rate limit stay until a prune after the bucket has drained, up to an hour later. With no [`Retention`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Retention) all of them stay
- the [`DeliveryID`](https://pkg.go.dev/github.com/ubgo/workflow#DeliveryID) of a signal, as long as the run remembers it
- labels, who started a run (its `Source`), times, statuses and the number of tries
- the ids of the workers, and who changed the version of a flow and the reason they gave
- the input of a schedule, in the row of the schedule; the runs it starts have it encrypted
- the input of an entry in an [outbox](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore/outbox), until its run is started, and for as long as the entry is dead

**One person cannot be forgotten alone.** All runs share the keys. So keep a person in a row of your own, put the row's id into the input, and let no call return the name or the address. Delete the row when the person asks.

So never build a run key, the key of a limit or a delivery id from an email address. Use your own id.

And encryption does not lift the check at the top of this page: a marked value is refused in an encrypted store too.

## Pitfalls

- **The mark is on the field's type, not on the data.** Copying a token into a `string` removes the protection. Keep the marked type until the line that sends it.
- **A secret in a result.** An action that creates a token returns its name, and puts the token in your secret store itself.
- **Keys in the code.** Read them from your secret store at start. Losing a `Seal` key loses the payloads.
- **One key for ever.** A `Seal` key is good for about four billion payloads. Change it well before.

## Next

- [Flows and calls](flows-and-calls.md): what is saved, and when.
- [Errors and retries](errors-and-retries.md): registered errors and what a flow can decide on.
- [Running inline](inline.md): stores and the other options.
