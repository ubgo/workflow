// Package codec encrypts what a store keeps of a run: its input and output, the
// results of its calls, its signals, events and progress.
//
// A codec turns a value into the bytes that are saved, and back. A host uses
// [JSON] when it is given none, so an app that may keep its data in plain text
// needs nothing from here. When a name or an address must not be readable in
// the database or in a backup, wrap that codec with [Encrypted]:
//
//	c, err := codec.Encrypted(codec.JSON(), codec.Keys{Seal: sealKeys, Hash: hashKeys})
//
// and give it to the host: to an engine with engine.Codec(c), to a store for
// RunInline with journal.WithCodec(store, c). The flows do not change.
//
// # What stays readable
//
// The input of a schedule is sealed only in the runs it starts: its own row has it
// as plain JSON. So has an entry of an outbox (package sqlstore/outbox), until its
// run is started, and for as long as the entry is dead.
//
// Error texts and registered error values are saved as they are. So is what a store
// finds and orders runs by:
//
//   - the names of flows, actions, signals, calls, queues, schedules and Go types
//   - run ids and run keys, the keys of LimitBy and of a rate limit, and the
//     DeliveryID of a signal
//   - labels, who started a run (its Source), times and statuses
//   - the ids of the workers, and who changed the version of a flow and why
//
// The key of a limit can still be there when its runs are deleted. Never build a run key,
// the key of a limit or a delivery id from an email address, and keep personal data out
// of errors.
//
// Encryption does not let you forget one person: all runs share the keys, so throwing a key
// away loses the payloads of everybody. Keep a person in a row of your own and put its id
// into the input. Let no call return the name or the address either, and delete the row when
// the person asks.
//
// The codec is for the payloads of runs. Seal the columns of your own tables yourself,
// with another key.
//
// Encryption is not for passwords and tokens either: give their type a
// WorkflowSecret method, and the library refuses to save them with any codec. That is a
// token that logs somebody in. The token of a card, which a payment provider gave you and
// takes from nobody else, may be saved, sealed.
//
// # The two kinds of keys
//
// A seal key encrypts, with AES-256-GCM. A hash key makes the hashes by which
// two inputs are compared, with HMAC-SHA-256, so that nobody with a copy of the
// store can test a guess. The first key of each list is in use, and the others
// only read what they wrote. Each payload names its key.
//
// To change a key, first add the new one in second place on every host. Then move it
// to the front. Keep the old key for as long as a saved run that used it may be read:
// the payloads are not encrypted again, and the library cannot know when that is
// over.
//
// A run that lives for years moves to the new seal key at its next ContinueAsNew: the
// input of that generation, and all that is saved after it, is under the new one.
// Workers without the old key run it from then on. What stays under the old key, for
// as long as it is kept:
//
//   - the generations that ended, for a page that shows them
//   - a signal that came before the change, for the wait that takes it
//   - the input the run was started with, for a page that shows it
//   - that input and the signals the run took, for a child that starts again because its
//     parent was reset: without the key that child waits
//
// So keep an old seal key while such a run is there. engine.Engine.Lacked lists the
// runs that wait for a key now, and not those that will need one later.
//
// To find out whether an old seal key is still needed, page through engine.Engine.Query over
// all runs. When none has a backend.RunRow.Created before the time at which the last host
// began to seal with the new key, no payload in the store is under the old one. Created is
// by the clock of a host, so leave an hour or more between them. It takes as long as the
// oldest run is kept. Copies outside the store are not in that answer: a recorder that keeps
// payloads (package recorder) has them as they were sealed, in its archive too, for longer
// than the run is there, and a backup is as old as its day.
//
// When a key must be destroyed on a date, do not put the data in a run at all: keep it in
// a table of your own, where you can seal it again, and give the flow its id.
//
// A run keeps the hash key it was started under in every generation. An old one is
// needed longer still, as long as the engine remembers the keys of deleted runs (its
// KeptKeys): without it, a start under such a key fails with a
// *journal.MissingKeyError and not with ErrExists.
//
// A seal key is good for 2^32 payloads.
//
// # Keys from a key service
//
// To take the keys from a service, wrap this codec in one of your own, as
// Example_keyService does. Three things go wrong easily:
//
//   - While the service is away, return an error that has a method Temporary() bool and says
//     true: the run is then tried again later. Any other error, but for a deadline or a
//     [journal.MissingKeyError], is final and stops the run ([journal.Codec]).
//   - Hand on KeyHashID, KeyHash and Holds too ([journal.KeyHasher], [journal.KeyHolder]).
//     Without the first two the inputs are hashed with no key, and without Holds no worker
//     takes a run under an older hash key, or one that was given back for a key.
//   - Holds answers from memory. So fetch the keys every few minutes, also when nobody asks
//     for one: a run under a hash key that is new here, or one that was given back for a key,
//     waits until then.
//
// # What goes wrong
//
// [Encrypted] refuses a key of the wrong size, an id used twice, and one secret
// used for both kinds, with workflow.ErrMisuse. A host that lacks a key gets a
// *journal.MissingKeyError that names it. The run is not harmed: an engine
// gives it back for a host that has the key, and RunInline returns the error. A
// payload that was changed does not open, and neither does one that was copied
// into a run of another flow or with another key. Runs of one flow that had the
// same key, one after the other, do open each other's payloads.
// So do the payloads of one run: somebody who can write to the store can put one in the
// place of another. Encryption keeps readers out, not writers.
package codec
