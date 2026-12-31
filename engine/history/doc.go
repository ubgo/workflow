// Package history reads the saved history of runs out of a backend: one
// run's (Read, All), or a sample of every version's as files for the replay
// check an app's CI makes before a deploy (WriteLive). It needs no engine, no
// worker and no codec, and it changes nothing.
//
// Payloads come as they were saved, sealed when a codec sealed them.
//
// Of puts an engine and these reads together, for a library that asks its
// host for a history: update.Ask. Such a Host opens payloads too, with the codec of
// the engine.
package history
