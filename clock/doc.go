// Package clock is where the library reads the time for its timers, so that a
// test can move the time itself.
//
// An app needs it for two things. In a test, [NewFake] makes a [Fake] that stands
// still until the test moves it: hand it to workflow.RunInline with
// workflow.Clock, and a flow that sleeps for thirty days ends at once. In a
// desktop app, [WakeChecked] makes timers that are not late by the hours the
// machine was asleep: hand it to the engine with engine.Clock. Everywhere else
// the wall clock, [Real], is used without being asked for.
//
// Code of your own that takes a [Clock] can be tested the same way.
//
// A fake clock moves only the timers that were made from it. Code that calls
// time.Now or time.Sleep, a deadline of a context, and the Timeout of a Do or a
// Run in a flow all count real time.
package clock
