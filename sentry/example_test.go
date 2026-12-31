package sentry_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sentry"
)

// An engine whose failed runs become events in Sentry. The transport keeps the
// events here, so that nothing is sent: an app leaves it out and gives its own
// Dsn.
func Example() {
	kept := &sentrygo.MockTransport{}
	client, err := sentrygo.NewClient(sentrygo.ClientOptions{Dsn: "https://key@sentry.invalid/1", Transport: kept})
	if err != nil {
		log.Fatal(err)
	}
	rep, err := sentry.New(sentrygo.NewHub(client, sentrygo.NewScope()))
	if err != nil {
		log.Fatal(err)
	}
	eng := engine.New(memory.New(), engine.Observe(rep.Observer()))

	sending, stopSending := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		_ = rep.Start(sending) // nil, when sending ends
	}()

	pay := workflow.Define("pay", func(ctx workflow.Ctx, card string) (string, error) {
		return workflow.Run(ctx, "charge", func(context.Context) (string, error) {
			return "", workflow.Permanent(errors.New("the bank refuses card " + card))
		})
	})
	ctx := context.Background()
	worker := eng.Worker()
	if err := worker.Register(pay); err != nil {
		log.Fatal(err)
	}
	go func() { _ = worker.Start(ctx) }()
	run, err := pay.Start(ctx, eng, "0000")
	if err != nil {
		log.Fatal(err)
	}
	if _, err := run.Result(ctx); err == nil {
		log.Fatal("the bank took the card")
	}

	// At the end of the process: first the worker, then the sending, then what
	// is still in the queue.
	if err := worker.Drain(ctx); err != nil {
		log.Fatal(err)
	}
	stopSending()
	<-stopped
	if !rep.Flush(ctx) { // an app gives a ctx with a deadline
		log.Print("some failures were not sent")
	}

	for _, e := range kept.Events() {
		fmt.Println(e.Level, e.Tags[sentry.TagFlow], e.Tags[sentry.TagCall])
		fmt.Println(e.Exception[0].Value) // the card is not in it
	}
	// Output:
	// error pay charge
	// charge#0: the call failed; its text is not sent (see WithErrorText)
}

// One issue in Sentry for each flow and version, in place of
// DefaultFingerprint.
func ExampleWithFingerprint() {
	byVersion := func(f sentry.Failure) []string { return []string{f.Flow, fmt.Sprint(f.Version)} }
	_ = sentry.WithFingerprint(byVersion) // an option of New

	fmt.Println(byVersion(sentry.Failure{What: sentry.WhatRun, Flow: "pay", Version: 2}))
	// Output:
	// [pay 2]
}

// The id of a run is always sent. Here it is taken out, because the app made it
// from an email address with workflow.RunIDOf. An fn that returns nil drops the
// event.
func ExampleWithEvent() {
	noRunID := func(e *sentrygo.Event, _ sentry.Failure) *sentrygo.Event {
		delete(e.Contexts[sentry.ContextName], "run_id")
		return e
	}
	_ = sentry.WithEvent(noRunID) // an option of New

	e := noRunID(&sentrygo.Event{Contexts: map[string]sentrygo.Context{sentry.ContextName: {"run_id": "alice@example.com", "attempt": 1}}}, sentry.Failure{})
	fmt.Println(e.Contexts[sentry.ContextName])
	// Output:
	// map[attempt:1]
}
