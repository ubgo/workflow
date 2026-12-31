// Package reference holds flows of the kind and size an app ships: an order
// that refunds, an approval that waits for days, a fan-out, a nightly report, a
// nightly sync of every account, a webhook delivery, a trial that sleeps thirty
// days, a support ticket, an agent that asks questions, and a deploy with a dry
// run and an undo. The world around them (payments, mail, a courier) is Shop, a
// stand-in that only remembers what it was asked.
//
// The tests run every flow under workflowtest.Check, on a worker with the
// memory backend and on a worker with SQLite, and with Postgres too when
// WFTEST_PG_DSN names one. testdata/histories holds a saved run of each path;
// the replay gate reads them. After a change to a flow that is not released
// yet, delete the flow's files there and save them again:
//
//	go test ./reference -run TestFlows -update
package reference
