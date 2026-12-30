// Package reference holds the flows the design was checked against: an order
// that refunds, an approval that waits for days, a fan-out, a nightly report, a
// nightly sync of every account, a webhook delivery, a trial that sleeps thirty
// days, a support ticket, an agent that asks questions, and a deploy with a dry
// run and an undo. Each is code an app could ship; the world around it
// (payments, mail, a courier) is Shop, a stand-in that only remembers what it
// was asked.
//
// Five of them, W1 to W5 in their comments, are the shapes real apps asked
// for: the deploy, the approval, the sync, the delivery and the ticket.
//
// The tests run every flow under workflowtest.Check, on a worker with the
// memory backend and on a worker with SQLite, and with Postgres too when
// WFTEST_PG_DSN names one. testdata/histories holds a saved run of each path;
// the replay gate reads them. After a change to a flow that is not released
// yet, delete the flow's files there and save them again:
//
//	go test ./reference -run TestFlows -update
package reference
