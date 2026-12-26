// Package reference holds the flows the design was checked against, one file
// each: an order that refunds, an approval with a deadline, a fan-out, a
// nightly report, a trial that sleeps thirty days, a support ticket, an agent
// that asks questions, and a deploy. Each is code an app could ship; the
// world around it (payments, mail, a courier) is Shop, a stand-in that only
// remembers what it was asked.
package reference
