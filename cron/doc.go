// Package cron reads cron expressions and works out when they fire. An app uses
// it to write the times of a workflow.Schedule, or alone, to show a person the
// next fire times. It starts nothing: the engine fires schedules.
//
//	nightly := cron.Spec{Expr: "30 2 * * *", Loc: berlin}
//	morning := cron.Spec{Expr: cron.DailyAt("9:00").Weekdays().MustExpr(), Loc: berlin}
//
// A [Spec] is an expression and a time zone, which is UTC when none is given and
// never the zone of the machine. [LoadZone] finds a zone by its name, and
// refuses a name that is not known. Import package cron/tzdata when the
// container image has no time zones.
//
// [Parse] reads an expression, and refuses a bad one with a *[ParseError] that
// names the field. [Schedule].Next gives the next fire time. It reads no clock:
// you say from when. [Describe] says an expression in English.
//
// # Syntax
//
// An expression has five fields: minute, hour, day of the month, month, day of
// the week. Each is a list of items with commas between them. An item is "*", a
// value "5" or a range "1-10", and may end in a step: "*/15", "1-10/2", or
// "5/20", which means from 5 to the highest value. A number has digits only, no
// sign. Months may be JAN to DEC and
// weekdays SUN to SAT, in any case. Sunday is 0 or 7.
//
// These words stand for a whole expression: @yearly and @annually
// ("0 0 1 1 *"), @monthly ("0 0 1 * *"), @weekly ("0 0 * * 0"), @daily and
// @midnight ("0 0 * * *"), @hourly ("0 * * * *"). "@every 90s" is a fixed
// interval. It fires at the multiples of the interval since 1970-01-01 00:00 UTC, whatever
// the time zone and whenever the schedule was made: "@every 24h" at midnight UTC, "@every
// 168h" on Thursdays. For a time of day use @daily or five fields.
//
// Package x/cronext reads more, such as seconds and the last day of a month. It is
// an experiment, for code that asks for the fire times itself: workflow.Schedule
// takes only what Parse takes.
//
// # Two day fields
//
// When both the day of the month and the day of the week are given, a day fires
// if either of them matches, as in other crons: "0 0 1 * MON" fires on the 1st
// of the month and on every Monday. When one of the two starts with "*", also as
// "*/2", both have to match.
//
// # When the clock changes
//
// In spring an hour of the wall clock is left out, and in autumn one comes twice.
// What then happens depends on the hour field:
//
//   - When it does not take every hour, as in "30 2 * * *" or "0 */2 * * *", each
//     of its times fires once on such a day. A time that is left out fires at the
//     first moment after the gap, and a time that comes twice fires the first time.
//     So a daily job runs once each day. Times that are left out together fire once
//     together, and so does a time that falls on the first moment after the gap.
//   - When it takes every hour, as in "0 * * * *", the schedule follows real
//     time: nothing fires in the hour that is left out, and the hour that comes
//     twice fires twice.
//
// "@every" does not look at the wall clock, so the change does not move it.
package cron
