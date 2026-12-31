// Package cronext reads the cron dialects that workflow.Schedule does not take:
// a seconds field, a year field, and the day items L, W and #. It also spreads
// schedules that are written alike (Hash), and reads a schedule's fields back as
// lists (FieldsOf).
//
// It is for code that asks for the next time itself. A flow's schedule is read
// with cron.Parse, which refuses these forms; what Hash returns is standard, and
// a schedule takes it. No parser here is chosen by itself: some dialects put the
// seconds first and others put a year last, so the caller says which one a text
// is in.
//
// Every parser returns a cron.Schedule, with the zones and the daylight saving
// rules of package cron, and every error is a *cron.ParseError that names the
// field.
package cronext
