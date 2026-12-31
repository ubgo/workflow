package cron

import "time"

// Spec is a schedule as plain data: an expression and the zone it is read
// in, so a store can keep both in a row:
//
//	cron.Spec{Expr: cron.DailyAt("02:00").MustExpr(), Loc: berlin}
//
// A nil Loc is UTC, as for Schedule.Next. Spec checks nothing by itself:
// workflow.Schedule parses Expr with Parse and holds the error.
type Spec struct {
	Expr string         // what Parse reads: "30 2 * * *"
	Loc  *time.Location // the zone it is read in; nil is UTC
}
