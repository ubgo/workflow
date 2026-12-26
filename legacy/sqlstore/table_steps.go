package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// stepsTable is wf_steps: one row is one step of a run, with its input,
// output, attempt counts, lease and what it waits on.
func stepsTable() table {
	return decl.Table{
		Stem: tblSteps,
		Type: "Step",
		Cols: []decl.Column{
			decl.Col("id", decl.ID),
			decl.Col("run_id", decl.ID),
			decl.Col("run_seq", decl.Int),
			decl.Col("workflow", decl.Name),
			decl.Col("name", decl.Name),
			// status is one of the step* constants (sqlstore.go).
			decl.Col("status", decl.Short),
			decl.Null("in_data", decl.Blob),
			decl.Null("out_data", decl.Blob),
			// attempts counts executions started (StepInfo.Attempt); failures
			// counts attempts that returned an error, which is what the retry
			// policy is checked against.
			decl.Col("attempts", decl.Int),
			decl.Col("failures", decl.Int),
			// reclaims counts how often this attempt's lease expired and
			// another client took the step over (its worker died); past
			// WithMaxReclaims the attempt fails instead of running again.
			decl.Col("reclaims", decl.Int),
			// due is when a ready step may be claimed, when a sleep ends, or
			// when a wait expires (0: never).
			decl.Col("due", decl.Int),
			decl.Null("lease_token", decl.ID),
			decl.Col("lease_until", decl.Int),
			decl.Col("priority", decl.Int),
			decl.Col("wait_event", decl.Name),
			decl.Col("wait_key", decl.Name),
		},
		Key: decl.Keys("id"),
		Uniques: [][]string{
			// A run has one step of each name.
			decl.Keys("run_id", "name"),
		},
		Indexes: []decl.Index{
			// The claim: steps in a status that are due.
			decl.Ix("status", "due").Formerly("claim"),
			// The lease checks of a running step by its lease token.
			decl.Ix("lease_token").Formerly("lease"),
		},
	}
}
