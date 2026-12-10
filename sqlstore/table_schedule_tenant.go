package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// scheduleTenantTable is wf_schedule_tenant: one row is the Schedule.Tenant of
// a schedule that has one.
func scheduleTenantTable() table {
	return decl.Table{
		Stem: tblScheduleTenant,
		Cols: []decl.Column{
			decl.Col("schedule_id", decl.ID),
			decl.Col("tenant", decl.Name),
		},
		Key: decl.Keys("schedule_id"),
	}
}
