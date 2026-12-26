package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// lineageTable is wf_lineages: one row is one LineageStore record: a run or
// step that read or wrote a dataset version.
func lineageTable() table {
	return decl.Table{
		Stem: tblLineage,
		Type: "Lineage",
		Was:  "lineage",
		Cols: []decl.Column{
			// id is the key and the last tie-break of every listing.
			decl.Serial("id"),
			decl.Col("ident", decl.ID),
			decl.Col("kind", decl.Name),
			decl.Col("ds_hash", decl.ID),
			decl.Col("dataset", decl.Text),
			decl.Col("version", decl.Text),
			decl.Col("run", decl.Name),
			decl.Col("workflow", decl.Text),
			decl.Col("step", decl.Text),
			decl.Col("trig", decl.Name),
			decl.Col("meta", decl.Text),
			decl.Col("at_s", decl.Int),
			decl.Col("at_n", decl.Int),
		},
		Uniques: [][]string{
			// A record is written once under its ident.
			decl.Keys("ident"),
		},
		Indexes: []decl.Index{
			// A dataset's records, newest first.
			decl.Ix("ds_hash", "kind", "at_s", "at_n", "id").Formerly("dataset"),
			// A run's records, newest first.
			decl.Ix("run", "at_s", "at_n", "id").Formerly("run"),
			// A trigger's records of a dataset, newest first.
			decl.Ix("trig", "ds_hash", "at_s", "at_n", "id").Formerly("trig"),
		},
	}
}
