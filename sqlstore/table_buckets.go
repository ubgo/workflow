package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// bucketsTable is wf_buckets: one row is one BucketStore token bucket: its
// level and when it was last filled.
func bucketsTable() table {
	return decl.Table{
		Stem: tblBuckets,
		Type: "Bucket",
		Cols: []decl.Column{
			decl.Col("key_hash", decl.ID),
			decl.Col("bkey", decl.Text),
			decl.Col("level", decl.Name),
			decl.Col("at_ns", decl.Int),
			decl.Col("ver", decl.Int),
		},
		Key: decl.Keys("key_hash"),
	}
}
