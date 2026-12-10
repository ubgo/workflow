package sqlstore

import "github.com/ubgo/workflow/sqlstore/internal/decl"

// inboxTable is wf_inbox: one row is one message a consumer has taken or holds
// (Inbox), keyed as wf_data is.
func inboxTable() table {
	return decl.Table{
		Stem: tblInbox,
		Cols: []decl.Column{
			// key_hash is keyed as wf_data's (decl.KeyNoNotNull).
			decl.KeyNoNotNull("key_hash", decl.ID),
			decl.Col("consumer", decl.Text),
			decl.Col("msg_id", decl.Text),
			decl.Col("state", decl.Short),
			decl.Col("token", decl.ID),
			decl.Col("until_ns", decl.Int),
		},
		Key: decl.Keys("key_hash"),
		Indexes: []decl.Index{
			// The sweep of expired entries.
			decl.Ix("until", "until_ns"),
		},
	}
}
