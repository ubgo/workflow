package sqlstore

import (
	"context"
	"fmt"
)

// checkSchema fails when the schema is missing, so a missing table is an
// error at Start rather than at the first enqueue. It reads the tables, not
// the ledger, so a schema applied from InstallScript by another tool
// passes.
//
//ds:def id=sql-client-checkschema-5y2gj6z7 owner=@khanakia stability=stable
func (c *Client) checkSchema(ctx context.Context) error {
	for _, stem := range allTables {
		var n int64
		if err := c.st.one(ctx, c.st.db, "SELECT COUNT(*) FROM {"+stem+"} WHERE 1 = 0", nil, &n); err != nil {
			return fmt.Errorf("sqlstore: table %s is not readable (run Migrate, or apply InstallScript, first): %w", c.st.table(stem), err)
		}
	}
	return nil
}
