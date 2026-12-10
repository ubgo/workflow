package sqlstore

import (
	"context"
	"database/sql"
)

// writeTenant stores tenant as schedule id's tenant in tx: no row for none.
// The delete comes first so the transaction opens with a write.
func (c *Client) writeTenant(ctx context.Context, tx *sql.Tx, id, tenant string) error {
	if _, err := c.st.exec(ctx, tx, "DELETE FROM {schedule_tenants} WHERE schedule_id = ?", id); err != nil {
		return err
	}
	if tenant == "" {
		return nil
	}
	_, err := c.st.exec(ctx, tx, "INSERT INTO {schedule_tenants} (schedule_id, tenant) VALUES (?, ?)", id, tenant)
	return err
}
