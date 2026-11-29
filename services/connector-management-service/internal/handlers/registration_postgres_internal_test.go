package handlers

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/models"
)

// TestClampQueryLimit pins the row limit range of the registration query.
func TestClampQueryLimit(t *testing.T) {
	for _, tc := range []struct{ in, want int }{{-5, 1}, {0, 1}, {1, 1}, {10, 10}, {500, 500}, {501, 500}, {1_000_000, 500}} {
		require.Equal(t, tc.want, clampQueryLimit(tc.in), "limit %d", tc.in)
	}
}

// TestPostgresSelectorNamesTable covers which registrations may read the one
// table a PostgreSQL source is configured with. The selector is matched as a
// whole string and never parsed: its qualified name and the source's own
// discovery name designate the table, and nothing else does.
func TestPostgresSelectorNamesTable(t *testing.T) {
	table := models.SnapshotTable{Schema: "sales", Name: "orders"}
	configured := func(name string) *models.Connection {
		return &models.Connection{Name: name, ConnectorType: "postgresql", Config: json.RawMessage(`{"sync":{"postgres_table":{"schema":"sales","name":"orders"}}}`)}
	}
	for _, selector := range []string{"sales.orders", "orders"} {
		require.True(t, postgresSelectorNamesTable(configured("orders"), table, selector), selector)
	}
	for _, selector := range []string{
		"", "sales", "orders.sales", "public.orders", "SALES.ORDERS", `"sales"."orders"`, " sales.orders", "sales.orders ",
		"sales.order_history", "regional_orders", "orders.order_history", "sales.ORDER_HISTORY",
		"orders; DROP TABLE sales.orders", "orders; --", "sales.orders LIMIT 1", "*",
	} {
		require.False(t, postgresSelectorNamesTable(configured("orders"), table, selector), selector)
	}
	// The discovery name is the source's own: another source's name does not
	// designate the table, and the qualified name does not depend on it.
	require.False(t, postgresSelectorNamesTable(configured("eu-orders"), table, "orders"))
	require.True(t, postgresSelectorNamesTable(configured("eu-orders"), table, "eu-orders"))
	require.True(t, postgresSelectorNamesTable(configured("eu-orders"), table, "sales.orders"))
}
