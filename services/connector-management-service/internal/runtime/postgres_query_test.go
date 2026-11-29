package runtime

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestPostgresRowsQueryKeepsBoundsAsParameters pins the statement both table
// readers send: the locked relation and its quoted key columns are the only
// SQL text that varies, and the byte bound and the row limit reach the server
// as bind parameters.
func TestPostgresRowsQueryKeepsBoundsAsParameters(t *testing.T) {
	order := []string{`"src"."batch"`, `"src"."order_id"`}
	inheritanceParent := postgresRowsQuery(`ONLY "sales"."orders"`, order)
	require.Equal(t, `SELECT CASE WHEN octet_length(row_to_json(src.*)::text) < $1 THEN row_to_json(src.*)::text END FROM ONLY "sales"."orders" AS src ORDER BY "src"."batch", "src"."order_id" LIMIT $2`, inheritanceParent)
	partitioned := postgresRowsQuery(`"sales"."orders"`, order)
	require.Equal(t, `SELECT CASE WHEN octet_length(row_to_json(src.*)::text) < $1 THEN row_to_json(src.*)::text END FROM "sales"."orders" AS src ORDER BY "src"."batch", "src"."order_id" LIMIT $2`, partitioned)
	for _, q := range []string{inheritanceParent, partitioned} {
		require.True(t, strings.HasSuffix(q, " LIMIT $2"), q)
		// No literal value of either bound is inlined once the two parameter
		// markers are removed.
		withoutMarkers := strings.NewReplacer("$1", "", "$2", "").Replace(q)
		for _, r := range withoutMarkers {
			require.False(t, r >= '0' && r <= '9', "digit %q left in %q", r, q)
		}
	}
}

// TestQueryPostgresTableRefusesLimitBelowOne covers the one bound the
// handler's clamp should never produce. It is refused before any endpoint is
// looked at.
func TestQueryPostgresTableRefusesLimitBelowOne(t *testing.T) {
	for _, limit := range []int{0, -1} {
		rows, err := QueryPostgresTable(context.Background(), TableQueryOptions{Limit: limit})
		require.ErrorContains(t, err, "row limit of at least 1", "limit %d", limit)
		require.Nil(t, rows, "limit %d", limit)
	}
}
