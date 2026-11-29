package handlers_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/handlers"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/models"
)

// Iceberg LoadTable resolves a table to the registration with exactly that
// selector. An unknown name is the existing Iceberg 404 whatever the number
// of registrations: it used to fall back to the only registration of a
// single-table source, handing out that table's registration id and
// foundry-vended query route under a name that was never registered.
// Real-HTTP proof: iceberg_loadtable_match_http_pg_test.go.
func TestIcebergLoadTableMatchesExactTableName(t *testing.T) {
	owner := uuid.New()
	store := newFakeStore(owner)
	source := store.connections[0].ID
	h := &handlers.Handlers{Repo: store}

	register := func(selector string) uuid.UUID {
		reg, err := store.UpsertRegistration(context.Background(), source,
			models.DiscoveredSource{Selector: selector, DisplayName: selector, SourceKind: "postgresql"},
			"zero_copy", false, true, nil, json.RawMessage(`{"supports_zero_copy":true}`))
		require.NoError(t, err)
		return reg.ID
	}
	load := func(table string) *httptest.ResponseRecorder {
		req := withRouteParam(withRouteParam(authedReq(http.MethodGet, "/iceberg/v1/namespaces/pg/tables/"+table, ``, owner), "namespace", "pg"), "table", table)
		rec := httptest.NewRecorder()
		h.IcebergLoadTable(rec, req)
		return rec
	}
	type loadTable struct {
		Config struct {
			RegistrationID string `json:"registration_id"`
			FoundryVended  string `json:"foundry-vended"`
		} `json:"config"`
	}
	assertAnswers := func(t *testing.T, table string, registration uuid.UUID) {
		t.Helper()
		rec := load(table)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var got loadTable
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got), rec.Body.String())
		assert.Equal(t, registration.String(), got.Config.RegistrationID)
		assert.Equal(t, fmt.Sprintf("/api/v1/data-connection/sources/%s/registrations/%s/query", source, registration), got.Config.FoundryVended)
	}
	assertNotFound := func(t *testing.T, table string, registered ...uuid.UUID) {
		t.Helper()
		rec := load(table)
		require.Equal(t, http.StatusNotFound, rec.Code, "unknown table %q: %s", table, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "table '"+table+"' not found")
		for _, absent := range []string{"foundry-vended", "/registrations/"} {
			assert.NotContains(t, rec.Body.String(), absent, "404 for %q must not carry %q", table, absent)
		}
		for _, id := range registered {
			assert.NotContains(t, rec.Body.String(), id.String(), "404 for %q must not name a registration", table)
		}
	}

	orders := register("public.orders")
	t.Run("single registration answers its own name", func(t *testing.T) {
		assertAnswers(t, "public.orders", orders)
	})
	t.Run("single registration does not answer an unknown name", func(t *testing.T) {
		assertNotFound(t, "public.orders_typo", orders)
		assertNotFound(t, "no_such_table", orders)
	})

	archive := register("public.orders_archive")
	t.Run("two registrations answer their own names", func(t *testing.T) {
		assertAnswers(t, "public.orders", orders)
		assertAnswers(t, "public.orders_archive", archive)
	})
	t.Run("two registrations do not answer an unknown name", func(t *testing.T) {
		assertNotFound(t, "public.orders_typo", orders, archive)
		assertNotFound(t, "no_such_table", orders, archive)
	})
}
