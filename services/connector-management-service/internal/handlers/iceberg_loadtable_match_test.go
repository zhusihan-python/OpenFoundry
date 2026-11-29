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
// assertIcebergNotFound checks the Iceberg REST error for a missing object:
// 404 with the nested code/type/message, and nothing that names a
// registration or a query route. The type follows what is missing: a table
// in an existing namespace is NoSuchTableException (Iceberg REST v1), a
// namespace NoSuchNamespaceException.
func assertIcebergNotFound(t *testing.T, status int, body []byte, kind, value string, registered ...uuid.UUID) {
	t.Helper()
	require.Equal(t, http.StatusNotFound, status, "%s %q: %s", kind, value, string(body))
	var got struct {
		Error struct {
			Code    int    `json:"code"`
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(body, &got), string(body))
	wantType := "NoSuchNamespaceException"
	if kind == "table" {
		wantType = "NoSuchTableException"
	}
	assert.Equal(t, 404, got.Error.Code)
	assert.Equal(t, wantType, got.Error.Type)
	assert.Equal(t, fmt.Sprintf("%s '%s' not found", kind, value), got.Error.Message)
	for _, absent := range []string{"foundry-vended", "/registrations/"} {
		assert.NotContains(t, string(body), absent, "404 for %s %q must not carry %q", kind, value, absent)
	}
	for _, id := range registered {
		assert.NotContains(t, string(body), id.String(), "404 for %s %q must not name a registration", kind, value)
	}
}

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
	serve := func(handler func(http.ResponseWriter, *http.Request), params map[string]string) *httptest.ResponseRecorder {
		req := authedReq(http.MethodGet, "/iceberg/v1/", ``, owner)
		for key, value := range params {
			req = withRouteParam(req, key, value)
		}
		rec := httptest.NewRecorder()
		handler(rec, req)
		return rec
	}
	load := func(table string) *httptest.ResponseRecorder {
		return serve(h.IcebergLoadTable, map[string]string{"namespace": "pg", "table": table})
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
		assertIcebergNotFound(t, rec.Code, rec.Body.Bytes(), "table", table, registered...)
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
	t.Run("a missing namespace is NoSuchNamespaceException on every entry point", func(t *testing.T) {
		const missing = "no_such_namespace"
		for _, entry := range []struct {
			params map[string]string
			handle func(http.ResponseWriter, *http.Request)
		}{
			{map[string]string{"namespace": missing}, h.IcebergGetNamespace},
			{map[string]string{"namespace": missing}, h.IcebergListTables},
			{map[string]string{"namespace": missing, "table": "public.orders"}, h.IcebergLoadTable},
		} {
			rec := serve(entry.handle, entry.params)
			assertIcebergNotFound(t, rec.Code, rec.Body.Bytes(), "namespace", missing, orders, archive)
		}
	})
}
