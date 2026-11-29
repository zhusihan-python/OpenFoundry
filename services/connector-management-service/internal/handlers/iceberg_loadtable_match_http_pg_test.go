//go:build integration

package handlers_test

// Iceberg LoadTable exact-match regression over REAL HTTP against the full
// router and a real PostgreSQL-backed repo — the seven scenarios of the
// loadtable-match acceptance: a single-registration source and a
// two-registration source, each asked for its registered table name(s) and
// for an unknown one. A known name answers its own registration and the
// foundry-vended route reads exactly the preset rows; an unknown name is the
// existing Iceberg 404 and carries no foundry-vended path, no query route and
// no registration id.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	authmw "github.com/openfoundry/openfoundry-go/libs/auth-middleware"
	"github.com/openfoundry/openfoundry-go/libs/observability"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/config"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/handlers"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/models"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/repo"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/server"
)

const (
	ltmOrdersA  = `[{"order_id":"ORD-7001","customer":"ada","amount":10.5,"marker":"LT-MATCH-A"},{"order_id":"ORD-7002","customer":"bob","amount":20,"marker":"LT-MATCH-A"},{"order_id":"ORD-7003","customer":"cy","amount":30,"marker":"LT-MATCH-A"}]`
	ltmOrdersB  = `[{"order_id":"ORD-8001","customer":"dana","amount":1,"marker":"LT-MATCH-B-ORDERS"},{"order_id":"ORD-8002","customer":"felix","amount":2,"marker":"LT-MATCH-B-ORDERS"}]`
	ltmArchiveB = `[{"order_id":"ORD-9001","customer":"evan","amount":3,"marker":"LT-MATCH-B-ARCHIVE"}]`
)

func ltmJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(value)
	require.NoError(t, err)
	return raw
}

func TestIcebergLoadTableExactMatchHTTPAgainstPG(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	store := vteBootRepo(ctx, t)

	jwtCfg := authmw.NewJWTConfig("ltm-synthetic-jwt-secret") // synthetic harness secret, never real env material
	cfg := &config.Config{}
	cfg.Service.Name = "connector-management-service"
	cfg.Service.Version = "ltm-acceptance"
	srv := server.New(cfg, jwtCfg, &handlers.Handlers{Repo: store}, observability.NewMetrics())
	ts := httptest.NewServer(srv.Handler)
	defer ts.Close()
	client := ts.Client()
	client.Timeout = 30 * time.Second

	owner := uuid.New()
	claims := authmw.BuildAccessClaims(jwtCfg, authmw.AccessClaimsInput{UserID: owner, Email: "ltm@example.test", Name: "ltm"})
	tok, err := authmw.EncodeToken(jwtCfg, &claims)
	require.NoError(t, err)
	token := "Bearer " + tok

	do := func(method, path, body string) (int, []byte) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, ts.URL+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Authorization", token)
		resp, err := client.Do(req)
		require.NoError(t, err)
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return resp.StatusCode, raw
	}

	type table struct{ selector, rows string }
	sources := []struct {
		name   string
		tables []table
	}{
		{"ltm_orders", []table{{"orders", ltmOrdersA}}},
		{"ltm_two", []table{{"orders", ltmOrdersB}, {"orders_archive", ltmArchiveB}}},
	}
	unknown := []string{"orders_typo", "no_such_table"}
	var allIDs []uuid.UUID // every registration of every source: no 404 may name one

	for _, src := range sources {
		sourceConfig := map[string]any{"tables": []map[string]any{}}
		registrations := map[string]any{"registrations": []map[string]any{}}
		for _, tbl := range src.tables {
			sourceConfig["tables"] = append(sourceConfig["tables"].([]map[string]any), map[string]any{
				"selector": tbl.selector, "display_name": tbl.selector, "supports_zero_copy": true,
				"sample_rows": json.RawMessage(tbl.rows),
			})
			registrations["registrations"] = append(registrations["registrations"].([]map[string]any),
				map[string]any{"selector": tbl.selector, "registration_mode": "zero_copy"})
		}
		created, err := store.CreateConnection(ctx, &models.CreateConnectionRequest{
			Name: src.name, ConnectorType: "generic", Config: ltmJSON(t, sourceConfig),
		}, repo.Tenant{OwnerID: owner})
		require.NoError(t, err, "create source %s", src.name)

		status, raw := do(http.MethodPost, "/api/v1/data-connection/sources/"+created.ID.String()+"/registrations/bulk", string(ltmJSON(t, registrations)))
		require.Equal(t, http.StatusOK, status, string(raw))
		var bulk struct {
			Created []models.ConnectionRegistration `json:"created"`
			Errors  []any                           `json:"errors"`
		}
		require.NoError(t, json.Unmarshal(raw, &bulk), string(raw))
		require.Empty(t, bulk.Errors, string(raw))
		ids := map[string]uuid.UUID{}
		for _, reg := range bulk.Created {
			ids[reg.Selector] = reg.ID
			allIDs = append(allIDs, reg.ID)
		}

		for _, tbl := range src.tables {
			t.Run(src.name+"/"+tbl.selector+" answers its own name", func(t *testing.T) {
				status, raw := do(http.MethodGet, "/iceberg/v1/namespaces/"+src.name+"/tables/"+tbl.selector, "")
				require.Equal(t, http.StatusOK, status, string(raw))
				var got struct {
					Config struct {
						RegistrationID string `json:"registration_id"`
						FoundryVended  string `json:"foundry-vended"`
					} `json:"config"`
				}
				require.NoError(t, json.Unmarshal(raw, &got), string(raw))
				assert.Equal(t, ids[tbl.selector].String(), got.Config.RegistrationID)
				assert.Equal(t, "/api/v1/data-connection/sources/"+created.ID.String()+"/registrations/"+ids[tbl.selector].String()+"/query",
					got.Config.FoundryVended)

				// Following the route reads exactly the preset rows, line by line.
				status, raw = do(http.MethodPost, got.Config.FoundryVended, "{}")
				require.Equal(t, http.StatusOK, status, string(raw))
				var answer struct {
					Rows []json.RawMessage `json:"rows"`
				}
				require.NoError(t, json.Unmarshal(raw, &answer), string(raw))
				assert.JSONEq(t, tbl.rows, string(ltmJSON(t, answer.Rows)))
			})
		}
		for _, name := range unknown {
			t.Run(src.name+"/"+name+" is not found", func(t *testing.T) {
				status, raw := do(http.MethodGet, "/iceberg/v1/namespaces/"+src.name+"/tables/"+name, "")
				assertIcebergNotFound(t, status, raw, "table", name, allIDs...)
			})
		}
	}

	// Every entry point answers a missing namespace with NoSuchNamespaceException.
	t.Run("a missing namespace is not found on every entry point", func(t *testing.T) {
		const missing = "no_such_namespace"
		for _, entry := range []struct{ name, path string }{
			{"GetNamespace", "/iceberg/v1/namespaces/" + missing},
			{"ListTables", "/iceberg/v1/namespaces/" + missing + "/tables"},
			{"LoadTable", "/iceberg/v1/namespaces/" + missing + "/tables/orders"},
		} {
			status, raw := do(http.MethodGet, entry.path, "")
			assertIcebergNotFound(t, status, raw, "namespace", missing, allIDs...)
		}
	})
}
