//go:build integration

package handlers_test

// DI-02 item 1 — the registration query contract (JSON + Arrow IPC) over
// REAL HTTP against the full server router (chi routes + JWT middleware) and
// a REAL PostgreSQL-backed repo. vteAssertQueryContract is the same matrix the
// fake-store unit test runs (registration_query_test.go); what only this file
// can prove is the persisted path: registrations created through the bulk
// endpoint, the tenant predicate of the real repo, and the JWT middleware —
// so the existing error semantics around the query (404 empty body for an
// unregistered id, 400/401/403/404) are asserted here as well.
//
// The PG boot follows the repo package's integration contract: CONNECTOR_DB_DSN
// when the isolated runner sets it (a fresh database is carved out per run and
// dropped afterwards), otherwise the shared testcontainers harness.

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	authmw "github.com/openfoundry/openfoundry-go/libs/auth-middleware"
	"github.com/openfoundry/openfoundry-go/libs/observability"
	testingx "github.com/openfoundry/openfoundry-go/libs/testing"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/config"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/handlers"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/models"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/repo"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/server"
)

func vteBootRepo(ctx context.Context, t *testing.T) *repo.Repo {
	t.Helper()
	var pool *pgxpool.Pool
	if dsn := os.Getenv("CONNECTOR_DB_DSN"); dsn != "" {
		admin, err := pgxpool.New(ctx, dsn)
		require.NoError(t, err, "connect CONNECTOR_DB_DSN")
		t.Cleanup(admin.Close)
		name := "vte_" + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
		_, err = admin.Exec(ctx, "CREATE DATABASE "+name)
		require.NoError(t, err, "create fresh database")
		t.Cleanup(func() {
			dropCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, _ = admin.Exec(dropCtx, "DROP DATABASE "+name)
		})
		idx := strings.LastIndex(dsn, "/")
		pool, err = pgxpool.New(ctx, dsn[:idx+1]+name)
		require.NoError(t, err, "connect fresh database")
	} else {
		harness := testingx.BootPostgres(ctx, t)
		pool = harness.Pool
	}
	t.Cleanup(pool.Close)
	require.NoError(t, repo.Migrate(ctx, pool), "run migrations")
	return &repo.Repo{Pool: pool}
}

func TestRegistrationQueryContractHTTPAgainstPG(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	store := vteBootRepo(ctx, t)

	jwtCfg := authmw.NewJWTConfig("vte-synthetic-jwt-secret") // synthetic harness secret, never real env material
	cfg := &config.Config{}
	cfg.Service.Name = "connector-management-service"
	cfg.Service.Version = "vte-acceptance"
	srv := server.New(cfg, jwtCfg, &handlers.Handlers{Repo: store}, observability.NewMetrics())
	ts := httptest.NewServer(srv.Handler)
	defer ts.Close()
	client := ts.Client()
	client.Timeout = 30 * time.Second

	mint := func(user uuid.UUID, org *uuid.UUID, roles, perms []string) string {
		claims := authmw.BuildAccessClaims(jwtCfg, authmw.AccessClaimsInput{
			UserID: user, Email: "vte@example.test", Name: "vte",
			Roles: roles, Permissions: perms, OrgID: org,
		})
		tok, err := authmw.EncodeToken(jwtCfg, &claims)
		require.NoError(t, err)
		return "Bearer " + tok
	}

	type vteResponse struct {
		status      int
		contentType string
		body        []byte
	}
	do := func(token, method, path, requestBody, accept string) vteResponse {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, ts.URL+path, strings.NewReader(requestBody))
		require.NoError(t, err)
		if token != "" {
			req.Header.Set("Authorization", token)
		}
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		resp, err := client.Do(req)
		require.NoError(t, err)
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return vteResponse{status: resp.StatusCode, contentType: resp.Header.Get("Content-Type"), body: raw}
	}

	owner := uuid.New()
	ownerToken := mint(owner, nil, nil, nil)
	created, err := store.CreateConnection(ctx, &models.CreateConnectionRequest{
		Name: "vte-orders", ConnectorType: "postgresql", Config: vteQueryConfig(),
	}, repo.Tenant{OwnerID: owner})
	require.NoError(t, err, "create source")
	source := created.ID

	// The explicit empty array must survive the round trip through PostgreSQL.
	// jsonb re-formats the text (spacing, key order), so read the value.
	stored, err := store.GetConnectionForTenant(ctx, source, repo.Tenant{OwnerID: owner})
	require.NoError(t, err)
	require.NotNil(t, stored)
	var storedConfig struct {
		Tables []struct {
			Selector   string          `json:"selector"`
			SampleRows json.RawMessage `json:"sample_rows"`
		} `json:"tables"`
	}
	require.NoError(t, json.Unmarshal(stored.Config, &storedConfig), string(stored.Config))
	var persistedEmpty json.RawMessage
	for _, table := range storedConfig.Tables {
		if table.Selector == "public.empty" {
			persistedEmpty = table.SampleRows
		}
	}
	assert.JSONEq(t, "[]", string(persistedEmpty), "explicit empty table is persisted as an empty array")

	registrations := "/api/v1/data-connection/sources/" + source.String() + "/registrations/"
	ids := map[string]uuid.UUID{}
	for _, selector := range vteSelectors {
		bulk := `{"registrations":[{"selector":"` + selector + `","registration_mode":"sync"}]}`
		resp := do(ownerToken, http.MethodPost, registrations+"bulk", bulk, "")
		require.Equal(t, http.StatusOK, resp.status, string(resp.body))
		var out struct {
			Created []models.ConnectionRegistration `json:"created"`
			Errors  []any                           `json:"errors"`
		}
		require.NoError(t, json.Unmarshal(resp.body, &out), string(resp.body))
		require.Empty(t, out.Errors, string(resp.body))
		require.Len(t, out.Created, 1, string(resp.body))
		ids[selector] = out.Created[0].ID
	}

	vteAssertQueryContract(t, func(entry, registrationID, queryBody, accept string) (int, string, []byte) {
		path := registrations + registrationID + "/query"
		if entry == "arrow" {
			path += "/arrow"
		}
		resp := do(ownerToken, http.MethodPost, path, queryBody, accept)
		return resp.status, resp.contentType, resp.body
	}, ids)

	t.Run("existing error semantics are unchanged", func(t *testing.T) {
		for _, entry := range []string{"json", "arrow"} {
			at := func(sourceID, registrationID string) string {
				path := "/api/v1/data-connection/sources/" + sourceID + "/registrations/" + registrationID + "/query"
				if entry == "arrow" {
					path += "/arrow"
				}
				return path
			}
			registered := ids["public.empty"].String()

			// Unregistered id: 404 with an EMPTY body.
			resp := do(ownerToken, http.MethodPost, at(source.String(), uuid.NewString()), "{}", "")
			assert.Equal(t, http.StatusNotFound, resp.status, "%s unregistered: %q", entry, resp.body)
			assert.Empty(t, resp.body, "%s unregistered body", entry)

			// Unknown source: 404 as a JSON error (the source is resolved first).
			resp = do(ownerToken, http.MethodPost, at(uuid.NewString(), registered), "{}", "")
			assert.Equal(t, http.StatusNotFound, resp.status, "%s unknown source: %q", entry, resp.body)
			assert.JSONEq(t, `{"error":"connection not found"}`, string(resp.body))

			// Malformed route ids: 400.
			resp = do(ownerToken, http.MethodPost, at(source.String(), "not-a-uuid"), "{}", "")
			assert.Equal(t, http.StatusBadRequest, resp.status, "%s bad registration_id: %q", entry, resp.body)
			assert.JSONEq(t, `{"error":"invalid registration_id"}`, string(resp.body))
			resp = do(ownerToken, http.MethodPost, at("not-a-uuid", registered), "{}", "")
			assert.Equal(t, http.StatusBadRequest, resp.status, "%s bad source_id: %q", entry, resp.body)
			assert.JSONEq(t, `{"error":"invalid source_id"}`, string(resp.body))

			// No credentials: 401.
			resp = do("", http.MethodPost, at(source.String(), registered), "{}", "")
			assert.Equal(t, http.StatusUnauthorized, resp.status, "%s anonymous: %q", entry, resp.body)
			assert.JSONEq(t, `{"error":"authentication required"}`, string(resp.body))

			// Another personal tenant cannot see the source.
			resp = do(mint(uuid.New(), nil, nil, nil), http.MethodPost, at(source.String(), registered), "{}", "")
			assert.Equal(t, http.StatusNotFound, resp.status, "%s foreign tenant: %q", entry, resp.body)
			assert.JSONEq(t, `{"error":"connection not found"}`, string(resp.body))
		}

		// A same-organization member who is not the owner and holds neither
		// the admin role nor connections:write can see the source but not
		// query its registrations.
		org := uuid.New()
		orgSource, err := store.CreateConnection(ctx, &models.CreateConnectionRequest{
			Name: "vte-org", ConnectorType: "postgresql", Config: json.RawMessage(`{}`),
		}, repo.Tenant{OwnerID: owner, OrgID: &org})
		require.NoError(t, err, "create organization source")
		memberToken := mint(uuid.New(), &org, nil, nil)
		for _, entry := range []string{"json", "arrow"} {
			path := "/api/v1/data-connection/sources/" + orgSource.ID.String() + "/registrations/" + uuid.NewString() + "/query"
			if entry == "arrow" {
				path += "/arrow"
			}
			resp := do(memberToken, http.MethodPost, path, "{}", "")
			assert.Equal(t, http.StatusForbidden, resp.status, "%s organization member: %q", entry, resp.body)
			assert.JSONEq(t, `{"error":"forbidden"}`, string(resp.body))
		}
	})
}
