package handlers_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	authmw "github.com/openfoundry/openfoundry-go/libs/auth-middleware"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/domain"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/handlers"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/models"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/repo"
)

// WP1.7 — a PostgreSQL source configured with sync.postgres_table is read by
// the JSON registration query, and by that entry point alone. These tests
// drive the handlers with the fake store and a stand-in source database that
// only counts TCP connections, so they prove which entry point contacts the
// source, what stops it, and what the refusals say. The rows themselves are
// proven against a real PostgreSQL by the integration suite and the recorded
// acceptance run.

const (
	pgqTableConfig = `{"sync":{"postgres_table":{"schema":"sales","name":"orders"}}}`
	pgqLogin       = `{"username":"orders_reader","password":"fixture-secret"}`
	pgqArrowAccept = "application/vnd.apache.arrow.stream"

	pgqNoInlineMessage   = "registration query has no readable inline data"
	pgqNotTableMessage   = "registration selector does not name the configured PostgreSQL table"
	pgqEndpointUnusable  = "table query endpoint is not configured or not allowed by egress policy"
	pgqCredentialMissing = "table source password credential unavailable"
	pgqConnectionFailed  = "PostgreSQL source connection failed"
)

// acceptCounter stands in for the source database: it counts the connections
// the service opens and closes each one, so no PostgreSQL handshake completes.
type acceptCounter struct {
	net.Listener
	accepted atomic.Int32
}

func newAcceptCounter(t *testing.T) *acceptCounter {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	c := &acceptCounter{Listener: ln}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			c.accepted.Add(1)
			_ = conn.Close()
		}
	}()
	return c
}

// countingCredentialStore counts how often the service resolves a source
// credential.
type countingCredentialStore struct {
	*fakeStore
	lookups atomic.Int32
}

func (s *countingCredentialStore) GetSourceCredentialCiphertext(ctx context.Context, sourceID uuid.UUID, t repo.Tenant, kind string) ([]byte, error) {
	s.lookups.Add(1)
	return s.fakeStore.GetSourceCredentialCiphertext(ctx, sourceID, t, kind)
}

type pgqAnswer struct {
	status int
	body   string
}

func TestRegistrationPostgresTableIsReadByJSONOnly(t *testing.T) {
	owner, org := uuid.New(), uuid.New()
	inner := newFakeStore(owner)
	store := &countingCredentialStore{fakeStore: inner}
	source := inner.connections[0].ID
	inner.connections[0].Name = "orders"
	inner.connections[0].OrgID = &org
	inner.connections[0].Config = json.RawMessage(pgqTableConfig)
	key := sha256.Sum256([]byte("wp1-7-test-key"))
	blob, err := domain.EncryptCredential(key, []byte(pgqLogin))
	require.NoError(t, err)
	inner.credentials[source] = map[string][]byte{"password": blob}
	sourceDB := newAcceptCounter(t)
	port := strconv.Itoa(sourceDB.Addr().(*net.TCPAddr).Port)
	h := &handlers.Handlers{Repo: store, Config: handlers.RuntimeConfig{
		PostgresSyncEndpoint:      "postgresql://127.0.0.1:" + port + "/orders",
		AllowedEgressHosts:        []string{"127.0.0.1"},
		AllowPrivateNetworkEgress: true,
		CredentialKey:             key,
	}}
	ownerClaims := &authmw.Claims{Sub: owner, OrgID: &org, Permissions: []string{"connections:write"}}
	memberClaims := &authmw.Claims{Sub: uuid.New(), OrgID: &org, Permissions: []string{"dataset:read"}}
	newReq := func(claims *authmw.Claims, body string) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/query", strings.NewReader(body))
		return req.WithContext(authmw.ContextWithClaims(context.Background(), claims))
	}
	// Bulk registration accepts every selector; the query is where they differ.
	ids := map[string]uuid.UUID{}
	for _, selector := range []string{"sales.orders", "orders", "sales.order_history", "public.orders", "SALES.ORDERS", "orders; DROP TABLE sales.orders"} {
		bulk := `{"registrations":[{"selector":"` + selector + `","registration_mode":"sync"}]}`
		rec := httptest.NewRecorder()
		h.BulkRegister(rec, withRouteParam(newReq(ownerClaims, bulk), "id", source.String()))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var out struct {
			Created []models.ConnectionRegistration `json:"created"`
			Errors  []any                           `json:"errors"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out), rec.Body.String())
		require.Empty(t, out.Errors, rec.Body.String())
		require.Len(t, out.Created, 1, rec.Body.String())
		ids[selector] = out.Created[0].ID
	}

	jsonEntry, arrowEntry := h.QueryRegistration, h.QueryRegistrationArrow
	post := func(entry http.HandlerFunc, claims *authmw.Claims, selector, queryBody, accept string) pgqAnswer {
		req := withRouteParam(withRouteParam(newReq(claims, queryBody), "source_id", source.String()), "registration_id", ids[selector].String())
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		rec := httptest.NewRecorder()
		entry(rec, req)
		return pgqAnswer{status: rec.Code, body: rec.Body.String()}
	}
	var refused []string
	refusal := func(a pgqAnswer, status int, message string) {
		t.Helper()
		require.Equal(t, status, a.status, a.body)
		require.Equal(t, "{\"error\":\""+message+"\"}\n", a.body)
		refused = append(refused, a.body)
	}

	// Both designations of the table reach the source: one credential
	// resolution and one connection each. The stand-in failing the handshake
	// is an upstream failure, not a refusal.
	for _, selector := range []string{"sales.orders", "orders"} {
		refusal(post(jsonEntry, ownerClaims, selector, `{"limit":10}`, ""), http.StatusBadGateway, pgqConnectionFailed)
	}
	require.EqualValues(t, 2, store.lookups.Load())
	require.EqualValues(t, 2, sourceDB.accepted.Load())

	// Any other selector is refused before the endpoint, the credential or
	// the source is touched.
	for _, selector := range []string{"sales.order_history", "public.orders", "SALES.ORDERS", "orders; DROP TABLE sales.orders"} {
		refusal(post(jsonEntry, ownerClaims, selector, `{"limit":10}`, ""), http.StatusNotImplemented, pgqNotTableMessage)
	}
	// A caller inside the tenant without the management grant is refused on
	// both entry points, as on every other source surface.
	for _, entry := range []http.HandlerFunc{jsonEntry, arrowEntry} {
		refusal(post(entry, memberClaims, "sales.orders", `{"limit":10}`, ""), http.StatusForbidden, "forbidden")
	}
	require.EqualValues(t, 2, store.lookups.Load())
	require.EqualValues(t, 2, sourceDB.accepted.Load())

	// The Arrow IPC entry point reads inline rows only: the configured table
	// is not consulted for it, whichever way the selector is spelled.
	for _, selector := range []string{"sales.orders", "orders", "sales.order_history"} {
		refusal(post(arrowEntry, ownerClaims, selector, `{"limit":10}`, pgqArrowAccept), http.StatusNotImplemented, pgqNoInlineMessage)
	}
	refusal(post(arrowEntry, ownerClaims, "sales.orders", `{"limit":10}`, ""), http.StatusNotImplemented, pgqNoInlineMessage)
	require.EqualValues(t, 2, store.lookups.Load())
	require.EqualValues(t, 2, sourceDB.accepted.Load())
	// An explicit Accept: application/json on that route is the JSON query.
	refusal(post(arrowEntry, ownerClaims, "sales.orders", `{"limit":10}`, "application/json"), http.StatusBadGateway, pgqConnectionFailed)
	require.EqualValues(t, 3, store.lookups.Load())
	require.EqualValues(t, 3, sourceDB.accepted.Load())

	// A missing credential stops the read before the source, and so does an
	// endpoint the egress policy does not allow or none at all; neither is
	// named in the answer.
	delete(inner.credentials, source)
	refusal(post(jsonEntry, ownerClaims, "sales.orders", `{"limit":10}`, ""), http.StatusBadGateway, pgqCredentialMissing)
	inner.credentials[source] = map[string][]byte{"password": blob}
	h.Config.AllowedEgressHosts = []string{"elsewhere"}
	refusal(post(jsonEntry, ownerClaims, "sales.orders", `{"limit":10}`, ""), http.StatusBadGateway, pgqEndpointUnusable)
	h.Config.PostgresSyncEndpoint = ""
	refusal(post(jsonEntry, ownerClaims, "sales.orders", `{"limit":10}`, ""), http.StatusBadGateway, pgqEndpointUnusable)
	require.EqualValues(t, 4, store.lookups.Load())
	require.EqualValues(t, 3, sourceDB.accepted.Load())

	// No refusal repeats the source address, the login, or the validator's
	// wording, which names the host.
	for _, body := range refused {
		for _, secret := range []string{"127.0.0.1", ":" + port, "orders_reader", "fixture-secret", "elsewhere"} {
			require.NotContains(t, body, secret)
		}
	}
}

// TestRegistrationQueryKeepsTableSourcesWithInlineRowsInline pins the order
// of the two readers: a PostgreSQL source that carries inline rows for the
// selector answers from them on both entry points, and the source table is
// never read for it.
func TestRegistrationQueryKeepsTableSourcesWithInlineRowsInline(t *testing.T) {
	owner := uuid.New()
	store := newFakeStore(owner)
	source := store.connections[0].ID
	store.connections[0].Config = json.RawMessage(`{"tables":[{"selector":"sales.orders","rows":[{"order_id":"0007","amount_cents":1742}]}]}`)
	store.credentials[source] = map[string][]byte{"password": []byte("not a ciphertext")}
	sourceDB := newAcceptCounter(t)
	h := &handlers.Handlers{Repo: store, Config: handlers.RuntimeConfig{
		PostgresSyncEndpoint:      "postgresql://127.0.0.1:" + strconv.Itoa(sourceDB.Addr().(*net.TCPAddr).Port) + "/orders",
		AllowedEgressHosts:        []string{"127.0.0.1"},
		AllowPrivateNetworkEgress: true,
	}}
	bulk := `{"registrations":[{"selector":"sales.orders","registration_mode":"sync"}]}`
	rec := httptest.NewRecorder()
	h.BulkRegister(rec, withRouteParam(authedReq(http.MethodPost, "/bulk", bulk, owner), "id", source.String()))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var ids struct {
		Created []models.ConnectionRegistration
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &ids), rec.Body.String())
	require.Len(t, ids.Created, 1, rec.Body.String())

	query := func(entry http.HandlerFunc, accept string) *httptest.ResponseRecorder {
		req := withRouteParam(withRouteParam(authedReq(http.MethodPost, "/query", `{"limit":10}`, owner), "source_id", source.String()), "registration_id", ids.Created[0].ID.String())
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		out := httptest.NewRecorder()
		entry(out, req)
		return out
	}
	out := query(h.QueryRegistration, "")
	require.Equal(t, http.StatusOK, out.Code, out.Body.String())
	var wire vteWire
	require.NoError(t, json.Unmarshal(out.Body.Bytes(), &wire), out.Body.String())
	require.Equal(t, []string{"amount_cents", "order_id"}, wire.Columns)
	require.Equal(t, 1, wire.RowCount)

	arrow := query(h.QueryRegistrationArrow, pgqArrowAccept)
	require.Equal(t, http.StatusOK, arrow.Code, arrow.Body.String())
	fields, rows := vteDecodeArrowRows(t, arrow.Body.Bytes())
	require.Equal(t, []string{"amount_cents", "order_id"}, fields)
	require.Equal(t, [][]*string{{ptr("1742"), ptr("0007")}}, rows)
	require.Zero(t, sourceDB.accepted.Load())
}

// TestRegistrationQueryLeavesOtherSourcesInlineOnly pins the scope: a table
// source of another connector, and a PostgreSQL source without a configured
// table, keep the inline-only answer.
func TestRegistrationQueryLeavesOtherSourcesInlineOnly(t *testing.T) {
	for _, tc := range []struct{ name, connector, config string }{
		{"mysql table", "mysql", `{"sync":{"mysql_table":{"schema":"sales","name":"orders"}}}`},
		{"postgresql without a configured table", "postgresql", `{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := uuid.New()
			store := newFakeStore(owner)
			source := store.connections[0].ID
			store.connections[0].ConnectorType = tc.connector
			store.connections[0].Config = json.RawMessage(tc.config)
			store.credentials[source] = map[string][]byte{"password": []byte("not a ciphertext")}
			sourceDB := newAcceptCounter(t)
			h := &handlers.Handlers{Repo: store, Config: handlers.RuntimeConfig{
				PostgresSyncEndpoint:      "postgresql://127.0.0.1:" + strconv.Itoa(sourceDB.Addr().(*net.TCPAddr).Port) + "/orders",
				AllowedEgressHosts:        []string{"127.0.0.1"},
				AllowPrivateNetworkEgress: true,
			}}
			bulk := `{"registrations":[{"selector":"sales.orders","registration_mode":"sync"}]}`
			rec := httptest.NewRecorder()
			h.BulkRegister(rec, withRouteParam(authedReq(http.MethodPost, "/bulk", bulk, owner), "id", source.String()))
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			var out struct {
				Created []models.ConnectionRegistration
			}
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out), rec.Body.String())
			require.Len(t, out.Created, 1, rec.Body.String())
			for _, entry := range []http.HandlerFunc{h.QueryRegistration, h.QueryRegistrationArrow} {
				req := withRouteParam(withRouteParam(authedReq(http.MethodPost, "/query", `{"limit":10}`, owner), "source_id", source.String()), "registration_id", out.Created[0].ID.String())
				answer := httptest.NewRecorder()
				entry(answer, req)
				require.Equal(t, http.StatusNotImplemented, answer.Code, answer.Body.String())
				require.Equal(t, "{\"error\":\""+pgqNoInlineMessage+"\"}\n", answer.Body.String())
			}
			require.Zero(t, sourceDB.accepted.Load())
		})
	}
}

func ptr(s string) *string { return &s }
