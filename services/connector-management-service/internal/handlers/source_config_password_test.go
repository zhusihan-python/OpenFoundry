package handlers_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/handlers"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/models"
)

// legacyPostgresConfig is the config of a PostgreSQL source created before the
// login was bound as a credential: its password is a setting of its config.
const legacyPostgresConfig = `{"database":"orders","host":"orders-db","password":"inline-secret","port":5432,"user":"orders_reader"}`

// callSourceHandler answers one request of the source's owner.
func callSourceHandler(handler http.HandlerFunc, owner uuid.UUID, method, target, body string, id *uuid.UUID) *httptest.ResponseRecorder {
	req := authedReq(method, target, body, owner)
	if id != nil {
		req = withRouteParam(req, "id", id.String())
	}
	rec := httptest.NewRecorder()
	handler(rec, req)
	return rec
}

// storedSourceConfig is the config a source holds in the store.
func storedSourceConfig(t *testing.T, store *fakeStore, id uuid.UUID) json.RawMessage {
	t.Helper()
	c, err := store.GetConnection(context.Background(), id)
	require.NoError(t, err)
	require.NotNil(t, c)
	return c.Config
}

// TestPostgresSourceWriteRefusesConfigPassword covers where the config of a
// PostgreSQL source is written: create and a config replacement refuse a
// password at the root of the config, whatever the key's case. The advanced
// JSON of the wizard lands at that root too. A refused request stores nothing
// and its answer carries no password. What is not a new password goes on as
// before: a config without one, a patch without a config on a source that
// holds one from earlier, and every other connector.
func TestPostgresSourceWriteRefusesConfigPassword(t *testing.T) {
	owner := uuid.New()
	store := newFakeStore(owner)
	legacy := store.connections[0].ID
	store.connections[0].Config = json.RawMessage(legacyPostgresConfig)
	h := &handlers.Handlers{Repo: store}

	// Create: a password sent as a setting, a root key that the advanced JSON
	// of the wizard adds to an inline catalog or to a table, and each spelling
	// of the key.
	for _, body := range []string{
		`{"name":"s3","connector_type":"s3","config":{"bucket":"orders","secret_key":"typed-secret"}}`,
		`{"name":"mysql","connector_type":"mysql","config":{"database":"sales","Password":"typed-secret"}}`,
		`{"name":"typed","connector_type":"postgresql","config":{"host":"orders-db","password":"typed-secret"}}`,
		`{"name":"other spelling","connector_type":"postgres","config":{"host":"orders-db","password":"typed-secret"}}`,
		`{"name":"mixed case","connector_type":"postgresql","config":{"host":"orders-db","Password":"typed-secret"}}`,
		`{"name":"upper case","connector_type":"postgresql","config":{"host":"orders-db","PASSWORD":"typed-secret"}}`,
		`{"name":"escaped","connector_type":"postgresql","config":{"host":"orders-db","pass\u0077ord":"typed-secret"}}`,
		`{"name":"empty","connector_type":"postgresql","config":{"password":""}}`,
		`{"name":"inline catalog","connector_type":"postgresql","config":{"tables":[{"selector":"public.orders","display_name":"Orders"}],"password":"typed-secret"}}`,
		`{"name":"table","connector_type":"postgresql","config":{"sync":{"postgres_table":{"schema":"sales","name":"orders"}},"password":"typed-secret"}}`,
	} {
		rec := callSourceHandler(h.CreateConnection, owner, http.MethodPost, "/connections", body, nil)
		require.Equal(t, http.StatusBadRequest, rec.Code, body)
		require.Contains(t, rec.Body.String(), "bind credentials separately", body)
		require.NotContains(t, rec.Body.String(), "typed-secret", body)
	}
	require.Len(t, store.connections, 1, "a refused create stores no source")

	// Config replacement on a source that holds a password from earlier: the
	// new one is refused and the stored one is left as it is.
	for _, body := range []string{
		`{"config":{"host":"orders-db","password":"rotated-secret"}}`,
		`{"config":{"host":"orders-db","Password":"rotated-secret"}}`,
		`{"name":"orders","config":{"host":"orders-db","PASSWORD":"rotated-secret"}}`,
	} {
		rec := callSourceHandler(h.UpdateConnection, owner, http.MethodPatch, "/connections/"+legacy.String(), body, &legacy)
		require.Equal(t, http.StatusBadRequest, rec.Code, body)
		require.Contains(t, rec.Body.String(), "bind credentials separately", body)
		require.NotContains(t, rec.Body.String(), "rotated-secret", body)
		require.JSONEq(t, legacyPostgresConfig, string(storedSourceConfig(t, store, legacy)), body)
	}

	// A patch without a config still goes through and leaves the stored config as it is.
	rec := callSourceHandler(h.UpdateConnection, owner, http.MethodPatch, "/connections/"+legacy.String(), `{"name":"renamed"}`, &legacy)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.JSONEq(t, legacyPostgresConfig, string(storedSourceConfig(t, store, legacy)))

	// A replacement without a password is stored as sent.
	rec = callSourceHandler(h.UpdateConnection, owner, http.MethodPatch, "/connections/"+legacy.String(), `{"config":{"host":"orders-db","user":"orders_reader"}}`, &legacy)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.JSONEq(t, `{"host":"orders-db","user":"orders_reader"}`, string(storedSourceConfig(t, store, legacy)))

	// A PostgreSQL config without a password is created and stored as sent.
	for _, config := range []string{
		`{"sync":{"postgres_table":{"schema":"sales","name":"orders"}}}`,
		`{"tables":[{"selector":"public.orders","display_name":"Orders"}]}`,
		`{"database":"orders","host":"orders-db","port":5432,"user":"orders_reader"}`,
	} {
		rec := callSourceHandler(h.CreateConnection, owner, http.MethodPost, "/connections", `{"name":"plain","connector_type":"postgresql","config":`+config+`}`, nil)
		require.Equal(t, http.StatusCreated, rec.Code, config)
		var created models.Connection
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
		require.JSONEq(t, config, string(created.Config), config)
		require.JSONEq(t, config, string(storedSourceConfig(t, store, created.ID)), config)
	}

	// Another connector keeps its config, password included.
	for _, connectorType := range []string{"kafka", "mssql"} {
		const config = `{"host":"orders-db","password":"kept-secret"}`
		rec := callSourceHandler(h.CreateConnection, owner, http.MethodPost, "/connections", `{"name":"other","connector_type":"`+connectorType+`","config":`+config+`}`, nil)
		require.Equal(t, http.StatusCreated, rec.Code, connectorType)
		var created models.Connection
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
		require.JSONEq(t, config, string(created.Config), connectorType)
		require.JSONEq(t, config, string(storedSourceConfig(t, store, created.ID)), connectorType)
	}
}

// TestUpdateAutoRegistrationAnswerLeavesOutPostgresConfigPassword covers the
// answer of the auto-registration update, which carries the source: for a
// PostgreSQL source that holds a plaintext password in its config the nested
// connection comes without it, while what is stored keeps the password — the
// answer is a view of the config, nothing is removed from it. The connection of
// another connector is answered as it is stored.
func TestUpdateAutoRegistrationAnswerLeavesOutPostgresConfigPassword(t *testing.T) {
	owner := uuid.New()
	store := newFakeStore(owner)
	store.connections = append(store.connections, models.Connection{ID: uuid.New(), Name: "events", ConnectorType: "kafka", Status: "connected", OwnerID: owner, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		Config: json.RawMessage(`{"bootstrap_servers":"broker:9092","password":"kafka-secret"}`)})
	pg, other := store.connections[0].ID, store.connections[1].ID
	store.connections[0].Config = json.RawMessage(legacyPostgresConfig)
	h := &handlers.Handlers{Repo: store}

	rec := callSourceHandler(h.UpdateAutoRegistration, owner, http.MethodPut, "/sources/"+pg.String()+"/registrations/auto", `{"enabled":true,"registration_mode":"zero_copy","auto_sync":true}`, &pg)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.NotContains(t, rec.Body.String(), "inline-secret")

	var answer struct {
		ConnectionID uuid.UUID         `json:"connection_id"`
		Settings     map[string]any    `json:"settings"`
		Connection   models.Connection `json:"connection"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
	require.Equal(t, pg, answer.ConnectionID)
	require.Equal(t, map[string]any{"enabled": true, "registration_mode": "zero_copy", "auto_sync": true}, answer.Settings)
	require.Equal(t, pg, answer.Connection.ID)
	require.JSONEq(t, `{"database":"orders","host":"orders-db","port":5432,"user":"orders_reader","auto_registration":{"auto_sync":true,"enabled":true,"registration_mode":"zero_copy"}}`, string(answer.Connection.Config))

	// What is stored keeps the password.
	require.JSONEq(t, `{"database":"orders","host":"orders-db","password":"inline-secret","port":5432,"user":"orders_reader","auto_registration":{"auto_sync":true,"enabled":true,"registration_mode":"zero_copy"}}`, string(storedSourceConfig(t, store, pg)))

	// Another connector: the connection is answered as it is stored.
	rec = callSourceHandler(h.UpdateAutoRegistration, owner, http.MethodPut, "/sources/"+other.String()+"/registrations/auto", `{"enabled":false}`, &other)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "kafka-secret")
}
