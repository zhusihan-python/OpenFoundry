package models

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPostgresSnapshotSourceOptIn(t *testing.T) {
	source, err := ParsePostgresSnapshotSource([]byte(`{"sync":{"postgres_table":{"schema":"Sales","name":"Daily Orders"}}}`))
	require.NoError(t, err)
	require.Equal(t, &SnapshotTable{Schema: "Sales", Name: "Daily Orders"}, source)
	for _, raw := range []string{`{"sync":{"postgres_table":null}}`, `{"password":"inline","sync":{"postgres_table":{"schema":"sales","name":"orders"}}}`, `{"sync":{"postgres_table":{"schema":"public","name":"orders"},"query":"unused"}}`} {
		_, err := ParsePostgresSnapshotSource([]byte(raw))
		require.Error(t, err)
	}
	legacy, err := ParsePostgresSnapshotSource([]byte(`{"host":"legacy","tables":[]}`))
	require.NoError(t, err)
	require.Nil(t, legacy)
}

// TestSourceConfigViewLeavesOutPostgresPassword covers the config an HTTP
// answer carries: a PostgreSQL source loses the root password and nothing
// else, in every spelling the service reads the connector by; anything else
// is returned as it is stored.
func TestSourceConfigViewLeavesOutPostgresPassword(t *testing.T) {
	const stored = `{"database":"orders","host":"orders-db","password":"inline-secret","port":5432,"user":"orders_reader"}`
	const view = `{"database":"orders","host":"orders-db","port":5432,"user":"orders_reader"}`
	for _, connectorType := range []string{"postgresql", "postgres", "PostgreSQL", " postgresql ", "POSTGRES", " MySQL "} {
		require.JSONEq(t, view, string(SourceConfigView(connectorType, json.RawMessage(stored))), connectorType)
	}

	// The stored config is left as it was.
	config := json.RawMessage(stored)
	_ = SourceConfigView("postgresql", config)
	require.Equal(t, stored, string(config))

	// Only the root key is a login of the source, whatever its case or spelling.
	nested := json.RawMessage(`{"auto_register":{"password":"kept"},"password":"inline-secret"}`)
	require.JSONEq(t, `{"auto_register":{"password":"kept"}}`, string(SourceConfigView("postgresql", nested)))
	for _, raw := range []string{
		`{"password":"","host":"orders-db"}`,
		`{"Password":"inline-secret","host":"orders-db"}`,
		`{"PASSWORD":"inline-secret","host":"orders-db"}`,
		`{"pass\u0077ord":"inline-secret","host":"orders-db"}`,
	} {
		require.JSONEq(t, `{"host":"orders-db"}`, string(SourceConfigView("postgresql", json.RawMessage(raw))), raw)
	}

	// Another connector keeps its config, password or not: a type the service does not read as
	// PostgreSQL (postgre_sql is what connectorTypeKey makes of "postgre-sql") is another connector.
	for _, connectorType := range []string{"kafka", "mssql", "snowflake", "postgresqlx", "postgre_sql", "pg", ""} {
		for _, raw := range []string{stored, `{"Password":"kept"}`} {
			require.Equal(t, raw, string(SourceConfigView(connectorType, json.RawMessage(raw))), connectorType)
		}
	}

	// A PostgreSQL config that holds no root password is returned byte for byte.
	for _, raw := range []string{`{"host":"orders-db"}`, `{}`, `null`, ``, `[]`, `"text"`, `{"sync":{"postgres_table":{"schema":"sales","name":"orders"}}}`, `not json`, `{"passphrase":"not-a-password"}`} {
		require.Equal(t, raw, string(SourceConfigView("postgresql", json.RawMessage(raw))), raw)
	}
}

func TestMySQLSnapshotSourceOptIn(t *testing.T) {
	source, err := ParseMySQLSnapshotSource([]byte(`{"sync":{"mysql_table":{"schema":"sales","name":"订单"}}}`))
	require.NoError(t, err)
	require.Equal(t, &SnapshotTable{Schema: "sales", Name: "订单"}, source)
	for _, raw := range []string{
		`{"sync":{"mysql_table":{"schema":"sales","name":"orders"},"admission":{"password":"inline"}}}`,
		`{"Sync":{"mysql_table":{"schema":"sales","name":"orders"},"admission":{"max_inflight_runs":1}}}`,
		`{"sync":{"mysql_table":{"schema":"sales","name":"orders"},"Admission":{"max_inflight_runs":1}}}`,
		`{"sync":{"mysql_table":null}}`, `{"password":"inline","sync":{"mysql_table":{"schema":"sales","name":"orders"}}}`, `{"sync":{"mysql_table":{"schema":"sales","name":"orders"},"query":"unused"}}`} {
		_, err := ParseMySQLSnapshotSource([]byte(raw))
		require.Error(t, err)
	}
	legacy, err := ParseMySQLSnapshotSource([]byte(`{"host":"legacy"}`))
	require.NoError(t, err)
	require.Nil(t, legacy)
}
