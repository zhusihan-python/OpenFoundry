package models

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestCheckPostgresConfigPassword covers the config of a PostgreSQL source a
// write refuses: one with a password at its root, whatever the key's case or
// value. Everything else passes, a password nested under another key included.
// The refused configs are exactly the ones SourceConfigView has to change, so
// an answer never has to hide a key that was written after it.
func TestCheckPostgresConfigPassword(t *testing.T) {
	refused := []string{
		`{"password":"inline-secret","host":"orders-db"}`,
		`{"Password":"inline-secret","host":"orders-db"}`,
		`{"PASSWORD":"inline-secret","host":"orders-db"}`,
		`{"pass\u0077ord":"inline-secret","host":"orders-db"}`,
		`{"host":"orders-db","password":""}`,
		`{"host":"orders-db","password":null}`,
	}
	accepted := []string{
		`{}`,
		`{"database":"orders","host":"orders-db","port":5432,"user":"orders_reader"}`,
		`{"passphrase":"not-a-password"}`,
		`{"auto_register":{"password":"nested"}}`,
		`{"tables":[{"selector":"public.orders","display_name":"Orders"}]}`,
		`{"sync":{"postgres_table":{"schema":"sales","name":"orders"}}}`,
		`null`,
		`[]`,
		``,
	}

	for _, raw := range refused {
		err := CheckPostgresConfigPassword(json.RawMessage(raw))
		require.ErrorIs(t, err, ErrPostgresConfigPassword, raw)
		require.NotContains(t, err.Error(), "inline-secret", raw)
	}
	for _, raw := range accepted {
		require.NoError(t, CheckPostgresConfigPassword(json.RawMessage(raw)), raw)
	}

	// The refusal and the view read the same key.
	for _, raw := range slices.Concat(refused, accepted) {
		hidden := string(SourceConfigView("postgresql", json.RawMessage(raw))) != raw
		require.Equal(t, hidden, CheckPostgresConfigPassword(json.RawMessage(raw)) != nil, raw)
	}
}
