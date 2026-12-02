package models

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

type SnapshotTable struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
}

// ParsePostgresSnapshotSource opts in only configurations that set sync.postgres_table.
func ParsePostgresSnapshotSource(raw json.RawMessage) (*SnapshotTable, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if _, err := ParseSyncAdmissionPolicy(raw); err != nil {
		return nil, err
	}
	var probe struct {
		Sync struct {
			Table json.RawMessage `json:"postgres_table"`
		} `json:"sync"`
	}
	if json.Unmarshal(raw, &probe) != nil || len(probe.Sync.Table) == 0 {
		return nil, nil
	}
	var cfg struct {
		Sync struct {
			Table     SnapshotTable   `json:"postgres_table"`
			Admission json.RawMessage `json:"admission"`
		} `json:"sync"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, errors.New("PostgreSQL snapshot accepts only sync.postgres_table and sync.admission; bind credentials separately")
	}
	table := cfg.Sync.Table
	for _, name := range []string{table.Schema, table.Name} {
		if strings.TrimSpace(name) == "" || len(name) > 63 || !utf8.ValidString(name) || strings.ContainsRune(name, 0) {
			return nil, errors.New("PostgreSQL snapshot requires valid schema and table identifiers of at most 63 bytes")
		}
	}
	return &table, nil
}

// SourceConfigView is the config of a source as an HTTP answer carries it.
// A PostgreSQL or MySQL source may hold a plaintext password at the root of its
// config: wizards and API clients wrote one there before the login was bound
// as the source's credential, which is the only login a table read uses. The
// view leaves that key out, whatever its case, and changes nothing else. The
// stored config is never touched, so an existing source keeps working as it
// did.
func SourceConfigView(connectorType string, config json.RawMessage) json.RawMessage {
	key := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(connectorType), "-", "_"))
	if key != "postgresql" && key != "postgres" && key != "mysql" {
		return config
	}
	if len(config) == 0 {
		return config
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(config, &root) != nil {
		return config
	}
	before := len(root)
	for name := range root {
		if strings.EqualFold(name, "password") {
			delete(root, name)
		}
	}
	if len(root) == before {
		return config
	}
	view, err := json.Marshal(root)
	if err != nil {
		return config
	}
	return view
}

// ErrPostgresConfigPassword refuses a config that carries a password at its root.
var ErrPostgresConfigPassword = errors.New("PostgreSQL config must not carry a password; bind credentials separately")

// CheckPostgresConfigPassword refuses the config of a PostgreSQL source when
// it carries a password at its root, whatever the key's case. The login of a
// source is its credential and never a setting of its config, where it would
// be stored in plaintext. It is the key SourceConfigView leaves out of an
// answer, so that view only ever hides what a source created earlier holds.
// Only the root is read: a config that is not a JSON object has no root key.
func CheckPostgresConfigPassword(config json.RawMessage) error {
	if HasConfigPassword(config) {
		return ErrPostgresConfigPassword
	}
	return nil
}

// HasConfigPassword checks the root login field also hidden by SourceConfigView.
func HasConfigPassword(config json.RawMessage) bool {
	var root map[string]json.RawMessage
	if json.Unmarshal(config, &root) != nil {
		return false
	}
	for name := range root {
		if strings.EqualFold(name, "password") {
			return true
		}
	}
	return false
}

// ParseMySQLSnapshotSource opts in only configurations that set sync.mysql_table.
func ParseMySQLSnapshotSource(raw json.RawMessage) (*SnapshotTable, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if _, err := ParseSyncAdmissionPolicy(raw); err != nil {
		return nil, err
	}
	var probe struct {
		Sync struct {
			Table json.RawMessage `json:"mysql_table"`
		} `json:"sync"`
	}
	if json.Unmarshal(raw, &probe) != nil || len(probe.Sync.Table) == 0 {
		return nil, nil
	}
	// The admission gate reads exact JSON keys. Reject alternate spellings and
	// unknown nested settings before storing the original source config.
	var root map[string]json.RawMessage
	var sync map[string]json.RawMessage
	if json.Unmarshal(raw, &root) != nil || len(root) != 1 || json.Unmarshal(root["sync"], &sync) != nil || sync["mysql_table"] == nil {
		return nil, errors.New("expected sync.mysql_table")
	}
	for key := range sync {
		if key != "mysql_table" && key != "admission" {
			return nil, errors.New("unexpected MySQL snapshot setting")
		}
	}
	if admission, ok := sync["admission"]; ok {
		var policy SyncAdmissionPolicy
		decoder := json.NewDecoder(bytes.NewReader(admission))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&policy); err != nil {
			return nil, errors.New("invalid MySQL snapshot admission setting")
		}
	}
	var table SnapshotTable
	decoder := json.NewDecoder(bytes.NewReader(sync["mysql_table"]))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&table); err != nil {
		return nil, errors.New("invalid MySQL snapshot table")
	}
	for _, name := range []string{table.Schema, table.Name} {
		if strings.TrimSpace(name) == "" || utf8.RuneCountInString(name) > 64 || strings.ContainsRune(name, 0) {
			return nil, errors.New("invalid MySQL table identifier")
		}
	}
	return &table, nil
}
