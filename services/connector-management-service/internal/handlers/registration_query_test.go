package handlers_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/handlers"
	"github.com/openfoundry/openfoundry-go/services/connector-management-service/internal/models"
)

// DI-02 item 1 — the registration query contract on both entry points (JSON
// and Arrow IPC). vteAssertQueryContract is shared with the integration-tagged
// real-HTTP + PostgreSQL proof (registration_query_http_pg_test.go); this file
// drives it through the handlers with the fake store so the matrix runs
// without Docker. Three cases must stay distinct: an explicitly empty table is
// a successful zero-row answer, an unregistered id is 404, and a registration
// whose source config carries no readable inline rows is 501 — never
// fabricated selector/row_number rows.

// vteNoInlineMessage is the stable explanation carried by the 501.
const vteNoInlineMessage = "registration query has no readable inline data"

const vteArrowContentType = "application/vnd.apache.arrow.stream"

// vteBigRows exceeds the 500-row clamp.
const vteBigRows = 600

// vteOrderRows is the sample_rows payload of public.orders as decoding JSON
// numbers yields them. The rows are deliberately sparse: the first lacks
// customer, the first two lack note.
var vteOrderRows = []map[string]any{
	{"id": float64(1), "amount": 10.5},
	{"id": float64(2), "customer": "bob", "amount": float64(20)},
	{"id": float64(3), "customer": "cy", "amount": float64(30), "note": "third"},
}

// vteColumns pins the inferred column order for a prefix of vteOrderRows
// (index = rows kept - 1): the ascending union of the keys of the rows the
// limit kept. A column that first appears in a later row takes its sorted
// place; rows the limit cut off contribute no column.
var vteColumns = [][]string{
	{"amount", "id"},
	{"amount", "customer", "id"},
	{"amount", "customer", "id", "note"},
}

// vteSelectors are registered in this order; vteAssertQueryContract looks
// registrations up by selector. public.missing is deliberately absent from
// vteQueryConfig: bulk registration accepts it, so its rows can never be
// read from the source config.
var vteSelectors = []string{
	"public.orders", "public.empty", "public.no_rows", "public.bad_rows", "public.null_rows", "public.big", "public.missing",
	"public.empty_declared", "public.empty_columns_empty", "public.empty_columns_item_not_object",
	"public.empty_columns_no_name", "public.empty_columns_blank_name", "public.empty_columns_duplicate",
	"public.empty_columns_not_array", "public.empty_columns_null", "public.picked_rows_first",
	"public.picked_with_rows_only", "public.picked_cross_collection", "public.declared_nonempty",
	"public.no_rows_declared",
}

// vteFallbackColumns is the fixed pair an explicitly empty table answers
// when its config entry declares no usable columns.
var vteFallbackColumns = []string{"selector", "row_number"}

// vteQueryConfig is the source config behind the matrix: a populated table,
// an explicitly empty one, a table past the row clamp, three entries that
// carry no readable rows (no rows key, a non-array rows value, and a null
// one), and the column-definition cases for explicitly empty tables.
func vteQueryConfig() json.RawMessage {
	var sb strings.Builder
	sb.WriteString(`{"tables":[
{"selector":"public.orders","sample_rows":[{"id":1,"amount":10.5},{"id":2,"customer":"bob","amount":20},{"id":3,"customer":"cy","amount":30,"note":"third"}]},
{"selector":"public.empty","sample_rows":[]},
{"selector":"public.no_rows"},
{"selector":"public.bad_rows","sample_rows":{"not":"an array"}},
{"selector":"public.null_rows","sample_rows":null},
{"selector":"public.empty_declared","sample_rows":[],"columns":[{"name":"zeta","type":"long"},{"name":"alpha","type":"utf8"},{"name":" mid ","type":"utf8"}]},
{"selector":"public.empty_columns_empty","sample_rows":[],"columns":[]},
{"selector":"public.empty_columns_item_not_object","sample_rows":[],"columns":["alpha"]},
{"selector":"public.empty_columns_no_name","sample_rows":[],"columns":[{"type":"utf8"}]},
{"selector":"public.empty_columns_blank_name","sample_rows":[],"columns":[{"name":"  ","type":"utf8"}]},
{"selector":"public.empty_columns_duplicate","sample_rows":[],"columns":[{"name":"alpha"},{"name":"beta"},{"name":"alpha"}]},
{"selector":"public.empty_columns_not_array","sample_rows":[],"columns":{"name":"alpha"}},
{"selector":"public.empty_columns_null","sample_rows":[],"columns":null},
{"selector":"public.picked_rows_first","sample_rows":[],"columns":[{"name":"first"}]},
{"selector":"public.picked_rows_first","sample_rows":[],"columns":[{"name":"second"}]},
{"selector":"public.picked_with_rows_only","columns":[{"name":"declared_without_rows"}]},
{"selector":"public.picked_with_rows_only","sample_rows":[],"columns":[{"name":"with_rows"}]},
{"selector":"public.declared_nonempty","sample_rows":[{"b":2,"a":1}],"columns":[{"name":"zzz"}]},
{"selector":"public.no_rows_declared","columns":[{"name":"never_read"}]},
{"selector":"public.picked_cross_collection","columns":[{"name":"from_tables"}]},
{"selector":"public.big","sample_rows":[`)
	for i := 0; i < vteBigRows; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `{"n":%d}`, i)
	}
	sb.WriteString(`]}],
"datasets":[{"selector":"public.picked_cross_collection","sample_rows":[],"columns":[{"name":"from_datasets"}]}]}`)
	return json.RawMessage(sb.String())
}

// vtePoster issues one registration query on entry ("json" or "arrow") and
// returns the status, Content-Type and body.
type vtePoster func(entry, registrationID, body, accept string) (status int, contentType string, raw []byte)

type vteWire struct {
	Columns  []string         `json:"columns"`
	RowCount int              `json:"row_count"`
	Rows     []map[string]any `json:"rows"`
}

// vteDecodeArrowRows decodes an Arrow IPC stream into its schema field order
// and the string form of every cell, row by row. The handlers encode every
// column as nullable Utf8; a cell is nil where the row has no such value.
func vteDecodeArrowRows(t *testing.T, frame []byte) ([]string, [][]*string) {
	t.Helper()
	rdr, err := ipc.NewReader(bytes.NewReader(frame), ipc.WithAllocator(memory.NewGoAllocator()))
	require.NoError(t, err, "open arrow ipc stream")
	defer rdr.Release()
	fields := []string{}
	for _, field := range rdr.Schema().Fields() {
		fields = append(fields, field.Name)
	}
	rows := [][]*string{}
	for rdr.Next() {
		rec := rdr.RecordBatch()
		for i := 0; i < int(rec.NumRows()); i++ {
			row := make([]*string, 0, len(fields))
			for c, field := range rec.Schema().Fields() {
				col, ok := rec.Column(c).(*array.String)
				require.True(t, ok, "column %s is Utf8", field.Name)
				if col.IsNull(i) {
					row = append(row, nil)
					continue
				}
				value := col.Value(i)
				row = append(row, &value)
			}
			rows = append(rows, row)
		}
	}
	require.NoError(t, rdr.Err(), "arrow ipc stream")
	return fields, rows
}

// vteDecodeArrow keys the non-null cells of an Arrow IPC stream by column
// name, plus the row count. Field order is asserted through
// vteDecodeArrowRows.
func vteDecodeArrow(t *testing.T, frame []byte) (map[string][]string, int) {
	t.Helper()
	fields, rows := vteDecodeArrowRows(t, frame)
	cells := map[string][]string{}
	for _, name := range fields {
		cells[name] = []string{}
	}
	for _, row := range rows {
		for c, name := range fields {
			if row[c] != nil {
				cells[name] = append(cells[name], *row[c])
			}
		}
	}
	return cells, len(rows)
}

// vteBodyText shows an answer in a failure message: JSON as text, an Arrow
// IPC stream by its length only, since it is binary.
func vteBodyText(entry string, body []byte) string {
	if entry == "arrow" {
		return fmt.Sprintf("<arrow ipc stream, %d bytes>", len(body))
	}
	return string(body)
}

// vteColumnsOf reads the column order off a JSON answer or an Arrow schema.
func vteColumnsOf(t *testing.T, entry string, body []byte) []string {
	t.Helper()
	if entry == "arrow" {
		fields, _ := vteDecodeArrowRows(t, body)
		return fields
	}
	var got vteWire
	require.NoError(t, json.Unmarshal(body, &got), string(body))
	return got.Columns
}

// vteReadStable reads the same registration with the same limit repeatedly on
// one entry point and requires every answer to carry the pinned column order,
// the expected row count and the given rows: JSON answers the raw sparse
// rows, the Arrow stream the same values row by row with a null where a row
// lacks the column.
func vteReadStable(t *testing.T, post vtePoster, entry, registrationID, query string, columns []string, want []map[string]any, reads int) {
	t.Helper()
	for read := 1; read <= reads; read++ {
		status, _, body := post(entry, registrationID, query, "")
		require.Equal(t, http.StatusOK, status, "read %d: %s", read, vteBodyText(entry, body))
		if entry == "json" {
			var got vteWire
			require.NoError(t, json.Unmarshal(body, &got), string(body))
			assert.Equal(t, columns, got.Columns, "read %d: column order", read)
			assert.Equal(t, len(want), got.RowCount, "read %d: row_count", read)
			assert.Equal(t, want, got.Rows, "read %d: raw sparse rows", read)
			continue
		}
		fields, rows := vteDecodeArrowRows(t, body)
		assert.Equal(t, columns, fields, "read %d: schema field order", read)
		assert.Equal(t, len(want), len(rows), "read %d: decoded row count", read)
		expected := make([][]*string, 0, len(want))
		for _, row := range want {
			cells := make([]*string, 0, len(columns))
			for _, column := range columns {
				if value, ok := row[column]; ok {
					// Every column is Utf8, so numbers arrive in their fmt.Sprint form.
					text := fmt.Sprint(value)
					cells = append(cells, &text)
					continue
				}
				cells = append(cells, nil)
			}
			expected = append(expected, cells)
		}
		assert.Equal(t, expected, rows, "read %d: row by row values, null where a row lacks the column", read)
	}
}

// vteAssertQueryContract checks the registration query contract through post.
// ids maps each vteSelectors entry to its registered registration ID.
func vteAssertQueryContract(t *testing.T, post vtePoster, ids map[string]uuid.UUID) {
	t.Helper()

	// rowCount decodes a JSON or Arrow answer and cross-checks its row count.
	rowCount := func(t *testing.T, entry string, body []byte) int {
		t.Helper()
		if entry == "arrow" {
			_, n := vteDecodeArrow(t, body)
			return n
		}
		var got vteWire
		require.NoError(t, json.Unmarshal(body, &got), string(body))
		require.Equal(t, got.RowCount, len(got.Rows), "row_count must agree with rows: %s", body)
		return got.RowCount
	}

	for _, entry := range []string{"json", "arrow"} {
		t.Run("explicit empty table answers zero rows/"+entry, func(t *testing.T) {
			status, contentType, body := post(entry, ids["public.empty"].String(), "{}", "")
			require.Equal(t, http.StatusOK, status, vteBodyText(entry, body))
			if entry == "arrow" {
				assert.Equal(t, vteArrowContentType, contentType)
			} else {
				assert.Contains(t, contentType, "application/json")
				// An empty array, not null.
				assert.Contains(t, string(body), `"rows":[]`)
			}
			n := rowCount(t, entry, body)
			assert.Equal(t, 0, n)
			// The empty-table column fallback, in its fixed order.
			assert.Equal(t, []string{"selector", "row_number"}, vteColumnsOf(t, entry, body))
			if entry == "arrow" {
				t.Logf("explicit empty table, arrow entry: status=%d content-type=%q decoded rows=%d stream bytes=%d", status, contentType, n, len(body))
			} else {
				t.Logf("explicit empty table, json entry: status=%d content-type=%q body=%s", status, contentType, body)
			}
		})

		t.Run("non-empty table returns the configured rows/"+entry, func(t *testing.T) {
			vteReadStable(t, post, entry, ids["public.orders"].String(), "{}", vteColumns[2], vteOrderRows, 5)
		})

		for _, tc := range []struct {
			name    string
			body    string
			want    int
			columns []string
		}{
			{"default is ten", `{}`, 3, vteColumns[2]},
			{"truncates", `{"limit":2}`, 2, vteColumns[1]},
			{"never pads", `{"limit":10}`, 3, vteColumns[2]},
			{"below one clamps to one", `{"limit":0}`, 1, vteColumns[0]},
			{"negative clamps to one", `{"limit":-5}`, 1, vteColumns[0]},
		} {
			t.Run("limit "+tc.name+"/"+entry, func(t *testing.T) {
				// Rows the limit cut off contribute no column: the pinned
				// order is the union of the kept rows only.
				vteReadStable(t, post, entry, ids["public.orders"].String(), tc.body, tc.columns, vteOrderRows[:tc.want], 3)
			})
		}

		t.Run("limit above the clamp returns 500 rows/"+entry, func(t *testing.T) {
			status, _, body := post(entry, ids["public.big"].String(), `{"limit":1000}`, "")
			require.Equal(t, http.StatusOK, status, vteBodyText(entry, body))
			assert.Equal(t, 500, rowCount(t, entry, body))
			if entry == "arrow" {
				cells, _ := vteDecodeArrow(t, body)
				require.Len(t, cells["n"], 500)
				assert.Equal(t, "0", cells["n"][0])
				assert.Equal(t, "499", cells["n"][499])
				return
			}
			var got vteWire
			require.NoError(t, json.Unmarshal(body, &got), string(body))
			assert.Equal(t, map[string]any{"n": float64(0)}, got.Rows[0])
			assert.Equal(t, map[string]any{"n": float64(499)}, got.Rows[499])
		})

		t.Run("limit never pads an explicit empty table/"+entry, func(t *testing.T) {
			for _, body := range []string{`{"limit":1}`, `{"limit":7}`, `{"limit":1000}`} {
				status, _, answer := post(entry, ids["public.empty"].String(), body, "")
				require.Equal(t, http.StatusOK, status, vteBodyText(entry, answer))
				n := rowCount(t, entry, answer)
				assert.Equal(t, 0, n, body)
				t.Logf("explicit empty table with %s, %s entry: status=%d rows=%d", body, entry, status, n)
			}
		})

		// An explicitly empty table has no rows to infer columns from. The
		// config entry that provided its rows array may declare them instead;
		// a missing or malformed declaration keeps the fallback pair.
		for _, tc := range []struct {
			name     string
			selector string
			columns  []string
		}{
			{"declared names, verbatim and in order", "public.empty_declared", []string{"zeta", "alpha", " mid "}},
			{"no declaration", "public.empty", vteFallbackColumns},
			{"empty declaration array", "public.empty_columns_empty", vteFallbackColumns},
			{"declaration item is not an object", "public.empty_columns_item_not_object", vteFallbackColumns},
			{"declaration item without a name", "public.empty_columns_no_name", vteFallbackColumns},
			{"declaration item with a blank name", "public.empty_columns_blank_name", vteFallbackColumns},
			{"declaration with a duplicate name", "public.empty_columns_duplicate", vteFallbackColumns},
			{"declaration that is not an array", "public.empty_columns_not_array", vteFallbackColumns},
			{"null declaration", "public.empty_columns_null", vteFallbackColumns},
			{"declaration of the first entry that carries rows", "public.picked_rows_first", []string{"first"}},
			{"declaration of the entry that carries the rows", "public.picked_with_rows_only", []string{"with_rows"}},
			{"entry selected across collections", "public.picked_cross_collection", []string{"from_datasets"}},
		} {
			t.Run("explicit empty table: "+tc.name+"/"+entry, func(t *testing.T) {
				vteReadStable(t, post, entry, ids[tc.selector].String(), "{}", tc.columns, []map[string]any{}, 3)
			})
		}

		t.Run("non-empty table infers its columns from the rows, not a declaration/"+entry, func(t *testing.T) {
			vteReadStable(t, post, entry, ids["public.declared_nonempty"].String(), "{}", []string{"a", "b"},
				[]map[string]any{{"a": float64(1), "b": float64(2)}}, 3)
		})

		for _, selector := range []string{"public.no_rows", "public.bad_rows", "public.null_rows", "public.missing", "public.no_rows_declared"} {
			t.Run("no readable inline data is 501 "+selector+"/"+entry, func(t *testing.T) {
				status, _, body := post(entry, ids[selector].String(), "{}", "")
				assert.Equal(t, http.StatusNotImplemented, status, string(body))
				assert.JSONEq(t, `{"error":"`+vteNoInlineMessage+`"}`, string(body))
				t.Logf("no readable inline data (%s), %s entry: status=%d body=%s", selector, entry, status, body)
			})
		}

		t.Run("unregistered registration stays 404 with an empty body/"+entry, func(t *testing.T) {
			status, _, body := post(entry, uuid.NewString(), "{}", "")
			assert.Equal(t, http.StatusNotFound, status, string(body))
			assert.Empty(t, body)
			t.Logf("unregistered id, %s entry: status=%d body=%q", entry, status, body)
		})
	}

	t.Run("arrow entry point negotiates to JSON", func(t *testing.T) {
		_, jsonType, jsonBody := post("json", ids["public.empty"].String(), "{}", "")
		status, contentType, body := post("arrow", ids["public.empty"].String(), "{}", "application/json")
		require.Equal(t, http.StatusOK, status, string(body))
		assert.Equal(t, jsonType, contentType)
		assert.JSONEq(t, string(jsonBody), string(body))
		assert.Equal(t, 0, rowCount(t, "json", body))
		t.Logf("arrow entry with Accept: application/json, explicit empty table: status=%d content-type=%q body=%s", status, contentType, body)

		status, _, body = post("arrow", ids["public.missing"].String(), "{}", "application/json")
		assert.Equal(t, http.StatusNotImplemented, status, string(body))
		assert.JSONEq(t, `{"error":"`+vteNoInlineMessage+`"}`, string(body))
		t.Logf("arrow entry with Accept: application/json, no readable inline data: status=%d body=%s", status, body)
	})
}

func TestRegistrationQueryContractWithFakeStore(t *testing.T) {
	owner := uuid.New()
	store := newFakeStore(owner)
	source := store.connections[0].ID
	store.connections[0].Config = vteQueryConfig()
	h := &handlers.Handlers{Repo: store}

	ids := map[string]uuid.UUID{}
	for _, selector := range vteSelectors {
		bulk := `{"registrations":[{"selector":"` + selector + `","registration_mode":"sync"}]}`
		req := withRouteParam(authedReq(http.MethodPost, "/bulk", bulk, owner), "id", source.String())
		rec := httptest.NewRecorder()
		h.BulkRegister(rec, req)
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

	entryPoints := map[string]func(http.ResponseWriter, *http.Request){
		"json":  h.QueryRegistration,
		"arrow": h.QueryRegistrationArrow,
	}
	vteAssertQueryContract(t, func(entry, registrationID, queryBody, accept string) (int, string, []byte) {
		req := withRouteParam(withRouteParam(authedReq(http.MethodPost, "/query", queryBody, owner), "source_id", source.String()), "registration_id", registrationID)
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		rec := httptest.NewRecorder()
		entryPoints[entry](rec, req)
		return rec.Code, rec.Header().Get("Content-Type"), rec.Body.Bytes()
	}, ids)
}
