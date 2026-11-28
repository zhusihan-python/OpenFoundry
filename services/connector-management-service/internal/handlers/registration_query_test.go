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
// numbers yields them.
var vteOrderRows = []map[string]any{
	{"id": float64(1), "customer": "ada", "amount": 10.5},
	{"id": float64(2), "customer": "bob", "amount": float64(20)},
	{"id": float64(3), "customer": "cy", "amount": float64(30)},
}

// vteSelectors are registered in this order; vteAssertQueryContract looks
// registrations up by selector. public.missing is deliberately absent from
// vteQueryConfig: bulk registration accepts it, so its rows can never be
// read from the source config.
var vteSelectors = []string{"public.orders", "public.empty", "public.no_rows", "public.bad_rows", "public.null_rows", "public.big", "public.missing"}

// vteQueryConfig is the source config behind the matrix: a populated table,
// an explicitly empty one, a table past the row clamp, and three entries that
// carry no readable rows (no rows key, a non-array rows value, and a null one).
func vteQueryConfig() json.RawMessage {
	var sb strings.Builder
	sb.WriteString(`{"tables":[
{"selector":"public.orders","sample_rows":[{"id":1,"customer":"ada","amount":10.5},{"id":2,"customer":"bob","amount":20},{"id":3,"customer":"cy","amount":30}]},
{"selector":"public.empty","sample_rows":[]},
{"selector":"public.no_rows"},
{"selector":"public.bad_rows","sample_rows":{"not":"an array"}},
{"selector":"public.null_rows","sample_rows":null},
{"selector":"public.big","sample_rows":[`)
	for i := 0; i < vteBigRows; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, `{"n":%d}`, i)
	}
	sb.WriteString(`]}]}`)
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

// vteDecodeArrow decodes an Arrow IPC stream into the string form of every
// cell keyed by column name, plus the row count. The handlers encode every
// column as nullable Utf8; column order is not part of the contract.
func vteDecodeArrow(t *testing.T, frame []byte) (map[string][]string, int) {
	t.Helper()
	rdr, err := ipc.NewReader(bytes.NewReader(frame), ipc.WithAllocator(memory.NewGoAllocator()))
	require.NoError(t, err, "open arrow ipc stream")
	defer rdr.Release()
	cells := map[string][]string{}
	for _, field := range rdr.Schema().Fields() {
		cells[field.Name] = []string{}
	}
	rows := 0
	for rdr.Next() {
		rec := rdr.RecordBatch()
		for i := 0; i < int(rec.NumRows()); i++ {
			for c, field := range rec.Schema().Fields() {
				col, ok := rec.Column(c).(*array.String)
				require.True(t, ok, "column %s is Utf8", field.Name)
				cells[field.Name] = append(cells[field.Name], col.Value(i))
			}
			rows++
		}
	}
	require.NoError(t, rdr.Err(), "arrow ipc stream")
	return cells, rows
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
			require.Equal(t, http.StatusOK, status, string(body))
			if entry == "arrow" {
				assert.Equal(t, vteArrowContentType, contentType)
			} else {
				assert.Contains(t, contentType, "application/json")
				// An empty array, not null.
				assert.Contains(t, string(body), `"rows":[]`)
			}
			n := rowCount(t, entry, body)
			assert.Equal(t, 0, n)
			if entry == "arrow" {
				t.Logf("explicit empty table, arrow entry: status=%d content-type=%q decoded rows=%d stream bytes=%d", status, contentType, n, len(body))
			} else {
				t.Logf("explicit empty table, json entry: status=%d content-type=%q body=%s", status, contentType, body)
			}
		})

		t.Run("non-empty table returns the configured rows/"+entry, func(t *testing.T) {
			status, _, body := post(entry, ids["public.orders"].String(), "{}", "")
			require.Equal(t, http.StatusOK, status, string(body))
			if entry == "arrow" {
				cells, n := vteDecodeArrow(t, body)
				assert.Equal(t, 3, n)
				// Every column is Utf8, so numbers arrive in their fmt.Sprint form.
				assert.Equal(t, map[string][]string{"id": {"1", "2", "3"}, "customer": {"ada", "bob", "cy"}, "amount": {"10.5", "20", "30"}}, cells)
				t.Logf("non-empty table, arrow entry: decoded rows=%d cells=%v", n, cells)
				return
			}
			var got vteWire
			require.NoError(t, json.Unmarshal(body, &got), string(body))
			assert.Equal(t, vteOrderRows, got.Rows)
			assert.ElementsMatch(t, []string{"id", "customer", "amount"}, got.Columns)
			t.Logf("non-empty table, json entry: body=%s", body)
		})

		for _, tc := range []struct {
			name string
			body string
			want int
		}{
			{"default is ten", `{}`, 3},
			{"truncates", `{"limit":2}`, 2},
			{"never pads", `{"limit":10}`, 3},
			{"below one clamps to one", `{"limit":0}`, 1},
			{"negative clamps to one", `{"limit":-5}`, 1},
		} {
			t.Run("limit "+tc.name+"/"+entry, func(t *testing.T) {
				status, _, body := post(entry, ids["public.orders"].String(), tc.body, "")
				require.Equal(t, http.StatusOK, status, string(body))
				assert.Equal(t, tc.want, rowCount(t, entry, body))
				if entry == "arrow" {
					cells, _ := vteDecodeArrow(t, body)
					assert.Equal(t, []string{"1", "2", "3"}[:tc.want], cells["id"])
					return
				}
				var got vteWire
				require.NoError(t, json.Unmarshal(body, &got), string(body))
				// A prefix of the configured rows, in order.
				assert.Equal(t, vteOrderRows[:tc.want], got.Rows)
			})
		}

		t.Run("limit above the clamp returns 500 rows/"+entry, func(t *testing.T) {
			status, _, body := post(entry, ids["public.big"].String(), `{"limit":1000}`, "")
			require.Equal(t, http.StatusOK, status, string(body))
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
				require.Equal(t, http.StatusOK, status, string(answer))
				n := rowCount(t, entry, answer)
				assert.Equal(t, 0, n, body)
				t.Logf("explicit empty table with %s, %s entry: status=%d rows=%d", body, entry, status, n)
			}
		})

		for _, selector := range []string{"public.no_rows", "public.bad_rows", "public.null_rows", "public.missing"} {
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
