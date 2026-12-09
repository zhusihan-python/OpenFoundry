package authmw

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"

	"github.com/google/uuid"
)

// FormalOutputPolicy binds one deployment-managed output to a verified service
// subject. It grants no tenant access or dataset write permission by itself.
type FormalOutputPolicy struct {
	Tenant  uuid.UUID `json:"tenant"`
	Dataset uuid.UUID `json:"dataset"`
	Branch  string    `json:"branch"`
	Subject uuid.UUID `json:"subject"`
}
type formalOutputKey struct{}

func FormalOutputFromContext(ctx context.Context) *FormalOutputPolicy {
	p, _ := ctx.Value(formalOutputKey{}).(*FormalOutputPolicy)
	return p
}
func parseFormalOutput(s string) (*FormalOutputPolicy, error) {
	var p FormalOutputPolicy
	if err := json.Unmarshal([]byte(s), &p); err != nil || p.Tenant == uuid.Nil || p.Dataset == uuid.Nil || p.Subject == uuid.Nil || strings.TrimSpace(p.Branch) == "" || strings.TrimSpace(p.Branch) != p.Branch {
		return nil, errors.New("invalid OF_FORMAL_OUTPUT_POLICY: tenant, dataset, branch and subject are required")
	}
	return &p, nil
}

// Load once before serving. A present but invalid policy must never disable protection.
func FormalOutputMiddleware() func(http.Handler) http.Handler {
	raw, ok := os.LookupEnv("OF_FORMAL_OUTPUT_POLICY")
	if !ok {
		return func(next http.Handler) http.Handler { return next }
	}
	p, err := parseFormalOutput(raw)
	if err != nil {
		panic(err)
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), formalOutputKey{}, p)))
		})
	}
}

// An empty branch denotes an operation on the dataset as a whole.
func (p *FormalOutputPolicy) Denies(c *Claims, id uuid.UUID, branch string) bool {
	return p != nil && p.Dataset == id && (branch == "" || branch == p.Branch) && (c == nil || c.OrgID == nil || *c.OrgID != p.Tenant || c.Sub != p.Subject)
}
