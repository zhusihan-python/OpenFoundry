package handlers

import (
	"net/http"
	"strings"

	"github.com/google/uuid"
	authmw "github.com/openfoundry/openfoundry-go/libs/auth-middleware"
)

func allowFormalWrite(w http.ResponseWriter, r *http.Request, id uuid.UUID, branch string) bool {
	p := authmw.FormalOutputFromContext(r.Context())
	c, _ := authmw.FromContext(r.Context())
	if p.Denies(c, id, branch) {
		if c == nil || c.OrgID == nil || *c.OrgID != p.Tenant {
			writeJSONErr(w, http.StatusNotFound, "dataset not found")
		} else {
			writeJSONErr(w, http.StatusForbidden, "formal_output_publisher_required")
		}
		return false
	}
	return true
}

// Older writers that cannot identify the branch they modify are dataset-wide.
func (h *Handlers) GuardFormalMutation(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if authmw.FormalOutputFromContext(r.Context()) != nil {
			id, err := outputDatasetIDFromRID(datasetIDParam(r))
			if err != nil {
				ds, ok := h.resolveTenantDataset(w, r)
				if !ok {
					return
				}
				id = ds.ID
			}
			if !allowFormalWrite(w, r, id, branchNameForMutation(r)) {
				return
			}
		}
		next(w, r)
	}
}
func branchNameForMutation(r *http.Request) string {
	// The reparent action encodes its suffix in the branch route parameter.
	branch := branchNameParam(r)
	if strings.Contains(branch, ":") {
		return ""
	}
	return branch
}
