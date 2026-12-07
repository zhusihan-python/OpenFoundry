package authmw

import (
	"testing"

	"github.com/google/uuid"
)

func TestFormalOutputPolicy(t *testing.T) {
	tenant, id, subject := uuid.New(), uuid.New(), uuid.New()
	p := FormalOutputPolicy{tenant, id, "main", subject}
	ci := &Claims{Sub: subject, OrgID: &tenant}
	foreign := uuid.New()
	for _, tc := range []struct {
		name   string
		c      *Claims
		id     uuid.UUID
		branch string
		deny   bool
	}{
		{"ci", ci, id, "main", false}, {"other subject", &Claims{Sub: uuid.New(), OrgID: &tenant}, id, "main", true},
		{"other tenant", &Claims{Sub: subject, OrgID: &foreign}, id, "main", true}, {"no identity", nil, id, "main", true},
		{"whole dataset", nil, id, "", true}, {"other branch", nil, id, "dev", false}, {"other dataset", nil, uuid.New(), "main", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.Denies(tc.c, tc.id, tc.branch); got != tc.deny {
				t.Errorf("denied %v, want %v", got, tc.deny)
			}
		})
	}
	for _, raw := range []string{"", "{}", "null", "not JSON"} {
		if _, err := parseFormalOutput(raw); err == nil {
			t.Fatal("accepted incomplete policy")
		}
	}
}
