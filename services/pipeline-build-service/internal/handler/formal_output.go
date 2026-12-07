package handler

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/google/uuid"
	authmw "github.com/openfoundry/openfoundry-go/libs/auth-middleware"
	"github.com/openfoundry/openfoundry-go/services/pipeline-build-service/internal/models"
)

var errFormalPublisher = errors.New("formal_output_publisher_required")

func authorizeFormalPipelineOutput(r *http.Request, pipeline *models.Pipeline) error {
	p := authmw.FormalOutputFromContext(r.Context())
	if p == nil {
		return nil
	}
	nodes, err := pipeline.RuntimeNodes()
	if err != nil {
		return err
	}

	for _, n := range nodes {
		outputs, _ := outputTransactionsForPipelineNode(pipeline.ID, uuid.Nil, n, nodes)
		for _, o := range outputs {
			if formalOutputDenied(r.Context(), o.DatasetRID, o.Branch) {
				return errFormalPublisher
			}
		}
	}
	return nil
}

func formalOutputDenied(ctx context.Context, rid, branch string) bool {
	p := authmw.FormalOutputFromContext(ctx)
	if p == nil {
		return false
	}
	c, _ := authmw.FromContext(ctx)
	id, err := uuid.Parse(strings.TrimPrefix(strings.TrimSpace(rid), datasetRIDPrefix))
	return err == nil && p.Denies(c, id, strings.TrimSpace(branch))
}
