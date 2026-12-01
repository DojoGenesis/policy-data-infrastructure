// Package gateway exposes the policy data infrastructure as a Gin-compatible
// HTTP plugin. Register the plugin's routes under any router group; the plugin
// adds GET/POST endpoints for geographies, indicators, analysis scores,
// narrative generation, HTMLCraft deliverable export, pipeline control, and
// data-source listing.
package gateway

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/DojoGenesis/policy-data-infrastructure/internal/version"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

// PolicyPlugin implements the gateway plugin interface for the policy data
// infrastructure. It is created with a Store and registered onto a Gin router
// group via RegisterRoutes.
type PolicyPlugin struct {
	store   store.Store
	varMeta map[string]store.VariableMeta // variable_id -> metadata, populated at startup

	// coverage caches which levels hold data per variable (GET /variables,
	// GET /sources); see sources.go.
	coverage coverageCache

	// Queued-run surface (ADR-014 D3/D10). runToken empty = open access
	// with the budget as the only gate.
	runBudget *RunBudget
	runner    *AnalysisRunner
	runToken  string
}

// NewPlugin creates a PolicyPlugin backed by the given Store. It pre-loads
// variable metadata into an in-memory map so every indicator response can be
// enriched without hitting the database per-request.
func NewPlugin(s store.Store) *PolicyPlugin {
	p := &PolicyPlugin{store: s, varMeta: make(map[string]store.VariableMeta)}
	ctx := context.Background()
	if vars, err := s.QueryVariables(ctx); err == nil {
		for _, v := range vars {
			p.varMeta[v.VariableID] = v
		}
	}

	runCfg, warnings := RunBudgetConfigFromEnv()
	for _, w := range warnings {
		log.Printf("run budget config: %s", w)
	}
	p.runBudget = NewRunBudget(runCfg)
	p.runner = NewAnalysisRunner(s, 2*time.Second)
	p.runToken = os.Getenv(envRunToken)
	return p
}

// StartRunner launches the queued-run worker for the server's lifetime.
// Serve calls it once; tests may skip it and drive the runner directly.
func (p *PolicyPlugin) StartRunner(ctx context.Context) {
	go p.runner.Start(ctx)
}

// Name returns the plugin identifier.
func (p *PolicyPlugin) Name() string { return "policy-data-infrastructure" }

// Version returns the current binary version string.
func (p *PolicyPlugin) Version() string { return version.Version }

// Health performs a lightweight liveness check. A non-nil error means the
// plugin is unhealthy and should not serve traffic.
func (p *PolicyPlugin) Health() error { return nil }

// RegisterRoutes mounts all plugin endpoints under the given Gin router group.
// The caller is responsible for choosing a URL prefix (e.g. /api/policy).
func (p *PolicyPlugin) RegisterRoutes(group *gin.RouterGroup) {
	geoidMW := ValidateGEOID()
	// Read-only JSON gets an ETag (seam S12): catalog data may be cached for
	// five minutes; analysis runs always revalidate, since a re-run changes
	// them. POSTs, SSE, the narrative HTML, captions, chat and the health
	// checks are left alone.
	catalog := JSONETag("public, max-age=300")
	runs := JSONETag("no-cache")

	// Every JSON POST body is capped (contract 9f); an over-cap body is 413
	// request_too_large. GET routes are also registered for HEAD.
	group.Use(BodyLimit(MaxJSONBodyBytes))
	// NUL bytes and invalid UTF-8 in the path or query are a 400, not a
	// database error surfacing as a 500.
	group.Use(RejectBadText())

	// Geography endpoints.
	GetHead(group, "/geographies", catalog, p.handleListGeographies)
	GetHead(group, "/geographies/:geoid", catalog, geoidMW, p.handleGetGeography)
	GetHead(group, "/geographies/:geoid/children", catalog, geoidMW, p.handleGetChildren)
	GetHead(group, "/geographies/:geoid/indicators", catalog, geoidMW, p.handleGetIndicators)
	GetHead(group, "/geographies/:geoid/ranks", geoidMW, p.handleGetRanks)

	// Query & comparison.
	group.POST("/query", p.handleQuery)
	group.POST("/compare", p.handleCompare)

	// Generation.
	group.POST("/generate/narrative", p.handleGenerateNarrative)
	GetHead(group, "/generate/narrative/:analysis_id", p.handleServeNarrative)
	group.POST("/generate/deliverable", p.handleGenerateDeliverable)

	// Pipeline.
	group.POST("/pipeline/run", p.handlePipelineRun)
	GetHead(group, "/pipeline/events", p.handlePipelineEvents)

	// Variable metadata catalog.
	GetHead(group, "/variables", catalog, p.handleListVariables)

	// Analysis runs + detail + scores. The POST is the queued-run surface:
	// auth (when configured) and the run budget gate it BEFORE the endpoint
	// does any work (ADR-014 D10).
	GetHead(group, "/analyses", runs, p.handleListAnalyses)
	group.POST("/analyses", runAuthMiddleware(p.runToken), p.handleCreateAnalysisRun)
	GetHead(group, "/analyses/runs/:id", p.handleGetAnalysisRun)
	GetHead(group, "/analyses/:id", runs, p.handleGetAnalysis)
	GetHead(group, "/analyses/:id/scores", runs, p.handleGetAnalysisScores)

	// Aggregation.
	group.POST("/aggregate", p.handleAggregate)

	// Composite computation (query-time only, never stored).
	group.POST("/composite", p.handleComposite)

	// Data source info.
	GetHead(group, "/sources", catalog, p.handleListSources)

	// Policy positions.
	GetHead(group, "/policies", catalog, p.handleListPolicies)
	GetHead(group, "/policies/:id", catalog, p.handleGetPolicy)

	// Evidence cards.
	GetHead(group, "/evidence-cards", catalog, p.handleListEvidenceCards)

	// Factor scores.
	GetHead(group, "/geographies/:geoid/factors", geoidMW, p.handleGetFactors)

	// LISA county profile.
	GetHead(group, "/geographies/:geoid/lisa-profile", geoidMW, p.handleGetLISACountyProfile)

	// Personalized video captions.
	GetHead(group, "/videos/:name", p.handleGetVideoCaptions)
}
