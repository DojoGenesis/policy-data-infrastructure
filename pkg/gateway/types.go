package gateway

import "encoding/json"

// ── Request types ───────────────────────────────────────────────────────────

// QueryRequest is the body for POST /query.
type QueryRequest struct {
	Level       string `json:"level"`        // geo level filter (optional)
	ParentGEOID string `json:"parent_geoid"` // restrict to children of this GEOID
	StateFIPS   string `json:"state_fips"`   // restrict to a state
	// CountyFIPS restricts to one county (exactly 3 digits, within the
	// state); anything else is 400 invalid_request.
	CountyFIPS  string   `json:"county_fips,omitempty"`
	NameSearch  string   `json:"name_search"` // fuzzy name search
	Limit       int      `json:"limit"`
	Offset      int      `json:"offset"`
	VariableIDs []string `json:"variable_ids"` // inline indicators to fetch
	Vintage     string   `json:"vintage"`
	// IncludeRetired also returns geographies retired by a later census
	// vintage. Omitted/false returns current geographies only.
	IncludeRetired bool `json:"include_retired"`
	// RetiredOnly restricts the result to retired geographies (temporal
	// analysis, ADR-012 §I5). Implies IncludeRetired.
	RetiredOnly bool `json:"retired_only"`
}

// CompareRequest is the body for POST /compare.
type CompareRequest struct {
	GEOID1      string   `json:"geoid1" binding:"required"`
	GEOID2      string   `json:"geoid2" binding:"required"`
	VariableIDs []string `json:"variable_ids"` // if empty, fetch all available
	Vintage     string   `json:"vintage"`
}

// NarrativeRequest is the body for POST /generate/narrative.
type NarrativeRequest struct {
	GEOID      string `json:"geoid" binding:"required"`
	AnalysisID string `json:"analysis_id" binding:"required"`
	Vintage    string `json:"vintage"`
	Template   string `json:"template"` // template name (default: "five_mornings")
	Count      int    `json:"count"`    // number of profiles (default: 5)
}

// DeliverableRequest is the body for POST /generate/deliverable.
type DeliverableRequest struct {
	GEOID         string     `json:"geoid" binding:"required"`
	Title         string     `json:"title"`
	Vintage       string     `json:"vintage"`
	TemplateID    string     `json:"template_id"`
	IncludeMap    bool       `json:"include_map"`
	IncludeCharts bool       `json:"include_charts"`
	MapCenter     [2]float64 `json:"map_center"`
	MapZoom       int        `json:"map_zoom"`
	TileLayer     string     `json:"tile_layer"`
	Components    []string   `json:"components"`
}

// PipelineRunRequest is the body for POST /pipeline/run.
type PipelineRunRequest struct {
	Source  string                 `json:"source" binding:"required"` // e.g. "census", "tiger"
	Level   string                 `json:"level"`
	Vintage string                 `json:"vintage"`
	Params  map[string]interface{} `json:"params"`
}

// ── Response types ──────────────────────────────────────────────────────────

// ErrorResponse is returned on any HTTP error (contract section 5):
// {"error": "<plain message>", "code": "<short_code>"}. It deliberately has no
// free-text detail field: internal error text (SQL, driver, file paths) is
// logged on the server and never sent to a caller.
type ErrorResponse struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

// GeographyResponse wraps a geography with optional embedded indicator data.
type GeographyResponse struct {
	GEOID       string              `json:"geoid"`
	Level       string              `json:"level"`
	ParentGEOID string              `json:"parent_geoid,omitempty"`
	Name        string              `json:"name"`
	StateFIPS   string              `json:"state_fips,omitempty"`
	CountyFIPS  string              `json:"county_fips,omitempty"`
	Population  int                 `json:"population,omitempty"` // omitted when unknown (contract 5)
	LandAreaM2  float64             `json:"land_area_m2"`
	Lat         float64             `json:"lat,omitempty"` // omitted when unknown, never 0
	Lon         float64             `json:"lon,omitempty"`
	Indicators  []IndicatorResponse `json:"indicators,omitempty"`
	Scores      []ScoreResponse     `json:"scores,omitempty"`
	// Retired and RetiredAt are present only for a retired geography
	// (seam S7): retired is true and retired_at is the UTC date, YYYY-MM-DD.
	Retired   bool   `json:"retired,omitempty"`
	RetiredAt string `json:"retired_at,omitempty"`
}

// IndicatorResponse is a single indicator value in a response.
type IndicatorResponse struct {
	VariableID    string   `json:"variable_id"`
	Name          string   `json:"name,omitempty"`
	Unit          string   `json:"unit,omitempty"`
	Direction     string   `json:"direction,omitempty"`
	Vintage       string   `json:"vintage"`
	Value         *float64 `json:"value"`
	MarginOfError *float64 `json:"margin_of_error,omitempty"`
	CV            *float64 `json:"cv,omitempty"`
	Reliability   string   `json:"reliability,omitempty"`
	RawValue      string   `json:"raw_value,omitempty"`
}

// VariableResponse describes one indicator variable in the catalog.
type VariableResponse struct {
	ID          string `json:"id"`
	VariableID  string `json:"variable_id"`           // always equal to ID (seam S6)
	ValueRange  string `json:"value_range,omitempty"` // "0-100", "0-1", "0/1" or "unbounded"; omitted when the unit has no known scale (seam S6)
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Unit        string `json:"unit,omitempty"`
	Direction   string `json:"direction,omitempty"`
	SourceID    string `json:"source_id"`
	SourceName  string `json:"source_name,omitempty"`
	// LevelsWithData lists the geography levels ("county", "tract") that hold
	// at least one non-null latest value for this variable. Always an array;
	// empty when the variable is catalogued but has no data (contract 5).
	LevelsWithData []string `json:"levels_with_data"`
}

// VariableListResponse is the response body for GET /variables. The list is
// not paged, so Total and Count are both the number of variables.
type VariableListResponse struct {
	Variables []VariableResponse `json:"variables"`
	Total     int                `json:"total"`
	Count     int                `json:"count"`
}

// ScoreResponse is a single analysis score in a response.
type ScoreResponse struct {
	AnalysisID string                 `json:"analysis_id"`
	GEOID      string                 `json:"geoid"`
	Score      float64                `json:"score"`
	Rank       *int                   `json:"rank"`
	Percentile float64                `json:"percentile"`
	Tier       string                 `json:"tier,omitempty"`
	Details    map[string]interface{} `json:"details,omitempty"`
}

// GeographyListResponse wraps a paginated list of geographies.
//
// Total is the number of geographies matching the request's filters across all
// pages — it is what a client should paginate against. Count is the number of
// items in this page (Total was previously set to the page size, which silently
// capped paginating clients at the first page). Retired geographies are
// excluded from both unless the request opts in.
type GeographyListResponse struct {
	Items  []GeographyResponse `json:"items"`
	Total  int                 `json:"total"`
	Count  int                 `json:"count"`
	Limit  int                 `json:"limit"`
	Offset int                 `json:"offset"`
}

// CompareResponse holds a side-by-side comparison of two geographies.
type CompareResponse struct {
	Geography1  GeographyResponse       `json:"geography1"`
	Geography2  GeographyResponse       `json:"geography2"`
	Differences []IndicatorDiffResponse `json:"differences,omitempty"`
}

// IndicatorDiffResponse compares one indicator across two geographies.
type IndicatorDiffResponse struct {
	VariableID string   `json:"variable_id"`
	Vintage    string   `json:"vintage"`
	Value1     *float64 `json:"value1"`
	Value2     *float64 `json:"value2"`
	Diff       *float64 `json:"diff,omitempty"`
	PctDiff    *float64 `json:"pct_diff,omitempty"`
}

// NarrativeResponse wraps generated narrative HTML.
type NarrativeResponse struct {
	GEOID   string `json:"geoid"`
	HTML    string `json:"html"`
	Vintage string `json:"vintage"`
}

// SourceResponse describes one data source registered in the database.
type SourceResponse struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Type        string   `json:"type"`
	Levels      []string `json:"levels"` // levels that hold data for this source
	Description string   `json:"description,omitempty"`
	// Status is "loaded" (at least one variable has data), "not_loaded"
	// (catalogued, no rows) or "retired" (the publisher took it down).
	Status string `json:"status"`
	// Variables is the number of catalogued variables from this source.
	Variables int `json:"variables"`
	// Note is a plain sentence explaining the status.
	Note string `json:"note"`
}

// PipelineRunResponse is returned immediately when a pipeline run is accepted.
type PipelineRunResponse struct {
	RunID   string `json:"run_id"`
	Source  string `json:"source"`
	Message string `json:"message"`
}

// AnalysisSummaryResponse is the per-item shape in GET /analyses.
type AnalysisSummaryResponse struct {
	ID         string `json:"id"`
	Type       string `json:"type"`
	ScopeGEOID string `json:"scope_geoid,omitempty"`
	ScopeLevel string `json:"scope_level,omitempty"`
	Vintage    string `json:"vintage,omitempty"`
	ComputedAt string `json:"computed_at"`
	ScoreCount int    `json:"score_count"`
	// Parameters is always a JSON object (seam S6): the run's stored
	// parameters, the same object GET /analyses/:id returns, {} when none.
	Parameters json.RawMessage `json:"parameters"`
}

// AnalysisListResponse wraps a list of analysis run summaries.
type AnalysisListResponse struct {
	Analyses []AnalysisSummaryResponse `json:"analyses"`
	Total    int                       `json:"total"`
	Count    int                       `json:"count"`
}

// PipelineEvent is one event emitted on the SSE stream.
type PipelineEvent struct {
	RunID   string `json:"run_id"`
	Stage   string `json:"stage"`
	Status  string `json:"status"` // "running", "done", "error"
	Message string `json:"message,omitempty"`
	Count   int    `json:"count,omitempty"`
	Error   string `json:"error,omitempty"`
}

// FactorScoreResponse is a single factor score in a response.
type FactorScoreResponse struct {
	GEOID            string   `json:"geoid"`
	FactorName       string   `json:"factor_name"`
	FactorScore      *float64 `json:"factor_score,omitempty"`
	FactorPercentile *float64 `json:"factor_percentile,omitempty"`
	LoadingsJSON     string   `json:"loadings_json,omitempty"`
	AnalysisVintage  string   `json:"analysis_vintage,omitempty"`
}

// PolicyResponse is a single policy record in a response.
type PolicyResponse struct {
	ID              string `json:"id"`
	Candidate       string `json:"candidate"`
	Office          string `json:"office,omitempty"`
	State           string `json:"state,omitempty"`
	Category        string `json:"category"`
	Title           string `json:"title"`
	Description     string `json:"description,omitempty"`
	EquityDimension string `json:"equity_dimension,omitempty"`
	GeographicScope string `json:"geographic_scope,omitempty"`
}

// CompositeRequest is the body for POST /composite.
type CompositeRequest struct {
	GEOIDs       []string           `json:"geoids" binding:"required"`
	VariableIDs  []string           `json:"variable_ids" binding:"required"`
	Weights      map[string]float64 `json:"weights"`
	Method       string             `json:"method"`       // "geometric_mean" (default) or "weighted_zscore"
	Perturbation float64            `json:"perturbation"` // sensitivity perturbation (default 0.20)
}

// CompositeResponse is the response body for POST /composite.
type CompositeResponse struct {
	Scores      []CompositeScoreEntry `json:"scores"`
	Sensitivity *SensitivityInfo      `json:"sensitivity,omitempty"`
	Method      string                `json:"method"`
	VariableIDs []string              `json:"variable_ids"`
}

// CompositeScoreEntry is a single per-geoid score in a composite response.
type CompositeScoreEntry struct {
	GEOID       string   `json:"geoid"`
	Score       *float64 `json:"score"`
	ContribVars []string `json:"contributing_variables,omitempty"`
	MissingVars []string `json:"missing_variables,omitempty"`
}

// SensitivityInfo holds sensitivity-analysis metadata.
type SensitivityInfo struct {
	Perturbation float64                  `json:"perturbation"`
	Stability    map[string]float64       `json:"stability"`
	Scenarios    []PerturbedScenarioEntry `json:"scenarios,omitempty"`
}

// PerturbedScenarioEntry is one perturbation direction.
type PerturbedScenarioEntry struct {
	PerturbedVar string                `json:"perturbed_variable"`
	Direction    string                `json:"direction"`
	Perturbation float64               `json:"perturbation"`
	Scores       []CompositeScoreEntry `json:"scores"`
}

// PolicyListResponse is the response body for GET /policies.
type PolicyListResponse struct {
	Policies []PolicyResponse `json:"policies"`
	Total    int              `json:"total"` // rows matching the filters in all
	Count    int              `json:"count"` // rows in this response
}

// EvidenceCardResponse is a single evidence card in the API response.
// JSONB fields are decoded to raw JSON objects for the frontend.
type EvidenceCardResponse struct {
	PolicyID           string      `json:"policy_id"`
	PolicyTitle        string      `json:"policy_title"`
	Category           string      `json:"category"`
	EquityDimension    string      `json:"equity_dimension"`
	Title              string      `json:"title,omitempty"`
	KeyFinding         string      `json:"key_finding,omitempty"`
	DataQuality        string      `json:"data_quality,omitempty"`
	Findings           interface{} `json:"findings"`
	Indicators         interface{} `json:"indicators"`
	StatewideContext   interface{} `json:"statewide_context"`
	CountyVariation    interface{} `json:"county_variation,omitempty"`
	TopNeedCounties    interface{} `json:"top_need_counties,omitempty"`
	BottomNeedCounties interface{} `json:"bottom_need_counties,omitempty"`
}

// EvidenceCardListResponse is the response body for GET /evidence-cards.
type EvidenceCardListResponse struct {
	Cards  []EvidenceCardResponse `json:"cards"`
	Total  int                    `json:"total"` // rows matching the filters in all
	Count  int                    `json:"count"` // rows in this response
	Limit  int                    `json:"limit"`
	Offset int                    `json:"offset"`
}

// LISAClusterEntryResponse is a single cluster entry in a LISA county profile.
type LISAClusterEntryResponse struct {
	Cluster string `json:"cluster"`
	Count   int    `json:"count"`
}

// LISACountyProfileResponse is the response body for GET
// /geographies/:geoid/lisa-profile. It describes ONE analysis (contract 5).
type LISACountyProfileResponse struct {
	GEOID             string                     `json:"geoid"`
	AnalysisID        string                     `json:"analysis_id"`
	AnalysisName      string                     `json:"analysis_name"`
	VariableID        string                     `json:"variable_id"`
	VariableName      string                     `json:"variable_name"`
	TotalTracts       int                        `json:"total_tracts"`
	Clusters          []LISAClusterEntryResponse `json:"clusters"`
	AnalysesAvailable []LISAAnalysisRefResponse  `json:"analyses_available"`
}

// LISAAnalysisRefResponse names one LISA analysis with tracts in the county.
type LISAAnalysisRefResponse struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	VariableID string `json:"variable_id"`
}

// ── Personalized Video Captions ──────────────────────────────────────────────

// VideoCaptionResponse returns personalized overlay captions for a pre-rendered
// explainer video. When a county GEOID is provided, county-specific stats are
// injected; otherwise generic placeholder captions are returned.
type VideoCaptionResponse struct {
	VideoName    string             `json:"video_name"`
	GEOID        string             `json:"geoid,omitempty"`
	CountyName   string             `json:"county_name,omitempty"`
	OverlayStats []VideoOverlayStat `json:"overlay_stats"`
	Captions     []VideoCaption     `json:"captions"`
	Fallback     bool               `json:"fallback"` // true when no geoid — generic captions
}

// VideoOverlayStat is a single county-specific stat shown in the video overlay bar.
type VideoOverlayStat struct {
	Label      string `json:"label"`
	Value      string `json:"value"`
	Comparison string `json:"comparison,omitempty"` // e.g. "WI average: 11.2%"
	Accent     bool   `json:"accent"`               // true to highlight as accent color
}

// VideoCaption is a timed text caption rendered over the video at a specific interval.
type VideoCaption struct {
	Text       string  `json:"text"`
	StartSec   float64 `json:"start_sec"`
	EndSec     float64 `json:"end_sec"`
	AccentText string  `json:"accent_text,omitempty"` // substring to render in accent color
}
