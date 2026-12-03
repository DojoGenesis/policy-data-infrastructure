package main

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
	"github.com/spf13/cobra"

	"github.com/DojoGenesis/policy-data-infrastructure/internal/version"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/gateway"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/geo"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

//go:embed all:frontend
var frontendFS embed.FS

func newServeCmd() *cobra.Command {
	var port int
	var host string

	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Start the HTTP API server",
		Long:  `Starts the policy data infrastructure HTTP API server with REST endpoints for geography, indicators, analysis, and deliverable generation.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			if !cmd.Flags().Changed("host") {
				if v := strings.TrimSpace(os.Getenv("PDI_HOST")); v != "" {
					host = v
				}
			}
			return runServe(host, port)
		},
	}

	cmd.Flags().IntVar(&port, "port", 8340, "Port to listen on")
	// The default stays 0.0.0.0 so local and container setups keep working.
	// Behind Caddy on the same host, production should pass --host 127.0.0.1
	// (or PDI_HOST=127.0.0.1) so the app is not reachable around the proxy.
	cmd.Flags().StringVar(&host, "host", "0.0.0.0", "Address to bind (PDI_HOST)")
	return cmd
}

// Chat upstream pin (contract 5/9c). The server, not the page, chooses the
// model: these defaults are exactly what lib/chat.js used to send, so chat
// behaves as before while a caller can no longer pick a pricier model.
const (
	defaultChatProvider  = "openrouter"
	defaultChatModel     = "deepseek/deepseek-v4-pro"
	defaultChatMaxTokens = 1024
)

// gatewayReplyCeilingTokens is the longest reply the Dojo Gateway's /v1/chat
// can return today. Its request type has no max_tokens field, so the
// max_tokens PDI sends is dropped on decode, and every reply is capped by the
// Gateway's own agent.DefaultMaxTokens = 2048 (server/handlers/chat.go and
// primary_agent.go at v3.3.10, the version production runs). PDI still sends
// max_tokens (harmless, and honoured once the Gateway reads it), but the
// budget must price a reply at the ceiling the Gateway actually applies.
const gatewayReplyCeilingTokens = 2048

// admissionOutputTokens is the reply size admission reserves for: the larger
// of the max_tokens PDI asks for and the Gateway's real ceiling.
func admissionOutputTokens(maxTokens int) int {
	if maxTokens > gatewayReplyCeilingTokens {
		return maxTokens
	}
	return gatewayReplyCeilingTokens
}

// chatUpstream is the server-side half of every upstream chat request.
type chatUpstream struct {
	Provider  string
	Model     string
	MaxTokens int
}

func chatUpstreamFromEnv() (chatUpstream, []string) {
	up := chatUpstream{Provider: defaultChatProvider, Model: defaultChatModel, MaxTokens: defaultChatMaxTokens}
	var warnings []string
	if v := strings.TrimSpace(os.Getenv("PDI_CHAT_PROVIDER")); v != "" {
		up.Provider = v
	}
	if v := strings.TrimSpace(os.Getenv("PDI_CHAT_MODEL")); v != "" {
		up.Model = v
	}
	if v := strings.TrimSpace(os.Getenv("PDI_CHAT_MAX_TOKENS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 16384 {
			up.MaxTokens = n
		} else {
			warnings = append(warnings, fmt.Sprintf("PDI_CHAT_MAX_TOKENS=%q is not a whole number from 1 to 16384; using %d", v, up.MaxTokens))
		}
	}
	if (up.Model != defaultChatModel || up.Provider != defaultChatProvider) &&
		os.Getenv(gateway.EnvPromptUSDPerToken) == "" && os.Getenv(gateway.EnvCompletionUSDPerToken) == "" {
		warnings = append(warnings, fmt.Sprintf("the chat model is %s/%s but the budget still prices tokens at the %s/%s rate; set %s and %s",
			up.Provider, up.Model, defaultChatProvider, defaultChatModel, gateway.EnvPromptUSDPerToken, gateway.EnvCompletionUSDPerToken))
	}
	return up, warnings
}

func runServe(host string, port int) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	conn := resolveConnString()
	if err := checkProductionDSN(conn); err != nil {
		return err
	}
	s, err := store.NewPostgresStore(ctx, conn)
	if err != nil {
		return fmt.Errorf("serve: connect to store: %w", err)
	}
	defer s.Close()

	plugin := gateway.NewPlugin(s)

	// Runs left 'running' by a process that stopped mid-run would otherwise
	// stay running forever and count against the queue limit. Fail the ones
	// older than an hour before the runner starts claiming work (an hour, so
	// a run another replica holds during a rolling deploy is not failed).
	if rr, ok := store.Store(s).(store.RunRecoverer); ok {
		if n, err := rr.RecoverStaleRuns(ctx, time.Hour); err != nil {
			fmt.Printf("  stale runs: recovery failed: %v\n", err)
		} else {
			fmt.Printf("  stale runs: %d marked failed\n", n)
		}
	}

	// Drain the queued-analysis runs (ADR-014 D3) for the server's lifetime,
	// and re-establish the launch analyses cache: intents whose data vintage
	// advanced since the last boot miss their cache key and recompute; the
	// rest hit and cost nothing. PDI_WARM_CACHE=off disables.
	plugin.StartRunner(ctx)
	go plugin.WarmAnalysesCache(ctx)

	feFS, err := fs.Sub(frontendFS, "frontend")
	if err != nil {
		return fmt.Errorf("serve: frontend: %w", err)
	}

	// Seed evidence cards from the embedded JSON. The seeder replaces the
	// table only when the file's hash changed, and says which happened.
	if evidenceJSON, err := fs.ReadFile(feFS, "evidence_cards.json"); err == nil {
		if es, ok := store.Store(s).(store.EvidenceSeeder); ok {
			res, err := es.SeedEvidenceCards(ctx, evidenceJSON)
			switch {
			case err != nil:
				fmt.Printf("  evidence-cards seed: %v\n", err)
			case res.Skipped:
				fmt.Println("  evidence-cards: unchanged (embedded file matches the last seed)")
			default:
				fmt.Printf("  evidence-cards: seeded %d cards, removed %d\n", res.Upserted, res.Removed)
			}
		} else if err := s.SeedEvidenceCardsFromJSON(ctx, evidenceJSON); err != nil {
			fmt.Printf("  evidence-cards seed: %v\n", err)
		}
	}

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())
	r.Use(gin.Logger())

	// Client identity. The live topology is Cloudflare → Caddy → this
	// process on loopback, so the only proxy trusted here is loopback, and
	// only X-Forwarded-For is read. gateway.ClientKey then honours
	// CF-Connecting-IP only when the hop Caddy saw is a Cloudflare edge.
	// Override with PDI_TRUSTED_PROXIES (comma-separated CIDRs) when the
	// reverse proxy is not on the same host.
	trustedProxies := []string{"127.0.0.1/32", "::1/128"}
	if v := strings.TrimSpace(os.Getenv("PDI_TRUSTED_PROXIES")); v != "" {
		trustedProxies = nil
		for _, p := range strings.Split(v, ",") {
			if p = strings.TrimSpace(p); p != "" {
				trustedProxies = append(trustedProxies, p)
			}
		}
	}
	if err := gateway.ConfigureClientIP(r, trustedProxies); err != nil {
		return fmt.Errorf("serve: trusted proxies %v: %w", trustedProxies, err)
	}
	cfDesc, err := gateway.CloudflareRangesFromEnv()
	if err != nil {
		return fmt.Errorf("serve: %s: %w", gateway.EnvCloudflareRanges, err)
	}
	fmt.Printf("  client ip: trusted proxies %v; CF-Connecting-IP honoured only from Cloudflare (%s)\n", trustedProxies, cfDesc)

	r.Use(gateway.SecurityHeaders())
	r.Use(gateway.CORS(gateway.CORSConfig{AllowOrigins: corsOrigins()}))

	v1 := r.Group("/v1")
	policyGroup := v1.Group("/policy")
	plugin.RegisterRoutes(policyGroup)

	// Grounded chat over the LIVE database (2026-08-08). The structured lane
	// (/chat/query, /chat/schema) needs no model. The natural-language lane
	// (POST /chat) is mounted only when PDI_POLICY_CHAT=on, a daily budget
	// is set in PDI_POLICY_CHAT_DAILY_BUDGET_USD, and a planner is configured.
	if chatPlugin, err := gateway.NewChatPluginFromStore(ctx, s, 0); err != nil {
		fmt.Printf("  grounded-chat: snapshot unavailable (%v) — /v1/policy/chat not mounted\n", err)
	} else {
		if nlBudget, why := policyChatBudgetFromEnv(); nlBudget != nil {
			chatPlugin.EnableNaturalLanguage(nlBudget)
		} else {
			fmt.Printf("  grounded-chat: natural-language lane off (%s)\n", why)
		}
		chatPlugin.RegisterRoutes(policyGroup)
		lane := "structured queries only"
		if chatPlugin.NaturalLanguageMounted() {
			lane = "structured queries + natural language (budgeted)"
		}
		fmt.Printf("  grounded-chat: mounted at /v1/policy/chat — %s, live-DB snapshot, 5m TTL\n", lane)
	}

	// Liveness check — always returns 200.
	gateway.GetHead(r, "/health", healthHandler)

	// Readiness check — verifies database connectivity.
	gateway.GetHead(r, "/readyz", func(c *gin.Context) {
		pingCtx, pingCancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
		defer pingCancel()
		if err := s.Ping(pingCtx); err != nil {
			fmt.Printf("readyz: ping failed: %v\n", err)
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not ready", "error": "The database is not reachable.", "code": gateway.CodeUnavailable})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ready"})
	})

	// Chat proxy — forward /v1/chat to the Dojo Gateway. The server builds
	// the upstream request itself (see newChatProxyHandler).
	gatewayURL := os.Getenv("DOJO_GATEWAY_URL")
	if gatewayURL == "" {
		gatewayURL = "http://localhost:7340"
	}
	gwTarget := strings.TrimRight(gatewayURL, "/")

	// Service credential for the upstream Gateway. Never log the value.
	gwToken := strings.TrimSpace(os.Getenv("DOJO_GATEWAY_TOKEN"))

	up, upWarnings := chatUpstreamFromEnv()
	for _, w := range upWarnings {
		fmt.Printf("  chat: %s\n", w)
	}

	// Cost cap. /v1/chat is public and unauthenticated, so the only thing
	// bounding model spend is this ledger. See pkg/gateway/chatbudget.go.
	// The output estimate is never below the longest reply the Gateway can
	// return. The Gateway ignores the max_tokens PDI sends and caps replies
	// at gatewayReplyCeilingTokens (2048), so that, not max_tokens, is the
	// most a reply can cost.
	chatCfg, budgetWarnings := gateway.ChatBudgetConfigFromEnv()
	for _, w := range budgetWarnings {
		fmt.Printf("  chat budget: %s\n", w)
	}
	if out := admissionOutputTokens(up.MaxTokens); chatCfg.EstimatedOutputTokens < out {
		chatCfg.EstimatedOutputTokens = out
	}
	chatBudget := gateway.NewChatBudget(chatCfg)

	r.POST("/v1/chat", newChatProxyHandler(gwTarget, gwToken, &http.Client{Timeout: 3 * time.Minute}, chatBudget, up))
	authState := "no credential — DOJO_GATEWAY_TOKEN unset, chat returns 503"
	if gwToken != "" {
		authState = "service credential configured (DOJO_GATEWAY_TOKEN)"
	}
	fmt.Printf("  chat:     /v1/chat → %s/v1/chat [%s] model %s/%s, sends max_tokens %d (the Gateway ignores it and caps replies at %d tokens; admission prices %d)\n",
		gwTarget, authState, up.Provider, up.Model, up.MaxTokens, gatewayReplyCeilingTokens, chatCfg.EstimatedOutputTokens)
	fmt.Printf("  budget:   $%.2f/day ≈ %d exchanges @ $%.4f · per client $%.4f ≈ %d exchanges · resets 00:00 UTC · in-memory (a restart clears the day's tally)\n",
		chatCfg.DailyBudgetUSD, chatCfg.ExchangesPerDay(), chatCfg.ReferenceExchangeUSD(),
		chatCfg.PerClientDailyUSD(), chatCfg.ExchangesPerClientPerDay())

	// Pages, /es pages, root files, /static and the 404 handler.
	// The county table gives each county page its own head and sitemap
	// entry. It is read once here (a restart picks up a reload); if the read
	// fails, every county keeps the generic head and serve goes on.
	counties := loadCountyTable(ctx, s)
	briefs := loadCountyBriefs(ctx, s, counties)
	if err := gateway.RegisterSite(r, feFS, gateway.SiteOptions{LastModified: buildTime(), Counties: counties, CountyBriefs: briefs}); err != nil {
		return fmt.Errorf("serve: %w", err)
	}

	addr := net.JoinHostPort(host, strconv.Itoa(port))
	srv := &http.Server{
		Addr:         addr,
		Handler:      gateway.PermanentHEADRedirects(r),
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 0, // disabled for SSE streams
	}

	// Graceful shutdown.
	//
	// The drain must be WAITED ON, not merely started. ListenAndServe returns
	// http.ErrServerClosed the instant Shutdown begins, so a fire-and-forget
	// goroutine lets runServe return, main exit, and the process die with
	// every in-flight request still open — measured at 0.2s, i.e. no drain at
	// all. That is what severed a 36-second chat request mid-answer during a
	// deploy on 2026-08-08: Caddy saw EOF from the upstream and returned the
	// 502 whose Cloudflare error page the chat UI then reported. The `drained`
	// channel below is the whole fix.
	//
	// The window is sized to real work, not to a round number: chat proxies
	// to the Gateway have been measured at 12–36s, and the analysis runner's
	// bootstrap passes are comparable. systemd's TimeoutStopSec on this unit
	// is 90s, so 45s drains honestly and still exits well before SIGKILL. An
	// idle server is unaffected — Shutdown returns as soon as connections are
	// idle, so ordinary deploys stay as fast as they were.
	const shutdownDrain = 45 * time.Second

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	drained := make(chan struct{})
	go func() {
		<-sigCh
		fmt.Printf("\nshutting down: draining in-flight requests (up to %s)...\n", shutdownDrain)
		shutCtx, shutCancel := context.WithTimeout(context.Background(), shutdownDrain)
		defer shutCancel()
		if err := srv.Shutdown(shutCtx); err != nil {
			// Deadline hit: say so. A request cut here is a real cut, and an
			// operator reading a 502 later deserves this line in the journal.
			fmt.Printf("drain deadline reached after %s; closing remaining connections: %v\n", shutdownDrain, err)
		} else {
			fmt.Println("drain complete; no requests were interrupted")
		}
		close(drained)
	}()

	fmt.Printf("pdi serving on %s\n", addr)
	fmt.Printf("  frontend: http://%s/\n", addr)
	fmt.Printf("  API:      http://%s/v1/policy/\n", addr)
	fmt.Printf("  health:   http://%s/health\n", addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("serve: %w", err)
	}
	// ErrServerClosed means the signal goroutine called Shutdown, so it is
	// running and will close this channel. Blocking here is what keeps the
	// process — and the deferred store.Close() and context cancel below it —
	// alive until the drain finishes.
	<-drained
	return nil
}

const (
	// maxChatRequestBytes caps the /v1/chat body (contract 9c): room for a
	// full-size prompt after JSON escaping.
	maxChatRequestBytes = 262144

	// maxChatPromptRunes caps system_prompt (contract 9c). Above it the
	// request is refused with 413 prompt_too_large; it is never truncated.
	maxChatPromptRunes = 65536

	// maxSettleBodyBytes caps how much of the upstream response is buffered in
	// order to read its usage block. Chat replies are single-digit KB;
	// anything larger is streamed straight through and settled at the
	// pre-estimate rather than held in memory.
	maxSettleBodyBytes = 1 << 20 // 1 MiB
)

// chatClientRequest is everything the server reads from a /v1/chat body
// (contract 9c). Any other field the client sends (model, provider, stream,
// max_tokens, user_id, workspace_root, ...) is ignored.
type chatClientRequest struct {
	Message      string `json:"message"`
	SessionID    string `json:"session_id"`
	SystemPrompt string `json:"system_prompt"`
}

// chatUpstreamRequest is the body PDI sends to the Gateway. It is built on
// the server: provider, model, stream and max_tokens come from server
// config, never from the caller.
type chatUpstreamRequest struct {
	Message      string `json:"message"`
	SessionID    string `json:"session_id,omitempty"`
	SystemPrompt string `json:"system_prompt,omitempty"`
	Provider     string `json:"provider"`
	Model        string `json:"model"`
	Stream       bool   `json:"stream"`
	MaxTokens    int    `json:"max_tokens"`
}

// buildUpstreamChatBody re-encodes a client request with the server's pin.
func buildUpstreamChatBody(in chatClientRequest, up chatUpstream) ([]byte, error) {
	return json.Marshal(chatUpstreamRequest{
		Message:      in.Message,
		SessionID:    in.SessionID,
		SystemPrompt: in.SystemPrompt,
		Provider:     up.Provider,
		Model:        up.Model,
		Stream:       false,
		MaxTokens:    up.MaxTokens,
	})
}

// isDialError reports whether err means the Gateway was never reached (no
// TCP connection), as opposed to a connection that was made and then lost
// or cancelled. Only the former is free: once the request is on the wire a
// model may be running.
func isDialError(err error) bool {
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	var dnsErr *net.DNSError
	return errors.As(err, &dnsErr)
}

// newChatProxyHandler builds the /v1/chat proxy handler.
//
// It is a constructor rather than an inline closure so the auth behaviour can be
// exercised against a stub upstream without standing up Postgres.
//
// The upstream request is built here (contract 5/9c): the body is decoded,
// only message, session_id and system_prompt are kept, and provider, model,
// stream:false and max_tokens come from up. Before, the client's body went
// upstream verbatim with PDI's credential, so a caller could pick any model
// or stream while the budget priced everything at DeepSeek's rate.
//
// Credential precedence:
//  1. An inbound client `Authorization` header, forwarded verbatim (PDI never
//     inspects or stores it; the Gateway is the only validator).
//  2. The DOJO_GATEWAY_TOKEN service credential — the anonymous-visitor path.
//  3. Neither: 503 without calling upstream.
//
// Spend control: every admitted request reserves a cost estimate computed
// from the rebuilt body and the Gateway's reply ceiling, and settles against the
// Gateway's reported usage afterwards. The budget applies to ALL requests,
// including ones carrying an inbound Authorization header. A request that was
// sent and then abandoned (the visitor hung up) books the estimate: the
// Gateway may already be running the model. Only a failure to connect at all
// books nothing.
func newChatProxyHandler(gwTarget, gwToken string, client *http.Client, budget *gateway.ChatBudget, up chatUpstream) gin.HandlerFunc {
	if budget == nil {
		// A missing budget is a programming error, not a request to disable
		// the cap. Substitute the default rather than serving uncapped.
		budget = gateway.NewChatBudget(gateway.DefaultChatBudgetConfig())
	}
	if up.Provider == "" {
		up.Provider = defaultChatProvider
	}
	if up.Model == "" {
		up.Model = defaultChatModel
	}
	if up.MaxTokens <= 0 {
		up.MaxTokens = defaultChatMaxTokens
	}
	cfg := budget.Config()
	if out := admissionOutputTokens(up.MaxTokens); cfg.EstimatedOutputTokens < out {
		cfg.EstimatedOutputTokens = out
	}

	return func(c *gin.Context) {
		authz := strings.TrimSpace(c.GetHeader("Authorization"))
		if authz == "" && gwToken != "" {
			authz = "Bearer " + gwToken
		}
		if authz == "" {
			// 503, not 401: the visitor did nothing wrong — the server is
			// missing configuration. Checked before the budget on purpose.
			gateway.AbortError(c, http.StatusServiceUnavailable, gateway.CodeUnavailable,
				"Chat is not configured on this server.", nil)
			return
		}

		if c.Request.ContentLength > maxChatRequestBytes {
			gateway.AbortError(c, http.StatusRequestEntityTooLarge, gateway.CodeRequestTooLarge, "The request is too large.", nil)
			return
		}
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxChatRequestBytes)
		raw, err := io.ReadAll(c.Request.Body)
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				gateway.AbortError(c, http.StatusRequestEntityTooLarge, gateway.CodeRequestTooLarge, "The request is too large.", nil)
				return
			}
			gateway.AbortError(c, http.StatusBadRequest, gateway.CodeInvalidRequest, "The request body could not be read.", nil)
			return
		}
		var in chatClientRequest
		if err := json.Unmarshal(raw, &in); err != nil {
			gateway.AbortError(c, http.StatusBadRequest, gateway.CodeInvalidRequest, "The request body is not valid JSON.", nil)
			return
		}
		if strings.TrimSpace(in.Message) == "" {
			gateway.AbortError(c, http.StatusBadRequest, gateway.CodeInvalidRequest, "The message is empty.", nil)
			return
		}
		if utf8.RuneCountInString(in.SystemPrompt) > maxChatPromptRunes {
			gateway.AbortError(c, http.StatusRequestEntityTooLarge, gateway.CodePromptTooLarge, "The request is too large.", nil)
			return
		}
		body, err := buildUpstreamChatBody(in, up)
		if err != nil {
			gateway.AbortError(c, http.StatusInternalServerError, gateway.CodeInternal, "Something went wrong on the server.", err)
			return
		}

		// Admission: reserve the pessimistic cost of exactly what will be
		// sent, with the reply at the Gateway's real ceiling (see
		// gatewayReplyCeilingTokens; the max_tokens PDI sends is not enforced).
		clientKey, _ := gateway.ClientKey(c)
		estimate := cfg.EstimateRequestUSD(len(body))
		reservation, denial := budget.Reserve(clientKey, estimate)
		if denial != nil {
			denial.Abort(c)
			return
		}
		// Catch-all: any exit path that does not settle explicitly (including a
		// panic unwinding into gin.Recovery) books the conservative estimate.
		// Settle is idempotent, so the explicit calls below win.
		defer reservation.Settle(estimate)

		proxyReq, err := http.NewRequestWithContext(c.Request.Context(), http.MethodPost,
			gwTarget+"/v1/chat", bytes.NewReader(body))
		if err != nil {
			reservation.Settle(0) // nothing left this process
			gateway.AbortError(c, http.StatusInternalServerError, gateway.CodeInternal, "Something went wrong on the server.", err)
			return
		}
		proxyReq.Header.Set("Content-Type", "application/json")
		proxyReq.Header.Set("Accept", "application/json")
		proxyReq.Header.Set("Authorization", authz)

		resp, err := client.Do(proxyReq)
		if err != nil {
			if isDialError(err) && c.Request.Context().Err() == nil {
				// Never connected: no model ran. Charging for it would let an
				// outage burn the day's budget.
				reservation.Settle(0)
			} else {
				// The request reached (or may have reached) the Gateway and
				// was then cancelled or lost — a visitor hanging up is the
				// common case. A model may be running: book the estimate.
				reservation.Settle(estimate)
			}
			gateway.AbortError(c, http.StatusBadGateway, "upstream_unreachable", "The chat service could not be reached.", err)
			return
		}
		defer resp.Body.Close()

		ok := resp.StatusCode >= 200 && resp.StatusCode <= 299

		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxSettleBodyBytes+1))
		if readErr != nil || len(respBody) > maxSettleBodyBytes {
			reservation.Settle(estimate)
			if !ok {
				writeUpstreamError(c, resp.StatusCode)
				return
			}
			c.DataFromReader(resp.StatusCode, resp.ContentLength, resp.Header.Get("Content-Type"),
				io.MultiReader(bytes.NewReader(respBody), resp.Body), nil)
			return
		}

		// Settlement. Real usage beats the guess whenever the Gateway reports
		// it; an unrecognised 2xx shape costs the estimate rather than nothing,
		// and a refusal (no usage) is decided before generation, so it is free.
		actual := estimate
		if promptTokens, completionTokens, found := gateway.UsageFromResponse(respBody); found {
			actual = cfg.CostUSD(promptTokens, completionTokens)
		} else if !ok {
			actual = 0
		}
		reservation.Settle(actual)

		if !ok {
			writeUpstreamError(c, resp.StatusCode)
			return
		}
		// A 2xx passes through byte for byte (contract 9c: content unchanged).
		contentType := resp.Header.Get("Content-Type")
		if contentType == "" {
			contentType = "application/json"
		}
		c.Data(resp.StatusCode, contentType, respBody)
	}
}

// writeUpstreamError answers a non-2xx Gateway reply in PDI's own error shape
// (contract 9c), keeping the status so the page can explain it (401/403: the
// server's credential was refused; 429: busy). The Gateway's body is not
// passed on.
func writeUpstreamError(c *gin.Context, status int) {
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		gateway.AbortError(c, status, "upstream_auth", "The chat service did not accept this server's credential.", nil)
	case status == http.StatusTooManyRequests:
		gateway.AbortError(c, status, "upstream_busy", "The chat service is busy. Try again in a minute.", nil)
	case status >= 400 && status <= 599:
		gateway.AbortError(c, status, "upstream_error", "The chat service could not answer this request.", nil)
	default:
		gateway.AbortError(c, http.StatusBadGateway, "upstream_error", "The chat service could not answer this request.", nil)
	}
}

// corsOrigins is the POST origin allowlist: the site's own origins, local
// development on any port, and CORS_ORIGINS (comma-separated).
func corsOrigins() []string {
	origins := []string{
		"https://policydatainfrastructure.com",
		"https://www.policydatainfrastructure.com",
		"https://api.policydatainfrastructure.com",
		"http://localhost:*",
		"http://127.0.0.1:*",
	}
	for _, o := range strings.Split(os.Getenv("CORS_ORIGINS"), ",") {
		if o = strings.TrimSpace(o); o != "" {
			origins = append(origins, o)
		}
	}
	return origins
}

// policyChatBudgetFromEnv returns the budget for the natural-language lane,
// or nil with the reason it stays off. The lane needs PDI_POLICY_CHAT=on AND
// a positive PDI_POLICY_CHAT_DAILY_BUDGET_USD. Token prices default to a
// conservative frontier-model rate ($3 in / $15 out per million) and can be
// set with PDI_POLICY_CHAT_PROMPT_USD_PER_TOKEN and
// PDI_POLICY_CHAT_COMPLETION_USD_PER_TOKEN.
func policyChatBudgetFromEnv() (*gateway.ChatBudget, string) {
	if !strings.EqualFold(strings.TrimSpace(os.Getenv("PDI_POLICY_CHAT")), "on") {
		return nil, "PDI_POLICY_CHAT is not on"
	}
	daily, err := strconv.ParseFloat(strings.TrimSpace(os.Getenv("PDI_POLICY_CHAT_DAILY_BUDGET_USD")), 64)
	if err != nil || daily <= 0 || daily != daily {
		return nil, "PDI_POLICY_CHAT_DAILY_BUDGET_USD is not a positive number"
	}
	cfg := gateway.DefaultChatBudgetConfig()
	cfg.DailyBudgetUSD = daily
	cfg.PromptUSDPerToken = 0.000003
	cfg.CompletionUSDPerToken = 0.000015
	cfg.EstimatedOutputTokens = 1500
	if v, err := strconv.ParseFloat(os.Getenv("PDI_POLICY_CHAT_PROMPT_USD_PER_TOKEN"), 64); err == nil && v > 0 {
		cfg.PromptUSDPerToken = v
	}
	if v, err := strconv.ParseFloat(os.Getenv("PDI_POLICY_CHAT_COMPLETION_USD_PER_TOKEN"), 64); err == nil && v > 0 {
		cfg.CompletionUSDPerToken = v
	}
	return gateway.NewChatBudget(cfg), ""
}

// buildTime is the Last-Modified for static files: version.Date when the
// build stamped it (RFC 3339), otherwise zero, which omits the header. The
// executable's mtime is not used: reproducible builds set it to 1970.
func buildTime() time.Time {
	if t, err := time.Parse(time.RFC3339, version.Date); err == nil {
		return t.UTC()
	}
	return time.Time{}
}

// healthHandler is the liveness response. "status" stays "ok" for existing
// monitors; version/commit (injected via -ldflags, "dev"/"unknown" otherwise)
// let deploy claims be verified from outside.
func healthHandler(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":  "ok",
		"version": version.Version,
		"commit":  version.Commit,
	})
}

// loadCountyTable reads Wisconsin's counties for the server-written county
// heads (contract W2, seams S8 and S15). It returns nil, after one log line,
// when the read fails or finds nothing, so the pages keep the generic head.
func loadCountyTable(ctx context.Context, s store.Store) map[string]gateway.CountyInfo {
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := s.QueryGeographies(qctx, store.GeoQuery{Level: geo.County, StateFIPS: "55", Limit: 100})
	if err != nil {
		fmt.Printf("  counties: could not read the county table (%v); county pages keep the generic head\n", err)
		return nil
	}
	m := map[string]gateway.CountyInfo{}
	for _, g := range rows {
		if len(g.GEOID) != 5 || strings.TrimSpace(g.Name) == "" {
			continue
		}
		m[g.GEOID] = gateway.CountyInfo{Name: g.Name, Population: int64(g.Population)}
	}
	if len(m) == 0 {
		fmt.Println("  counties: the county table is empty; county pages keep the generic head")
		return nil
	}
	fmt.Printf("  counties: %d county heads\n", len(m))
	return m
}

// loadCountyBriefs reads, once at startup, which counties of the table have
// a brief: some stored analysis with scope_level county and that county as
// scope_geoid, the rule narrative.html uses. Their /narrative?geoid= pages
// get a head naming the brief. A brief stored after startup gets its head
// at the next restart; until then the generic head (never a false one). On
// error it returns nil, and every brief page keeps the generic head.
func loadCountyBriefs(ctx context.Context, s store.Store, counties map[string]gateway.CountyInfo) map[string]bool {
	if len(counties) == 0 {
		return nil
	}
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	list, err := s.ListAnalyses(qctx)
	if err != nil {
		fmt.Printf("  briefs: could not list analyses (%v); brief pages keep the generic head\n", err)
		return nil
	}
	m := map[string]bool{}
	for _, a := range list {
		if a.ScopeLevel != "county" {
			continue
		}
		if _, ok := counties[a.ScopeGEOID]; ok {
			m[a.ScopeGEOID] = true
		}
	}
	fmt.Printf("  briefs: %d county brief heads\n", len(m))
	return m
}
