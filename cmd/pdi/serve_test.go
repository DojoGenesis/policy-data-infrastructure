package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	"github.com/DojoGenesis/policy-data-infrastructure/pkg/gateway"
	"github.com/DojoGenesis/policy-data-infrastructure/pkg/store"
)

// ── harness ─────────────────────────────────────────────────────────────────

// stubGateway stands in for the Dojo Gateway. It records what it was sent and
// replies with whatever the test asked for, so the proxy's header logic and its
// metering can both be exercised without a real upstream or a database.
type stubGateway struct {
	server *httptest.Server

	calls    int
	lastAuth string
	lastBody string

	status int
	body   string
	ctype  string
}

func newStubGateway(t *testing.T) *stubGateway {
	t.Helper()
	s := &stubGateway{
		status: http.StatusOK,
		body:   `{"type":"text","content":"an answer","usage":{"InputTokens":6894,"OutputTokens":637,"TotalTokens":7531}}`,
		ctype:  "application/json",
	}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf, _ := io.ReadAll(r.Body)
		s.calls++
		s.lastAuth = r.Header.Get("Authorization")
		s.lastBody = string(buf)
		w.Header().Set("Content-Type", s.ctype)
		w.WriteHeader(s.status)
		_, _ = w.Write([]byte(s.body))
	}))
	t.Cleanup(s.server.Close)
	return s
}

// newChatRouter wires the handler exactly as runServe does, including the
// narrowed trusted-proxy set that makes ClientIP meaningful.
func newChatRouter(t *testing.T, gwTarget, gwToken string, budget *gateway.ChatBudget) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	if err := gateway.ConfigureClientIP(r, []string{"127.0.0.1/32", "::1/128"}); err != nil {
		t.Fatal(err)
	}
	r.POST("/v1/chat", newChatProxyHandler(gwTarget, gwToken, &http.Client{Timeout: 10 * time.Second}, budget, chatUpstream{}))
	return r
}

// testUpstream is what newChatProxyHandler pins when given a zero value.
var testUpstream = chatUpstream{Provider: defaultChatProvider, Model: defaultChatModel, MaxTokens: defaultChatMaxTokens}

// testCfg is the budget config the handler actually prices with: the output
// estimate is raised to the Gateway's reply ceiling (it ignores max_tokens).
func testCfg(cfg gateway.ChatBudgetConfig) gateway.ChatBudgetConfig {
	if cfg.EstimatedOutputTokens < gatewayReplyCeilingTokens {
		cfg.EstimatedOutputTokens = gatewayReplyCeilingTokens
	}
	return cfg
}

// upstreamLen is the size of the body the handler sends for a client body.
func upstreamLen(t *testing.T, clientBody string) int {
	t.Helper()
	var in chatClientRequest
	if err := json.Unmarshal([]byte(clientBody), &in); err != nil {
		t.Fatal(err)
	}
	b, err := buildUpstreamChatBody(in, testUpstream)
	if err != nil {
		t.Fatal(err)
	}
	return len(b)
}

// chatBody returns a request body of roughly the size the live frontend sends:
// a ~24,800-char system prompt rebuilt on every message.
func chatBody(promptChars int) string {
	return `{"message":"hi","system_prompt":"` + strings.Repeat("x", promptChars) + `","stream":false}`
}

func postChat(r *gin.Engine, clientIP, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.RemoteAddr = "127.0.0.1:40000" // Caddy on loopback, as in production
	if clientIP != "" {
		// As production delivers it: Cloudflare sets CF-Connecting-IP and
		// Caddy appends the Cloudflare edge it saw to X-Forwarded-For.
		req.Header.Set("CF-Connecting-IP", clientIP)
		req.Header.Set("X-Forwarded-For", clientIP+", 173.245.48.5")
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func decodeError(t *testing.T, w *httptest.ResponseRecorder) gateway.ErrorResponse {
	t.Helper()
	var e gateway.ErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &e); err != nil {
		t.Fatalf("body is not a PDI ErrorResponse: %v (%s)", err, w.Body.String())
	}
	return e
}

// ── existing behaviour must survive ─────────────────────────────────────────

func TestChatProxyUnconfiguredReturns503(t *testing.T) {
	stub := newStubGateway(t)
	r := newChatRouter(t, stub.server.URL, "", gateway.NewChatBudget(gateway.DefaultChatBudgetConfig()))

	w := postChat(r, "203.0.113.1", chatBody(100))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", w.Code)
	}
	if stub.calls != 0 {
		t.Fatal("an unconfigured server must not call upstream")
	}
	if e := decodeError(t, w); e.Code != gateway.CodeUnavailable || e.Error == "" {
		t.Fatalf("503 must use the contract error shape: %+v", e)
	}
	if strings.Contains(w.Body.String(), "DOJO_GATEWAY_TOKEN") || strings.Contains(w.Body.String(), "detail") {
		t.Fatalf("the 503 must not expose server configuration: %s", w.Body.String())
	}
}

// The 503 path must win over the budget: a server that cannot call upstream
// never spends, so 429 would point the operator at the wrong knob.
func TestUnconfiguredBeatsExhaustedBudget(t *testing.T) {
	stub := newStubGateway(t)
	cfg := gateway.DefaultChatBudgetConfig()
	cfg.DailyBudgetUSD = 0.0000001
	r := newChatRouter(t, stub.server.URL, "", gateway.NewChatBudget(cfg))

	if w := postChat(r, "203.0.113.1", chatBody(100)); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503 even with the budget exhausted", w.Code)
	}
}

func TestChatProxyUsesServiceCredential(t *testing.T) {
	stub := newStubGateway(t)
	r := newChatRouter(t, stub.server.URL, "svc-token", gateway.NewChatBudget(gateway.DefaultChatBudgetConfig()))

	if w := postChat(r, "203.0.113.1", chatBody(100)); w.Code != http.StatusOK {
		t.Fatalf("status %d, want 200", w.Code)
	}
	if stub.lastAuth != "Bearer svc-token" {
		t.Fatalf("upstream saw Authorization %q", stub.lastAuth)
	}
}

func TestInboundAuthorizationWins(t *testing.T) {
	stub := newStubGateway(t)
	r := newChatRouter(t, stub.server.URL, "svc-token", gateway.NewChatBudget(gateway.DefaultChatBudgetConfig()))

	req := httptest.NewRequest(http.MethodPost, "/v1/chat", strings.NewReader(chatBody(100)))
	req.Header.Set("Authorization", "Bearer visitor-token")
	req.RemoteAddr = "127.0.0.1:40000"
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status %d, want 200", w.Code)
	}
	if stub.lastAuth != "Bearer visitor-token" {
		t.Fatalf("the visitor's credential was not forwarded verbatim: %q", stub.lastAuth)
	}
}

// An inbound credential does not buy an exemption from the ledger — that would
// be a bypass anyone could trigger by sending a header.
func TestInboundAuthorizationIsStillMetered(t *testing.T) {
	stub := newStubGateway(t)
	b := gateway.NewChatBudget(gateway.DefaultChatBudgetConfig())
	r := newChatRouter(t, stub.server.URL, "svc-token", b)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat", strings.NewReader(chatBody(24800)))
	req.Header.Set("Authorization", "Bearer visitor-token")
	req.RemoteAddr = "127.0.0.1:40000"
	r.ServeHTTP(httptest.NewRecorder(), req)

	if b.Snapshot().SpentUSD <= 0 {
		t.Fatal("a request carrying an inbound Authorization header was not metered")
	}
}

// ── budget behaviour ────────────────────────────────────────────────────────

func TestUnderBudgetPasses(t *testing.T) {
	stub := newStubGateway(t)
	b := gateway.NewChatBudget(gateway.DefaultChatBudgetConfig())
	r := newChatRouter(t, stub.server.URL, "svc-token", b)

	w := postChat(r, "203.0.113.1", chatBody(24800))
	if w.Code != http.StatusOK {
		t.Fatalf("status %d, want 200: %s", w.Code, w.Body.String())
	}
	if w.Body.String() != stub.body {
		t.Fatalf("upstream body was not passed through: %s", w.Body.String())
	}
	if stub.calls != 1 {
		t.Fatalf("upstream called %d times", stub.calls)
	}
}

// Settlement must use the Gateway's reported usage, not the admission guess.
func TestSettlementUsesActualUsage(t *testing.T) {
	stub := newStubGateway(t)
	cfg := gateway.DefaultChatBudgetConfig()
	b := gateway.NewChatBudget(cfg)
	r := newChatRouter(t, stub.server.URL, "svc-token", b)

	body := chatBody(24800)
	estimate := testCfg(cfg).EstimateRequestUSD(upstreamLen(t, body))
	actual := cfg.CostUSD(6894, 637) // exactly what the stub reports

	if w := postChat(r, "203.0.113.1", body); w.Code != http.StatusOK {
		t.Fatalf("status %d", w.Code)
	}

	spent := b.Snapshot().SpentUSD
	if diff := spent - actual; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("settled $%.8f, want the reported usage cost $%.8f (estimate was $%.8f)", spent, actual, estimate)
	}
	if estimate <= actual {
		t.Fatalf("the test is not proving anything: estimate $%.8f should exceed actual $%.8f", estimate, actual)
	}
	if r := b.Snapshot().ReservedUSD; r != 0 {
		t.Fatalf("the hold was not released: $%.8f still reserved", r)
	}
}

// A 2xx with no usage block keeps the conservative estimate rather than
// silently metering it as free.
func TestMissingUsageKeepsTheEstimate(t *testing.T) {
	stub := newStubGateway(t)
	stub.body = `{"type":"text","content":"an answer"}`
	cfg := gateway.DefaultChatBudgetConfig()
	b := gateway.NewChatBudget(cfg)
	r := newChatRouter(t, stub.server.URL, "svc-token", b)

	body := chatBody(24800)
	postChat(r, "203.0.113.1", body)

	want := testCfg(cfg).EstimateRequestUSD(upstreamLen(t, body))
	if got := b.Snapshot().SpentUSD; got < want-1e-9 || got > want+1e-9 {
		t.Fatalf("settled $%.8f, want the estimate $%.8f", got, want)
	}
}

// A Gateway refusal costs nothing: no model ran.
func TestUpstreamErrorCostsNothing(t *testing.T) {
	stub := newStubGateway(t)
	stub.status = http.StatusUnauthorized
	stub.body = `{"error":"unauthorized","success":false}`
	b := gateway.NewChatBudget(gateway.DefaultChatBudgetConfig())
	r := newChatRouter(t, stub.server.URL, "svc-token", b)

	w := postChat(r, "203.0.113.1", chatBody(24800))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status %d, want the upstream 401 status kept", w.Code)
	}
	if e := decodeError(t, w); e.Code != "upstream_auth" || strings.Contains(w.Body.String(), "success") {
		t.Fatalf("a non-2xx reply must be wrapped in PDI's error shape, got %s", w.Body.String())
	}
	if spent := b.Snapshot().SpentUSD; spent != 0 {
		t.Fatalf("an upstream refusal was billed $%.8f", spent)
	}
}

// An unreachable Gateway must not burn the day's budget — otherwise an outage
// locks chat out for hours after the Gateway comes back.
func TestUnreachableGatewayCostsNothing(t *testing.T) {
	b := gateway.NewChatBudget(gateway.DefaultChatBudgetConfig())
	r := newChatRouter(t, "http://127.0.0.1:1", "svc-token", b)

	w := postChat(r, "203.0.113.1", chatBody(1000))
	if w.Code != http.StatusBadGateway {
		t.Fatalf("status %d, want 502", w.Code)
	}
	if e := decodeError(t, w); e.Code != "upstream_unreachable" || strings.Contains(w.Body.String(), "127.0.0.1") {
		t.Fatalf("the 502 must be plain, without the dial error text: %s", w.Body.String())
	}
	if spent := b.Snapshot().SpentUSD; spent != 0 {
		t.Fatalf("an unreachable gateway was billed $%.8f", spent)
	}
	if reserved := b.Snapshot().ReservedUSD; reserved != 0 {
		t.Fatalf("the hold leaked: $%.8f still reserved", reserved)
	}
}

func TestOverBudgetReturns429(t *testing.T) {
	stub := newStubGateway(t)
	cfg := gateway.DefaultChatBudgetConfig()
	cfg.ClientDailyShare = 1.0 // isolate the daily cap
	b := gateway.NewChatBudget(cfg)
	r := newChatRouter(t, stub.server.URL, "svc-token", b)

	body := chatBody(24800)
	var last *httptest.ResponseRecorder
	for i := 0; i < cfg.ExchangesPerDay()+50; i++ {
		last = postChat(r, "203.0.113.1", body)
		if last.Code == http.StatusTooManyRequests {
			break
		}
		if last.Code != http.StatusOK {
			t.Fatalf("unexpected status %d: %s", last.Code, last.Body.String())
		}
	}

	if last.Code != http.StatusTooManyRequests {
		t.Fatalf("the budget was never enforced; final status %d", last.Code)
	}
	callsAtRefusal := stub.calls

	e := decodeError(t, last)
	if e.Error == "" || e.Code != gateway.CodeBudgetExhausted {
		t.Fatalf("the refusal must explain itself in the contract shape: %+v", e)
	}
	if !strings.Contains(e.Error, "resets at") {
		t.Fatalf("the refusal must say when the budget resets: %q", e.Error)
	}
	if !strings.Contains(e.Error, "No request was sent upstream") {
		t.Fatalf("the refusal must be explicit that nothing was forwarded: %q", e.Error)
	}
	if last.Header().Get("Retry-After") == "" {
		t.Fatal("missing Retry-After header")
	}

	// Refusing must be cheap and must not reach the Gateway.
	if w := postChat(r, "203.0.113.1", body); w.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d on a second refusal", w.Code)
	}
	if stub.calls != callsAtRefusal {
		t.Fatal("a refused request was still forwarded upstream")
	}

	if spent := b.Snapshot().SpentUSD; spent > cfg.DailyBudgetUSD {
		t.Fatalf("spent $%.4f against a $%.2f cap", spent, cfg.DailyBudgetUSD)
	}
}

// One actor is stopped long before the day's budget is gone, and everyone else
// keeps working.
func TestPerClientLimitTriggersIndependently(t *testing.T) {
	stub := newStubGateway(t)
	cfg := gateway.DefaultChatBudgetConfig()
	b := gateway.NewChatBudget(cfg)
	r := newChatRouter(t, stub.server.URL, "svc-token", b)

	body := chatBody(24800)
	greedy := 0
	var refusal *httptest.ResponseRecorder
	for i := 0; i < cfg.ExchangesPerDay(); i++ {
		w := postChat(r, "203.0.113.9", body)
		if w.Code == http.StatusTooManyRequests {
			refusal = w
			break
		}
		greedy++
	}

	if refusal == nil {
		t.Fatal("one client drained the whole day without being stopped")
	}
	if greedy > cfg.ExchangesPerDay()/10 {
		t.Fatalf("one client got %d of the day's %d exchanges", greedy, cfg.ExchangesPerDay())
	}
	if e := decodeError(t, refusal); !strings.Contains(e.Error, "client") {
		t.Fatalf("the refusal should name the per-client cap: %+v", e)
	}

	// The day still has plenty left, and a different visitor is unaffected.
	if spent := b.Snapshot().SpentUSD; spent > cfg.DailyBudgetUSD*0.25 {
		t.Fatalf("one client spent $%.4f of the $%.2f day", spent, cfg.DailyBudgetUSD)
	}
	if w := postChat(r, "203.0.113.10", body); w.Code != http.StatusOK {
		t.Fatalf("a second client got %d because of the first: %s", w.Code, w.Body.String())
	}
}

// Distinct clients are metered separately — the whole point of the key.
func TestClientsAreBucketedByIP(t *testing.T) {
	stub := newStubGateway(t)
	b := gateway.NewChatBudget(gateway.DefaultChatBudgetConfig())
	r := newChatRouter(t, stub.server.URL, "svc-token", b)

	for i := 0; i < 3; i++ {
		postChat(r, fmt.Sprintf("203.0.113.%d", i+1), chatBody(24800))
	}
	if n := b.Snapshot().Clients; n != 3 {
		t.Fatalf("%d client buckets, want 3", n)
	}
	if b.ClientSpentUSD("203.0.113.1") == 0 {
		t.Fatal("client spend was not attributed")
	}
}

// The counter rolls over at UTC midnight, end to end through the handler.
func TestBudgetRollsOverAtDayBoundary(t *testing.T) {
	stub := newStubGateway(t)
	cfg := gateway.DefaultChatBudgetConfig()
	cfg.ClientDailyShare = 1.0
	b := gateway.NewChatBudget(cfg)

	now := time.Date(2026, 7, 29, 22, 0, 0, 0, time.UTC)
	b.SetClock(func() time.Time { return now })
	r := newChatRouter(t, stub.server.URL, "svc-token", b)

	body := chatBody(24800)
	for i := 0; i < cfg.ExchangesPerDay()+50; i++ {
		if postChat(r, "203.0.113.1", body).Code == http.StatusTooManyRequests {
			break
		}
	}
	if w := postChat(r, "203.0.113.1", body); w.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d, expected the day to be exhausted", w.Code)
	}

	now = time.Date(2026, 7, 30, 0, 0, 1, 0, time.UTC)
	if w := postChat(r, "203.0.113.1", body); w.Code != http.StatusOK {
		t.Fatalf("status %d after the UTC day rolled over: %s", w.Code, w.Body.String())
	}
	if snap := b.Snapshot(); snap.Day != "2026-07-30" {
		t.Fatalf("ledger day is %q", snap.Day)
	}
}

// A nil budget is a programming error, not a way to run uncapped.
func TestNilBudgetStillCaps(t *testing.T) {
	stub := newStubGateway(t)
	r := newChatRouter(t, stub.server.URL, "svc-token", nil)

	body := chatBody(24800)
	saw429 := false
	for i := 0; i < gateway.DefaultChatBudgetConfig().ExchangesPerDay()+50; i++ {
		w := postChat(r, "203.0.113.1", body)
		if w.Code == http.StatusTooManyRequests {
			saw429 = true
			break
		}
	}
	if !saw429 {
		t.Fatal("a nil budget served uncapped")
	}
}

// The body cap is 262,144 bytes (contract 9c); it used to be 2 MiB. Changed
// on purpose: a 262,145-byte body is refused.
func TestOversizedRequestRefused(t *testing.T) {
	stub := newStubGateway(t)
	r := newChatRouter(t, stub.server.URL, "svc-token", gateway.NewChatBudget(gateway.DefaultChatBudgetConfig()))

	if maxChatRequestBytes != 262144 {
		t.Fatalf("maxChatRequestBytes = %d, contract 9c says 262144", maxChatRequestBytes)
	}
	// Exactly 262,145 bytes.
	base := chatBody(0)
	pad := maxChatRequestBytes + 1 - len(base)
	body := `{"message":"hi","system_prompt":"` + strings.Repeat("x", pad) + `","stream":false}`
	if len(body) != maxChatRequestBytes+1 {
		t.Fatalf("test body is %d bytes", len(body))
	}
	w := postChat(r, "203.0.113.1", body)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d, want 413", w.Code)
	}
	if e := decodeError(t, w); e.Code != gateway.CodeRequestTooLarge && e.Code != gateway.CodePromptTooLarge {
		t.Fatalf("code %q", e.Code)
	}
	if stub.calls != 0 {
		t.Fatal("an oversized body was forwarded upstream")
	}

	// A body just under the cap (escapes make it large without exceeding the
	// prompt's character cap) is accepted.
	ok := `{"message":"hi","system_prompt":"` + strings.Repeat(`\n`, 60000) + `"}`
	if len(ok) > maxChatRequestBytes {
		t.Fatalf("control body too big: %d", len(ok))
	}
	if w := postChat(r, "203.0.113.1", ok); w.Code != http.StatusOK {
		t.Fatalf("a body under the cap was refused: %d %s", w.Code, w.Body.String())
	}
}

// The system_prompt cap is 65,536 characters, counted in runes, refused with
// 413 prompt_too_large and never truncated (contract 9c).
func TestPromptCap(t *testing.T) {
	stub := newStubGateway(t)
	r := newChatRouter(t, stub.server.URL, "svc-token", gateway.NewChatBudget(gateway.DefaultChatBudgetConfig()))

	// 65,536 two-byte runes: 131 KB of UTF-8, still under the body cap.
	atCap := `{"message":"hola","system_prompt":"` + strings.Repeat("ñ", maxChatPromptRunes) + `"}`
	if w := postChat(r, "203.0.113.1", atCap); w.Code != http.StatusOK {
		t.Fatalf("a prompt of exactly %d characters was refused: %d %s", maxChatPromptRunes, w.Code, w.Body.String())
	}
	var sent chatUpstreamRequest
	if err := json.Unmarshal([]byte(stub.lastBody), &sent); err != nil {
		t.Fatal(err)
	}
	if n := utf8.RuneCountInString(sent.SystemPrompt); n != maxChatPromptRunes {
		t.Fatalf("the prompt was altered on the way up: %d characters", n)
	}

	calls := stub.calls
	over := `{"message":"hola","system_prompt":"` + strings.Repeat("ñ", maxChatPromptRunes+1) + `"}`
	w := postChat(r, "203.0.113.1", over)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d for %d characters, want 413", w.Code, maxChatPromptRunes+1)
	}
	e := decodeError(t, w)
	if e.Code != gateway.CodePromptTooLarge || e.Error != "The request is too large." {
		t.Fatalf("want 413 prompt_too_large in the frozen wording, got %+v", e)
	}
	if stub.calls != calls {
		t.Fatal("an over-cap prompt was forwarded")
	}
}

// A body over both caps is refused by the request cap first: 413
// request_too_large (not prompt_too_large), nothing forwarded upstream. The
// prompt is 65,537 six-byte JSON escapes (about 393 KB on the wire), so it
// exceeds the 262,144-byte body cap and, decoded, the 65,536-character
// prompt cap.
func TestPromptCapOrdering(t *testing.T) {
	stub := newStubGateway(t)
	r := newChatRouter(t, stub.server.URL, "svc-token", gateway.NewChatBudget(gateway.DefaultChatBudgetConfig()))
	body := `{"message":"hola","system_prompt":"` + strings.Repeat(`\u0001`, maxChatPromptRunes+1) + `"}`
	if len(body) <= maxChatRequestBytes {
		t.Fatalf("fixture body is %d bytes, must exceed %d", len(body), maxChatRequestBytes)
	}
	calls := stub.calls
	w := postChat(r, "203.0.113.1", body)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d, want 413", w.Code)
	}
	if e := decodeError(t, w); e.Code != gateway.CodeRequestTooLarge {
		t.Fatalf("code %q, want %q (the request cap answers before the prompt cap)", e.Code, gateway.CodeRequestTooLarge)
	}
	if stub.calls != calls {
		t.Fatal("an over-cap request was forwarded")
	}
}

// The server builds the upstream body: whatever model, provider, stream or
// max_tokens the caller sends, the Gateway sees the server's pin, and fields
// outside the contract never leave PDI.
func TestUpstreamBodyIsBuiltOnTheServer(t *testing.T) {
	stub := newStubGateway(t)
	r := newChatRouter(t, stub.server.URL, "svc-token", gateway.NewChatBudget(gateway.DefaultChatBudgetConfig()))

	body := `{"message":"hi","session_id":"s1","system_prompt":"be brief",` +
		`"model":"anthropic/claude-opus-4","provider":"anthropic","stream":true,"max_tokens":99999,` +
		`"user_id":"admin","workspace_root":"/etc"}`
	if w := postChat(r, "203.0.113.1", body); w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(stub.lastBody), &got); err != nil {
		t.Fatalf("upstream body is not JSON: %v (%s)", err, stub.lastBody)
	}
	want := map[string]any{
		"message": "hi", "session_id": "s1", "system_prompt": "be brief",
		"provider": "openrouter", "model": "deepseek/deepseek-v4-pro",
		"stream": false, "max_tokens": float64(1024),
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("upstream %s = %v, want %v", k, got[k], v)
		}
	}
	for _, k := range []string{"user_id", "workspace_root"} {
		if _, present := got[k]; present {
			t.Errorf("client field %s reached the Gateway", k)
		}
	}
	if len(got) != len(want) {
		t.Errorf("upstream body has extra fields: %v", got)
	}
}

// A visitor who hangs up after the request reached the Gateway is booked at
// the estimate, not at zero: the model may already be running.
func TestClientDisconnectBooksTheEstimate(t *testing.T) {
	received := make(chan struct{})
	release := make(chan struct{})
	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		close(received)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer gw.Close()
	defer close(release)

	cfg := gateway.DefaultChatBudgetConfig()
	b := gateway.NewChatBudget(cfg)
	r := newChatRouter(t, gw.URL, "svc-token", b)

	body := chatBody(24800)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/chat", strings.NewReader(body)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	req.RemoteAddr = "127.0.0.1:40000"

	done := make(chan struct{})
	go func() {
		r.ServeHTTP(httptest.NewRecorder(), req)
		close(done)
	}()
	<-received
	cancel()
	<-done

	want := testCfg(cfg).EstimateRequestUSD(upstreamLen(t, body))
	if got := b.Snapshot().SpentUSD; got < want-1e-9 || got > want+1e-9 {
		t.Fatalf("a disconnect was booked at $%.8f, want the estimate $%.8f", got, want)
	}
	if b.Snapshot().ReservedUSD != 0 {
		t.Fatal("the hold leaked")
	}
}

// A forged CF-Connecting-IP from a caller that did not come through
// Cloudflare must not mint a fresh budget bucket per request.
func TestForgedCFHeaderDoesNotMintBuckets(t *testing.T) {
	stub := newStubGateway(t)
	b := gateway.NewChatBudget(gateway.DefaultChatBudgetConfig())
	r := newChatRouter(t, stub.server.URL, "svc-token", b)

	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat", strings.NewReader(chatBody(100)))
		req.Header.Set("Content-Type", "application/json")
		// Direct hit through Caddy: Caddy replaced X-Forwarded-For with the
		// caller's own address because the caller is not Cloudflare.
		req.RemoteAddr = "127.0.0.1:40000"
		req.Header.Set("X-Forwarded-For", "198.51.100.7")
		req.Header.Set("CF-Connecting-IP", fmt.Sprintf("203.0.113.%d", i+1))
		r.ServeHTTP(httptest.NewRecorder(), req)
	}
	if n := b.Snapshot().Clients; n != 1 {
		t.Fatalf("%d buckets from one forging caller, want 1", n)
	}
	if b.ClientSpentUSD("198.51.100.7") == 0 {
		t.Fatal("the spend was not booked to the caller's own address")
	}
}

func TestHealthReportsVersionAndCommit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/health", healthHandler)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["status"] != "ok" {
		t.Errorf("status = %v, want ok", body["status"])
	}
	for _, k := range []string{"version", "commit"} {
		if s, _ := body[k].(string); s == "" {
			t.Errorf("%s missing or empty in %v", k, body)
		}
	}
}

// The server refuses the compiled-in development connection string when
// PDI_ENV=production, and only then.
func TestProductionRefusesDefaultDSN(t *testing.T) {
	t.Setenv("PDI_ENV", "production")
	if err := checkProductionDSN(defaultDB); err == nil {
		t.Fatal("production started on the default development DSN")
	}
	if err := checkProductionDSN("postgres://u@db.internal:5432/pdi"); err != nil {
		t.Fatalf("an explicit DSN was refused: %v", err)
	}
	t.Setenv("PDI_ENV", "")
	if err := checkProductionDSN(defaultDB); err != nil {
		t.Fatalf("local development must keep the default: %v", err)
	}
}

// HEAD /health answers 200 (it used to 404, so monitors saw the site down).
func TestHealthAnswersHEAD(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	gateway.GetHead(r, "/health", healthHandler)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodHead, "/health", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("HEAD /health = %d", w.Code)
	}
}

// The Dojo Gateway drops the max_tokens PDI sends and caps replies at 2048
// tokens, so admission must never price a reply below that ceiling.
func TestAdmissionPricesGatewayReplyCeiling(t *testing.T) {
	for _, tc := range []struct{ maxTokens, want int }{
		{defaultChatMaxTokens, gatewayReplyCeilingTokens},
		{1, gatewayReplyCeilingTokens},
		{4096, 4096},
	} {
		if got := admissionOutputTokens(tc.maxTokens); got != tc.want {
			t.Errorf("admissionOutputTokens(%d) = %d, want %d", tc.maxTokens, got, tc.want)
		}
	}
	if defaultChatMaxTokens >= gatewayReplyCeilingTokens {
		t.Fatalf("test assumes the default max_tokens (%d) is below the Gateway ceiling", defaultChatMaxTokens)
	}
}

// briefListStore answers ListAnalyses only (loadCountyBriefs calls nothing
// else).
type briefListStore struct {
	store.Store
	list []store.AnalysisSummary
	err  error
}

func (b *briefListStore) ListAnalyses(context.Context) ([]store.AnalysisSummary, error) {
	return b.list, b.err
}

// A county gets a brief head only from an analysis stored at county scope
// for a county of the table: a tract-level or state-level analysis, or one
// for a county not in the table, gives none.
func TestLoadCountyBriefsCountyScopeOnly(t *testing.T) {
	counties := map[string]gateway.CountyInfo{"55025": {Name: "Dane County"}, "55079": {Name: "Milwaukee County"}, "55001": {Name: "Adams County"}}
	s := &briefListStore{list: []store.AnalysisSummary{
		{ID: "a", ScopeLevel: "county", ScopeGEOID: "55025"},
		{ID: "b", ScopeLevel: "tract", ScopeGEOID: "55079"},
		{ID: "c", ScopeLevel: "state", ScopeGEOID: "55001"},
		{ID: "d", ScopeLevel: "county", ScopeGEOID: "55999"},
	}}
	got := loadCountyBriefs(context.Background(), s, counties)
	if len(got) != 1 || !got["55025"] {
		t.Errorf("briefs = %v, want only 55025", got)
	}
	if got := loadCountyBriefs(context.Background(), &briefListStore{err: fmt.Errorf("down")}, counties); got != nil {
		t.Errorf("a failed list must give nil, got %v", got)
	}
	if got := loadCountyBriefs(context.Background(), s, nil); got != nil {
		t.Errorf("no county table must give nil, got %v", got)
	}
}
