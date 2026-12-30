package worker

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func identityFixture() Execution {
	job := fixtureJob(time.Now().Add(time.Hour))
	v := fixtureConfig(*job.Config)
	resource := v.Model
	resource.ID = "tool-gateway"
	v.Resources = []Selection{{"MCP", resource, []string{"read"}}}
	job.Input.Resources = v.Resources
	v.Fences = append(v.Fences, BindingFence{resource, "tool-binding", 1})
	return Execution{Scope: fixtureScope, Job: job, Binding: fixtureBinding(*job.Claim, *job.Config), Config: v}
}

func TestWorkerIdentityProtocol(t *testing.T) {
	e := identityFixture()
	claim := taskClaim{"task1", "attempt1", "claim1", 1}
	now := time.Now().UTC()
	cert, roots := clientCertificate(t)
	type attempt struct {
		path, token, key string
		input, output    any
		status, code     int
	}
	target := runtimeTarget{ModelGateway, e.Config.Ref, nil}
	task := taskContext{"TASK", claim}
	fence := identityFence{claim, e.Config.Ref}
	issue := map[string]any{"execution_subject": "WORKER", "context": task, "target": target}
	receipt := delegationReceipt{"model-delegation", "WORKER", "model-test", "environment", task, target, []Ref{e.Config.Model}, now.Add(4 * time.Minute), "policy1"}
	exchange := map[string]any{"binding": fence, "delegation_ref": receipt.Ref, "mode": "EXCHANGE", "prior_credential_id": nil}
	renew := map[string]any{"binding": fence, "delegation_ref": receipt.Ref, "mode": "RENEW", "prior_credential_id": "credential1"}
	model := credentialReceipt{"credential1", "test-credential-secret", "Bearer", "model-test", target, now.Add(time.Minute), fence}
	renewed := model
	renewed.ID = "credential2"
	wrong := model
	wrong.Audience = "mcp-test"
	wrongFence := model
	wrongFence.Fence.Epoch++
	tooLong := model
	tooLong.Expires = now.Add(6 * time.Minute)
	mcp := runtimeTarget{MCPGateway, e.Config.Ref, []string{"tool-gateway"}}
	mcpIssue := map[string]any{"execution_subject": "WORKER", "context": task, "target": mcp}
	mcpReceipt := delegationReceipt{"mcp-delegation", "WORKER", "mcp-test", "environment", task, mcp, []Ref{}, now.Add(4 * time.Minute), "policy1"}
	mcpExchange := map[string]any{"binding": fence, "delegation_ref": mcpReceipt.Ref, "mode": "EXCHANGE", "prior_credential_id": nil}
	mcpToken := credentialReceipt{"credential-mcp", "test-mcp-secret", "Bearer", "mcp-test", mcp, now.Add(time.Minute), fence}
	badReference := receipt
	badReference.Ref = e.Binding.Delegation
	const issuer = "/internal/v1/identity/runtime-delegations"
	const redemption = "/internal/v1/identity/gateway-token-exchanges"
	const k1 = "issue-command-0001"
	const k2 = "exchange-command-0001"
	const k3 = "renew-command-0001"
	cases := []attempt{
		{issuer, "issuer-test", k1, issue, nil, 504, 504001},
		{issuer, "issuer-test", k1, issue, receipt, 200, 0},
		{redemption, "exchange-test", k2, exchange, model, 200, 0},
		{redemption, "exchange-test", k3, renew, renewed, 200, 0},
		{redemption, "exchange-test", k2, exchange, wrong, 200, 0},
		{redemption, "exchange-test", k2, exchange, wrongFence, 200, 0},
		{redemption, "exchange-test", k2, exchange, tooLong, 200, 0},
		{issuer, "issuer-test", k1, issue, badReference, 200, 0},
		{issuer, "issuer-test", "issue-mcp-command01", mcpIssue, mcpReceipt, 200, 0},
		{redemption, "exchange-test", "exchange-mcp-command01", mcpExchange, mcpToken, 200, 0},
	}
	pending := make(chan attempt, len(cases))
	for _, v := range cases {
		pending <- v
	}
	seen := make(chan string, len(cases))
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case want := <-pending:
			var request any
			if json.NewDecoder(r.Body).Decode(&request) != nil {
				t.Error("invalid request JSON")
			}
			got, _ := json.Marshal(request)
			expected, _ := json.Marshal(want.input)
			var normalized any
			_ = json.Unmarshal(expected, &normalized)
			expected, _ = json.Marshal(normalized)
			if string(got) != string(expected) || r.Method != "POST" || r.URL.RequestURI() != want.path || r.Header.Get("Authorization") != "Bearer "+want.token || r.Header.Get("Idempotency-Key") != want.key || len(r.TLS.VerifiedChains) == 0 {
				t.Error("identity request did not match expected audience, key or body")
			}
			rid := r.Header.Get("X-Request-ID")
			seen <- rid
			w.Header().Set("X-Request-ID", rid)
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Content-Type", "application/json")
			msg := "success"
			if want.code != 0 {
				msg = "remote message not for logging"
			}
			w.WriteHeader(want.status)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": want.code, "message": msg, "data": want.output})
		default:
			t.Error("unexpected identity network request")
			w.WriteHeader(500)
		}
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	ipc, err := NewClient(server.URL, ca, cert, fixtureCredential("issuer-test"))
	if err != nil {
		t.Fatal(err)
	}
	xpc, err := NewClient(server.URL, ca, cert, fixtureCredential("exchange-test"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewIdentityClient(ipc, xpc, "model-test", "mcp-test", 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := c.Issue(ctx, k1, e, MCPGateway, []string{"not-selected"}); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid MCP target must be rejected locally", err)
	}
	var fault RemoteFault
	if _, err := c.Issue(ctx, k1, e, ModelGateway, nil); !errors.As(err, &fault) || fault.Code != 504001 {
		t.Fatalf("unknown response should be preserved: %v", err)
	}
	d, err := c.Issue(ctx, k1, e, ModelGateway, nil)
	if err != nil {
		t.Fatal(err)
	}
	cred, err := c.Exchange(ctx, k2, d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cred.Bearer("mcp-test"); !errors.Is(err, ErrInvalid) {
		t.Fatal("credential exposed to wrong audience")
	}
	if token, err := cred.Bearer("model-test"); err != nil || token != model.Token {
		t.Fatal("missing valid target credential")
	}
	encoded, _ := json.Marshal(cred)
	if strings.Contains(fmt.Sprintf("%v %+v %#v %s", cred, cred, cred, encoded), model.Token) {
		t.Fatal("credential leaked through formatting or JSON")
	}
	if v, err := c.Renew(ctx, k3, d, cred); err != nil || v.id != renewed.ID {
		t.Fatal("renew", err)
	}
	for i := 0; i < 3; i++ {
		if v, err := c.Exchange(ctx, k2, d); !errors.Is(err, ErrInvalid) || v.token != "" {
			t.Fatalf("invalid credential %d accepted: %v", i, err)
		}
	}
	if _, err := c.Issue(ctx, k1, e, ModelGateway, nil); !errors.Is(err, ErrInvalid) {
		t.Fatal("bootstrap accepted as target-specific delegation", err)
	}
	md, err := c.Issue(ctx, "issue-mcp-command01", e, MCPGateway, []string{"tool-gateway"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Renew(ctx, k3, md, cred); !errors.Is(err, ErrInvalid) {
		t.Fatal("cross-target renewal not blocked", err)
	}
	mc, err := c.Exchange(ctx, "exchange-mcp-command01", md)
	if err != nil {
		t.Fatal(err)
	}
	if token, err := mc.Bearer("mcp-test"); err != nil || token != mcpToken.Token {
		t.Fatal("MCP token mismatch", err)
	}
	if len(pending) != 0 || len(seen) != len(cases) {
		t.Fatal("missing identity exchanges")
	}
	close(seen)
	unique := map[string]bool{}
	for id := range seen {
		if !keyPattern.MatchString(id) || unique[id] {
			t.Fatal("missing or reused request correlation")
		}
		unique[id] = true
	}
}
