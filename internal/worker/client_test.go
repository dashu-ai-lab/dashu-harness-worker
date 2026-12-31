package worker

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

func clientCertificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, roots
}

func TestPrivateCoordinationOverMTLS(t *testing.T) {
	job := fixtureJob(time.Now().UTC().Add(time.Hour))
	const k = "fixture-command-01"
	base := "/internal/v1/worker-tasks/task1/claims/claim1"
	evt := Event{"event1", 1, 1, "STARTED", "Harness execution starting"}
	res := fixtureResult()
	type expected struct {
		method, path, body, bearer string
		data                       any
		status, code               int
	}
	encode := func(v any) string {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	const bearerA = "Bearer test-token-a"
	const bearerB = "Bearer test-token-b"
	requests := make(chan expected, 9)
	for _, v := range []expected{
		{"POST", "/internal/v1/worker-claims", "{}", bearerA, job, 200, 0},
		{"GET", base, "", bearerB, job.Claim, 200, 0},
		{"POST", base + "/renewals", `{"epoch":1}`, bearerB, Renewal{*job.Claim, renewContinue}, 200, 0},
		{"POST", base + "/events", encode(map[string]Event{"event": evt}), bearerB, fixtureTask(job, "RUNNING"), 200, 0},
		{"POST", base + "/results", encode(res), bearerB, fixtureTask(job, "SUCCEEDED"), 200, 0},
		{"POST", "/internal/v1/worker-claims", "{}", bearerB, Pull{}, 200, 0},
		{"POST", "/internal/v1/worker-claims", "{}", bearerB, nil, 401, 401001},
		{"POST", "/internal/v1/worker-claims", "{}", bearerB, map[string]any{"claim": nil, "input": nil}, 200, 0},
		{"POST", "/internal/v1/worker-claims", "{}", bearerB, nil, 307, 307000},
	} {
		requests <- v
	}
	seen := make(chan string, cap(requests))
	clientCert, clientRoots := clientCertificate(t)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		select {
		case want := <-requests:
			body, _ := io.ReadAll(req.Body)
			wantKey := k
			if want.method == "GET" {
				wantKey = ""
			}
			if req.TLS.Version != tls.VersionTLS13 || len(req.TLS.VerifiedChains) == 0 || req.Method != want.method || req.URL.RequestURI() != want.path || string(body) != want.body || req.Header.Get("Authorization") != want.bearer || req.Header.Get("Idempotency-Key") != wantKey || req.Header.Get("X-Task-Delegation") != "" {
				t.Error("incorrect coordination HTTP request")
			}
			rid := req.Header.Get("X-Request-ID")
			seen <- rid
			w.Header().Set("X-Request-ID", rid)
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Content-Type", "application/json")
			if want.status == 307 {
				w.Header().Set("Location", "/unexpected-redirect")
			}
			w.WriteHeader(want.status)
			message := "success"
			if want.code != 0 {
				message = "remote failure detail"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": want.code, "message": message, "data": want.data})
		default:
			t.Error("unexpected coordination HTTP request")
			w.WriteHeader(500)
		}
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientRoots, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	path := filepath.Join(t.TempDir(), "credential")
	if err := os.WriteFile(path, []byte("test-token-a\n"), 0600); err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(server.URL, ca, clientCert, TokenFile(path))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if v, err := client.Pull(ctx, k); err != nil || v.Claim == nil || !v.Claim.same(*job.Claim) {
		t.Fatalf("pull: %v", err)
	}
	if err := os.WriteFile(path, []byte("test-token-b\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Read(ctx, *job.Claim); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Renew(ctx, k, *job.Claim); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Event(ctx, k, *job.Claim, evt); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Complete(ctx, k, *job.Claim, res); err != nil {
		t.Fatal(err)
	}
	if v, err := client.Pull(ctx, k); err != nil || v.Claim != nil {
		t.Fatalf("empty receipt: %v", err)
	}
	var fault RemoteFault
	if _, err := client.Pull(ctx, k); !errors.As(err, &fault) || fault.Code != 401001 || fault.HTTP != 401 ||
		retryable(err) || err.Error() != "401001: 凭据缺失或无效" {
		t.Fatalf("401 handling: %v", err)
	}
	if _, err := client.Pull(ctx, k); !errors.Is(err, ErrInvalid) {
		t.Fatalf("partial pull accepted: %v", err)
	}
	if _, err := client.Pull(ctx, k); !errors.As(err, &fault) || fault.HTTP != 307 || retryable(err) {
		t.Fatalf("redirect handling: %v", err)
	}
	if len(requests) != 0 || len(seen) != cap(seen) {
		t.Fatal("missing requests")
	}
	close(seen)
	ids := map[string]bool{}
	for s := range seen {
		if !keyPattern.MatchString(s) || ids[s] {
			t.Fatal("missing or reused X-Request-ID")
		}
		ids[s] = true
	}
}

// 领取只以工作负载 mTLS + 短期 Bearer 经私有入口发起，严格三字段解码。
// 员工会话、自报工号、客户端自报租户及控制面客户端接口转发的反例都不产生 run_key 或出站。
func TestPullAdmissionIsWorkloadIdentityOnly(t *testing.T) {
	job := fixtureJob(time.Now().UTC().Add(time.Hour))
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	cert, roots := clientCertificate(t)
	payload, requests := string(raw), 0
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.RequestURI() != "/internal/v1/worker-claims" || r.Method != http.MethodPost ||
			r.TLS == nil || len(r.TLS.VerifiedChains) == 0 ||
			r.Header.Get("Authorization") != "Bearer fixture-token" {
			t.Error("claim did not use the private workload identity")
		}
		for _, header := range []string{"X-Employee-Session", "X-Employee-Id", "X-Tenant-Id",
			"X-Task-Delegation", "Cookie", "X-Forwarded-For"} {
			if r.Header.Get(header) != "" {
				t.Errorf("client-supplied identity was forwarded: %s", header)
			}
		}
		w.Header().Set("X-Request-ID", r.Header.Get("X-Request-ID"))
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"code":0,"message":"success","data":`+payload+`}`)
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	client, err := NewClient(server.URL, ca, cert, fixtureCredential("fixture-token"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, extra string
		ok          bool
	}{
		{"three canonical fields", "", true},
		{"employee session", `"employee_session":"session",`, false},
		{"self-reported employee id", `"employee_id":"employee",`, false},
		{"client-supplied tenant", `"tenant_ref":"other-tenant",`, false},
		{"delegation forwarded", `"task_delegation":"employee-token",`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload = strings.Replace(string(raw), "{", "{"+tc.extra, 1)
			v, err := client.Pull(t.Context(), "fixture-command-01")
			if (err == nil) != tc.ok {
				t.Fatalf("pull err=%v wantOK=%v", err, tc.ok)
			}
			if !tc.ok && (v.Claim != nil || !errors.Is(err, ErrInvalid)) {
				t.Fatalf("identity counterexample produced a claim: %+v err=%v", v, err)
			}
		})
	}
	if requests != 5 {
		t.Fatalf("unexpected coordination or model outbound count: %d", requests)
	}
	for _, origin := range []string{
		"https://control-plane.example/api", "http://control-plane.example", "https://user@host.example",
	} {
		if _, err := NewClient(origin, ca, cert, fixtureCredential("fixture-token")); !errors.Is(err, ErrInvalid) {
			t.Fatalf("control-plane client interface was accepted as coordination origin: %s", origin)
		}
	}
}

// 真实回环双向 TLS 返回领取回执，不能让 JSON 别名改变任务归属。
func TestPullRejectsFoldedTaskID(t *testing.T) {
	job := fixtureJob(time.Now().UTC().Add(time.Hour))
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, replacement string
		want              error
	}{
		{"canonical", `"task_id":"task1"`, nil},
		{"ascii alias", `"task_id":"other","Task_id":"task1"`, ErrInvalid},
		{"unicode alias", `"task_id":"other","taſk_id":"task1"`, ErrInvalid},
		{"escaped alias", `"task_id":"other","ta\u017fk_id":"task1"`, ErrInvalid},
		{"unicode only", `"taſk_id":"task1"`, ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := strings.Replace(string(raw), `"task_id":"task1"`, tc.replacement, 1)
			cert, roots := clientCertificate(t)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Request-ID", r.Header.Get("X-Request-ID"))
				w.Header().Set("Cache-Control", "no-store")
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"code":0,"message":"success","data":`+data+`}`)
			}))
			server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots,
				MinVersion: tls.VersionTLS13}
			server.StartTLS()
			defer server.Close()
			ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
			c, err := NewClient(server.URL, ca, cert, fixtureCredential("fixture-token"))
			if err != nil {
				t.Fatal(err)
			}
			v, err := c.Pull(t.Context(), "fixture-command-01")
			if !errors.Is(err, tc.want) {
				t.Fatalf("HTTP 200 pull: got %v want %v", err, tc.want)
			}
			if tc.want == nil && (v.Claim == nil || v.Claim.Task != job.Claim.Task) {
				t.Fatal("canonical task receipt changed")
			}
		})
	}
}

// 模板变量是动态映射，不是协议字段；只拒绝完全相同的键。
func TestStrictTemplateVariableKeys(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
		want      error
	}{
		{"case sensitive", `{"template_vars":{"Limit":1,"limit":2}}`, nil},
		{"duplicate", `{"template_vars":{"Limit":1,"Limit":2}}`, ErrInvalid},
		{"escaped duplicate", `{"template_vars":{"Limit":1,"\u004cimit":2}}`, ErrInvalid},
		{"wrong protocol case", `{"Template_vars":{}}`, ErrInvalid},
		{"unknown key", `{"unexpected":1}`, ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var plan HarnessPlan
			if err := strict([]byte(tc.raw), &plan); !errors.Is(err, tc.want) {
				t.Fatalf("template vars: got %v want %v", err, tc.want)
			}
			if tc.want == nil && (plan.TemplateVars["Limit"] != float64(1) ||
				plan.TemplateVars["limit"] != float64(2)) {
				t.Fatal("case-sensitive keys were changed")
			}
		})
	}
}

// 冻结时间档只登记正式口径；单次请求预算必须落到客户端，候选时间窗保持默认关闭。
func TestFrozenTimingGradesBoundSingleRequest(t *testing.T) {
	for _, tc := range []struct {
		name string
		got  time.Duration
		want time.Duration
	}{
		{"租约", ClaimLease, 90 * time.Second},
		{"续租间隔", RenewInterval, 10 * time.Second},
		{"领取窗口", ClaimWindow, 60 * time.Second},
		{"单次请求", RequestBudget, 3 * time.Second},
		{"时钟偏差", ClockSkewBudget, time.Second},
		{"两端收紧", WindowTightening, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Fatalf("frozen grade = %v, want %v", tc.got, tc.want)
			}
		})
	}
	cert, _ := clientCertificate(t)
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	client, err := NewClient("https://coordination.invalid", ca, cert, fixtureCredential("fixture-token"))
	if err != nil {
		t.Fatal(err)
	}
	transport, ok := client.http.Transport.(*http.Transport)
	if !ok || client.http.Timeout != RequestBudget || transport.TLSHandshakeTimeout != RequestBudget ||
		transport.ResponseHeaderTimeout != RequestBudget {
		t.Fatal("single request budget does not match the frozen 3s grade")
	}
	// 20s 出口保护与 40s 停止交付仍是 GATE_PENDING 候选，代码不得自行启用。
	if CandidateEnabled(CandidateEgressProtection, true) || CandidateEnabled(CandidateStopDelivery, true) ||
		len(CandidateRoutes()) != 0 {
		t.Fatal("candidate timing windows were enabled by implementation")
	}
}

// 五元键域只按规范化摘要派生：同域同键、任一元变更即异键，随机请求号不入键域。
func TestCommandKeyDomainIsCanonical(t *testing.T) {
	base := KeyDomain{"tenant", "environment", "worker", "RESULT_REPORT", "claim:claim1"}
	first, err := commandKey(base)
	if err != nil || !keyPattern.MatchString(first) {
		t.Fatalf("canonical key invalid: %q %v", first, err)
	}
	again, err := commandKey(commandDomain(fixtureScope, "RESULT_REPORT", "claim:claim1"))
	if err != nil || again != first {
		t.Fatal("same domain did not reproduce the original key")
	}
	for _, tc := range []struct {
		name   string
		change func(*KeyDomain)
	}{
		{"租户", func(d *KeyDomain) { d.Tenant = "other-tenant" }},
		{"环境", func(d *KeyDomain) { d.Environment = "other-environment" }},
		{"可信调用者", func(d *KeyDomain) { d.Caller = "other-worker" }},
		{"操作", func(d *KeyDomain) { d.Operation = "CLAIM_RENEW" }},
		{"目标", func(d *KeyDomain) { d.Target = "claim:claim2" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := base
			tc.change(&changed)
			got, err := commandKey(changed)
			if err != nil || got == first {
				t.Fatal("key domain element was not bound into the digest")
			}
		})
	}
	invalid := base
	invalid.Target = "claim/claim1"
	if _, err := commandKey(invalid); !errors.Is(err, ErrInvalid) {
		t.Fatal("unbounded target produced a key")
	}
	// 新窗口生成新目标前缀；同一窗口的重放由落盘原键保证，不重新派生。
	cmd, err := newPollCommand(fixtureScope)
	if err != nil || !keyPattern.MatchString(cmd.Key) || cmd.Key == first {
		t.Fatal("poll window did not receive its own key domain target")
	}
	if next, err := newPollCommand(fixtureScope); err != nil || next.Key == cmd.Key {
		t.Fatal("fresh poll window reused the previous original key")
	}
}

// 同键同参恢复原决定、同键异参 409002、丢回执不换键改报；拒绝不产生第二次副作用。
func TestIdempotencyKeyDomainReplayAndConflict(t *testing.T) {
	type decision struct {
		Decision string `json:"decision"`
	}
	type submission struct {
		Value int `json:"value"`
	}
	type request struct{ key, rid, body string }
	const (
		key     = "idk_" + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		lostKey = "idk_" + "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)
	var mu sync.Mutex
	var seen []request
	accepted := map[string]string{}
	attempts := map[string]int{}
	write := func(w http.ResponseWriter, status int, code, data string) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"code":`+code+`,"message":"success","data":`+data+`}`)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		key, rid := r.Header.Get("Idempotency-Key"), r.Header.Get("X-Request-ID")
		w.Header().Set("X-Request-ID", rid)
		mu.Lock()
		seen = append(seen, request{key, rid, string(body)})
		prior, exists := accepted[key]
		attempts[key]++
		attempt := attempts[key]
		mu.Unlock()
		if exists && prior != string(body) {
			write(w, 409, "409002", "null")
			return
		}
		if !exists {
			mu.Lock()
			accepted[key] = string(body)
			mu.Unlock()
		}
		// 已受理但回执丢失：权威保留原决定，客户端只能按原键原参查证。
		if key == lostKey && attempt == 1 {
			write(w, 500, "500001", "null")
			return
		}
		write(w, 200, "0", `{"decision":"original"}`)
	}))
	cert, roots := clientCertificate(t)
	server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	client, err := NewClient(server.URL, ca, cert, fixtureCredential("fixture-token"))
	if err != nil {
		t.Fatal(err)
	}
	const path = "/internal/v1/worker-tasks/task1/claims/claim1/results"
	for i, tc := range []struct {
		name, key, decision string
		body                submission
		wantCode            int
		wantEffects         int
	}{
		{"同键同参首次受理", key, "original", submission{1}, 0, 1},
		{"同键同参恢复原决定", key, "original", submission{1}, 0, 1},
		{"同键异参拒绝", key, "", submission{2}, 409002, 1},
		{"丢回执首次未决", lostKey, "", submission{7}, 500001, 2},
		{"丢回执按原键原参查证", lostKey, "original", submission{7}, 0, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out decision
			err := client.call(t.Context(), "POST", path, tc.key, tc.body, &out)
			code, message, _ := specconst.CodeOf(err)
			if tc.wantCode == 0 {
				if err != nil || out.Decision != tc.decision {
					t.Fatalf("original decision not recovered: %v %+v", err, out)
				}
			} else {
				var fault RemoteFault
				if err == nil || code != tc.wantCode || message == "" ||
					!errors.As(err, &fault) || fault.HTTP != code/1000 || fault.Code != code ||
					(code == 409002 && retryable(err)) {
					t.Fatalf("expected registered conflict/uncertain failure: %v code=%d", err, code)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if len(accepted) != tc.wantEffects || len(seen) != i+1 {
				t.Fatalf("second side effect or missing replay: effects=%d requests=%d", len(accepted), len(seen))
			}
			last := seen[i]
			wantBody, _ := json.Marshal(tc.body)
			if last.key != tc.key || last.body != string(wantBody) || !keyPattern.MatchString(last.rid) {
				t.Fatal("original key, body or fresh request id was changed")
			}
			for j, prior := range seen[:i] {
				if prior.rid == last.rid {
					t.Fatalf("X-Request-ID reused at request %d", j)
				}
			}
		})
	}
}

// 202 仅表示受理中：严格三字段信封后继续按原键查证，不展示成功、不生成已接纳版本 Ref。
func TestAccepted202IsNotSuccess(t *testing.T) {
	type acceptedOperation struct {
		Operation string `json:"operation_id"`
		Status    string `json:"status"`
	}
	type response struct {
		status int
		cache  string
		body   string
	}
	const key = "idk_" + "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	for _, tc := range []struct {
		name     string
		response response
		want202  bool
		wantCode int
		wantFill bool
	}{
		{"202 受理中", response{202, "no-store",
			`{"code":0,"message":"success","data":{"operation_id":"op1","status":"ACCEPTED"}}`},
			true, specconst.CodeInternalError, false},
		{"202 数据为空", response{202, "no-store", `{"code":0,"message":"success","data":null}`},
			false, 0, false},
		{"202 非零错误码", response{202, "no-store", `{"code":202000,"message":"x","data":null}`},
			false, 0, false},
		{"202 额外信封字段", response{202, "no-store",
			`{"code":0,"message":"success","data":{},"extra":1}`}, false, 0, false},
		{"202 缺 no-store", response{202, "public",
			`{"code":0,"message":"success","data":{}}`}, false, 0, false},
		{"503 依赖错误", response{503, "no-store", `{"code":503002,"message":"x","data":null}`},
			false, specconst.CodeAuthorizationDown, false},
		{"200 成功信封", response{200, "no-store",
			`{"code":0,"message":"success","data":{"operation_id":"op1","status":"ACCEPTED"}}`},
			false, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cert, roots := clientCertificate(t)
			seen := make(chan string, 1)
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				seen <- r.Header.Get("X-Request-ID")
				if r.Header.Get("Idempotency-Key") != key || r.Method != http.MethodPost {
					t.Error("original key or operation changed")
				}
				w.Header().Set("X-Request-ID", r.Header.Get("X-Request-ID"))
				w.Header().Set("Cache-Control", tc.response.cache)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.response.status)
				_, _ = io.WriteString(w, tc.response.body)
			}))
			server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert,
				ClientCAs: roots, MinVersion: tls.VersionTLS13}
			server.StartTLS()
			defer server.Close()
			ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
			client, err := NewClient(server.URL, ca, cert, fixtureCredential("fixture-token"))
			if err != nil {
				t.Fatal(err)
			}
			var out acceptedOperation
			err = client.call(t.Context(), "POST", "/internal/v1/worker-tasks/task1/claims/claim1/results",
				key, map[string]any{"epoch": 1}, &out)
			if tc.want202 {
				var remote RemoteFault
				code, message, ok := specconst.CodeOf(err)
				if !errors.Is(err, ErrAcceptedPending) || !ok || code != tc.wantCode || message == "" ||
					!errors.As(err, &remote) || remote.HTTP != 202 || remote.Code != 0 {
					t.Fatalf("202 not recorded as pending with cause chain: %v", err)
				}
			} else if tc.wantCode != 0 {
				code, message, ok := specconst.CodeOf(err)
				var remote RemoteFault
				if !ok || code != tc.wantCode || message == "" || !errors.As(err, &remote) ||
					remote.HTTP != code/1000 {
					t.Fatalf("error envelope lacks code/description/cause: %v", err)
				}
			} else if tc.wantFill {
				if err != nil || out.Operation != "op1" {
					t.Fatalf("success envelope was not decoded: %v %+v", err, out)
				}
			} else if !errors.Is(err, ErrInvalid) {
				t.Fatalf("malformed acceptance response accepted: %v", err)
			}
			if (out != acceptedOperation{}) && !tc.wantFill {
				t.Fatal("accepted response was decoded as authoritative success")
			}
			select {
			case rid := <-seen:
				if !keyPattern.MatchString(rid) {
					t.Fatal("fresh X-Request-ID missing")
				}
			default:
				t.Fatal("no coordination request recorded")
			}
		})
	}
}

func TestStrictRejectsAliasesAndDuplicateFields(t *testing.T) {
	for _, raw := range []string{
		`{"claim":null,"claim":null,"input":null,"effective_runtime_config_ref":null}`,
		`{"Claim":null,"input":null,"effective_runtime_config_ref":null}`,
		`{"claim":null,"input":null,"effective_runtime_config_ref":null} {}`,
	} {
		var p Pull
		if err := strict([]byte(raw), &p); !errors.Is(err, ErrInvalid) {
			t.Fatalf("bad pull accepted: %s", raw)
		}
	}
}
