package worker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// event.summary 按 UTF-8 字符数取 1–4096；不按字节截断降级。
func TestEventSummaryBounds(t *testing.T) {
	for _, tc := range []struct {
		name, summary string
		ok            bool
	}{
		{"单字符", "x", true},
		{"中文摘要", "执行开始", true},
		{"下界内多字节", strings.Repeat("中", reportSummaryMax), true},
		{"空串", "", false},
		{"超上界", strings.Repeat("中", reportSummaryMax+1), false},
		{"非法 UTF-8", string([]byte{0xff}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ev := Event{ID: "event1", Epoch: 1, Sequence: 1, Type: "PROGRESS", Summary: tc.summary}
			if (ValidateReportEvent(ev) == nil) != tc.ok || ev.valid() != tc.ok {
				t.Fatalf("summary of %d runes accepted=%v, want %v",
					utf8.RuneCountInString(tc.summary), ev.valid(), tc.ok)
			}
		})
	}
}

// 原键 16–128、X-Request-ID 每次更新、Cache-Control 固定 no-store。
func TestReportRequestHeadersAndFreshRequestID(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  ReportRequest
		ok   bool
	}{
		{"16 字符下界", ReportRequest{strings.Repeat("a", 16), strings.Repeat("b", 48), "no-store"}, true},
		{"128 字符上界", ReportRequest{strings.Repeat("a", 128), strings.Repeat("b", 48), "no-store"}, true},
		{"15 字符过短", ReportRequest{strings.Repeat("a", 15), strings.Repeat("b", 48), "no-store"}, false},
		{"129 字符过长", ReportRequest{strings.Repeat("a", 129), strings.Repeat("b", 48), "no-store"}, false},
		{"键含非法字符", ReportRequest{strings.Repeat("a", 16) + "/", strings.Repeat("b", 48), "no-store"}, false},
		{"缺请求关联标识", ReportRequest{strings.Repeat("a", 16), "", "no-store"}, false},
		{"可缓存响应", ReportRequest{strings.Repeat("a", 16), strings.Repeat("b", 48), "public"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ValidateReportRequest(tc.req)
			if (got == nil) != tc.ok {
				t.Fatalf("report headers accepted=%v, want %v", got == nil, tc.ok)
			}
		})
	}
	ids := map[string]bool{}
	for i := 0; i < 4; i++ {
		rid, err := requestID()
		if err != nil || !keyPattern.MatchString(rid) || ids[rid] {
			t.Fatalf("X-Request-ID 未每次更新：%s %v", rid, err)
		}
		ids[rid] = true
	}
}

func fixtureRefList(n int) []Ref {
	out := make([]Ref, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, Ref{ID: "artifact" + strconv.Itoa(i), Version: "v2", Digest: fixtureDigest('a')})
	}
	return out
}

// FAILED 条件必填六位码、artifact_refs ≤100、STOPPED 不映射取消、
// UNKNOWN／OUTCOME_UNKNOWN 不提交领域结果、RECONCILING 非终态。
func TestReportOutcomeSemanticsAndCounterexamples(t *testing.T) {
	for _, tc := range []struct {
		name     string
		obs      ReportObservation
		result   Result
		wantOK   bool
		wantHeld bool
	}{
		{"确定失败带六位码", ReportObservation{"FAILED", "RUNTIME_FAILED"},
			Result{Epoch: 1, Outcome: "FAILED", Artifacts: []Ref{},
				Failure: int64Ptr(500001)}, true, false},
		{"完成带确切 Ref", ReportObservation{"COMPLETED", ""},
			Result{Epoch: 1, Outcome: "SUCCEEDED", Artifacts: fixtureRefList(1)}, true, false},
		{"FAILED 缺 failure_code", ReportObservation{"FAILED", "PREPARE_FAILED"},
			Result{Epoch: 1, Outcome: "FAILED", Artifacts: []Ref{}}, false, false},
		{"FAILED 非六位码", ReportObservation{"FAILED", "PREPARE_FAILED"},
			Result{Epoch: 1, Outcome: "FAILED", Artifacts: []Ref{},
				Failure: int64Ptr(50001)}, false, false},
		{"非 FAILED 带 failure_code", ReportObservation{"COMPLETED", ""},
			Result{Epoch: 1, Outcome: "SUCCEEDED", Artifacts: []Ref{},
				Failure: int64Ptr(500001)}, false, false},
		{"恰好 100 项", ReportObservation{"COMPLETED", ""},
			Result{Epoch: 1, Outcome: "SUCCEEDED", Artifacts: fixtureRefList(100)}, true, false},
		{"101 项越界", ReportObservation{"COMPLETED", ""},
			Result{Epoch: 1, Outcome: "SUCCEEDED", Artifacts: fixtureRefList(101)}, false, false},
		{"报告层 STOPPED 映射取消", ReportObservation{"STOPPED", "STOP_REQUESTED"},
			Result{Epoch: 1, Outcome: "CANCELLED", Artifacts: []Ref{}}, false, false},
		{"STOPPED 保留现场", ReportObservation{"STOPPED", "STOP_REQUESTED"},
			Result{Epoch: 1, Outcome: "SUCCEEDED", Artifacts: []Ref{}}, false, true},
		{"UNKNOWN 不提交领域结果", ReportObservation{"UNKNOWN", "OUTCOME_UNKNOWN"},
			Result{Epoch: 1, Outcome: "SUCCEEDED", Artifacts: []Ref{}}, false, true},
		{"OUTCOME_UNKNOWN 不提交", ReportObservation{"OUTCOME_UNKNOWN", ""},
			Result{Epoch: 1, Outcome: "FAILED", Artifacts: []Ref{},
				Failure: int64Ptr(500001)}, false, true},
		{"超时未决不写成确定失败", ReportObservation{"TIMEOUT", ""},
			Result{Epoch: 1, Outcome: "FAILED", Artifacts: []Ref{},
				Failure: int64Ptr(500001)}, false, true},
		{"RECONCILING 非终态", ReportObservation{"RECONCILING", ""},
			Result{Epoch: 1, Outcome: "SUCCEEDED", Artifacts: []Ref{}}, false, true},
		{"完成态带原因", ReportObservation{"COMPLETED", "RUNTIME_FAILED"},
			Result{Epoch: 1, Outcome: "SUCCEEDED", Artifacts: []Ref{}}, false, false},
		{"失败态原因不匹配", ReportObservation{"FAILED", "STOP_REQUESTED"},
			Result{Epoch: 1, Outcome: "FAILED", Artifacts: []Ref{},
				Failure: int64Ptr(500001)}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := AcceptReport(tc.obs, tc.result)
			if (err == nil) != tc.wantOK || tc.wantHeld != errors.Is(err, ErrHeld) {
				t.Fatalf("accept err=%v wantOK=%v wantHeld=%v", err, tc.wantOK, tc.wantHeld)
			}
			if err != nil {
				code, message, ok := specconst.CodeOf(err)
				if !ok || message == "" || specconst.RegisteredCodes()[code] == "" {
					t.Fatalf("rejection lacks registered code or description: %v", err)
				}
			}
			if terminal("RECONCILING") || terminal("UNKNOWN") || terminal("OUTCOME_UNKNOWN") ||
				terminal("STOPPED") {
				t.Fatal("undecided state was treated as a domain terminal")
			}
		})
	}
}

// 按原因链选码：503002 而非 403001；其余按 500001，不扩写 504001 语义。
func TestBridgeFailureCodeByCauseChain(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want int
	}{
		{"确认授权依赖不可用", withCause(ErrUnavailable, reportReason("identity down")),
			specconst.CodeAuthorizationDown},
		{"远端 503002 回执", specconst.Wrap(specconst.CodeAuthorizationDown,
			RemoteFault{503, 503002}), specconst.CodeAuthorizationDown},
		{"确定权限拒绝", specconst.Fail(specconst.CodeForbidden, "", context.Canceled),
			specconst.CodeForbidden},
		{"Join 链含 403001", errors.Join(context.Canceled,
			specconst.Fail(specconst.CodeForbidden, "", nil)), specconst.CodeForbidden},
		{"明确内部异常", specconst.Fail(specconst.CodeInternalError, "", context.Canceled),
			specconst.CodeInternalError},
		{"超时未决不扩写 504001", specconst.Fail(specconst.CodeUpstreamTimeout, "",
			context.DeadlineExceeded), specconst.CodeInternalError},
		{"无上游原因", nil, specconst.CodeInternalError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := BridgeFailureCode(tc.err)
			if got != tc.want || BridgeFault(tc.err) == nil {
				t.Fatalf("code=%d want=%d", got, tc.want)
			}
			code, message, ok := specconst.CodeOf(BridgeFault(tc.err))
			if !ok || code != tc.want || message == "" ||
				specconst.StatusOf(code) != code/1000 {
				t.Fatalf("fault lacks code, description or status: %d %s", code, message)
			}
			if tc.want == specconst.CodeAuthorizationDown && code == specconst.CodeForbidden {
				t.Fatal("authorization dependency unavailable mapped to definite denial")
			}
			if tc.want == specconst.CodeInternalError && code == specconst.CodeUpstreamTimeout {
				t.Fatal("504001 semantics expanded by bridge failure")
			}
		})
	}
}

// 信封严格三字段：同步错误 floor(code/1000)==HTTP，异参冲突取 409002，不自行编号。
func TestEnvelopeAndRegisteredIdempotencyConflict(t *testing.T) {
	if CodeIdempotencyConflict != 409002 || specconst.StatusOf(CodeIdempotencyConflict) != 409 {
		t.Fatal("idempotency conflict code drifted from registered 409002")
	}
	for _, tc := range []struct {
		name     string
		code     int
		status   int
		wantCode int
	}{
		{"同键异参", specconst.CodeIdempotencyConflict, 409, specconst.CodeIdempotencyConflict},
		{"授权依赖", specconst.CodeAuthorizationDown, 503, specconst.CodeAuthorizationDown},
		{"内部异常", specconst.CodeInternalError, 500, specconst.CodeInternalError},
		{"状态等式被改写", specconst.CodeUpstreamTimeout, 409, specconst.CodeManagedConfigError},
		{"未登记编号", 504999, 504, specconst.CodeManagedConfigError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, status, err := specconst.Failure(tc.code, tc.status)
			if env.Code != tc.wantCode || env.Message == "" || env.Data != nil ||
				status != tc.wantCode/1000 {
				t.Fatalf("envelope drifted: %+v status=%d", env, status)
			}
			if tc.wantCode == specconst.CodeManagedConfigError && err == nil {
				t.Fatal("illegal mapping lost internal cause chain")
			}
			raw, marshalErr := json.Marshal(env)
			var obj map[string]json.RawMessage
			if marshalErr != nil || json.Unmarshal(raw, &obj) != nil ||
				len(obj) != specconst.EnvelopeFields {
				t.Fatalf("envelope is not strict three fields: %s", raw)
			}
		})
	}
	for code := range specconst.RegisteredCodes() {
		if code >= 504000 && code != specconst.CodeUpstreamTimeout {
			t.Fatalf("unregistered 504-segment code invented: %d", code)
		}
	}
}

// finishReport 仅在权威终态回执核对后复位，复位后不重复投递相同报告。
func TestFinishReportAfterTerminalReceiptAndNoDuplicateDelivery(t *testing.T) {
	dir := canonicalTemp(t)
	j := openFixture(t, dir)
	now := time.Now().UTC()
	job := fixtureJob(now.Add(time.Hour))
	result := fixtureResult()
	const key = "idk_" + "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	state := State{Version: 1, Scope: fixtureScope, Origin: fixtureOrigin, Phase: resultPending,
		Fence:  &ClaimFence{Claim: *job.Claim, Config: *job.Config},
		Poll:   &Command{Key: strings.Repeat("p", 24), At: now},
		Start:  &Command{Key: strings.Repeat("s", 24), At: now},
		Event:  &Event{"event1", job.Claim.Epoch, 1, "STARTED", "Harness execution starting"},
		Report: &Command{Key: key, At: now}, Result: &result,
	}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "state.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	reopened := openFixture(t, dir)
	phase(t, reopened, resultPending)
	if err := FinishReportAfterReceipt(reopened, key, fixtureTask(job, "RECONCILING"),
		job, result); err == nil {
		t.Fatal("RECONCILING was accepted as authoritative terminal receipt")
	}
	phase(t, reopened, resultPending)
	if err := FinishReportAfterReceipt(reopened, key, fixtureTask(job, "SUCCEEDED"),
		job, result); err != nil {
		t.Fatalf("terminal receipt did not reset report state: %v", err)
	}
	phase(t, reopened, idle)
	deliveries, polls := 0, 0
	api := coordFixture{
		pull: func(string) (Pull, error) { polls++; return Pull{}, nil },
		complete: func(string, Claim, Result) (Task, error) {
			deliveries++
			return Task{}, ErrInvalid
		},
	}
	if err := runnerFixture(t, reopened, api, runtimeFixture{}).Step(t.Context()); err != nil {
		t.Fatalf("post-reset step failed: %v", err)
	}
	if deliveries != 0 || polls != 1 {
		t.Fatalf("report was delivered again after reset: deliveries=%d polls=%d", deliveries, polls)
	}
	if err := FinishReportAfterReceipt(reopened, key, fixtureTask(job, "SUCCEEDED"),
		job, result); err == nil {
		t.Fatal("reset was repeated for the same original key")
	}
	phase(t, reopened, idle)
}

// AUD-05／ERR-01／IDEM-02 仅登记 GATE_PENDING；证据等级不提级、候选不启用。
func TestGatePendingRegistrationAndEvidenceLevel(t *testing.T) {
	want := map[CandidateID]bool{CandidateAUD05: true, CandidateERR01: true, CandidateIDEM02: true}
	for _, reg := range GateRegistrations() {
		if !want[reg.ID] || reg.Status != GatePendingStatus || reg.Difference == "" || reg.Owner == "" {
			t.Fatalf("gate registration drifted: %+v", reg)
		}
		if CandidateEnabled(reg.ID, true) || CandidateEnabled(reg.ID, false) {
			t.Fatalf("candidate %s was enabled by implementation", reg.ID)
		}
		if strings.Contains(reg.Difference, "5040") || strings.Contains(reg.Difference, "天") {
			t.Fatal("registration selected a 504 code or presumed retention period")
		}
		delete(want, reg.ID)
	}
	if len(want) != 0 || len(CandidateRoutes()) != 0 {
		t.Fatal("gate pending registrations incomplete or candidate routes registered")
	}
	for _, c := range Candidates() {
		if c.Status != GatePendingStatus || c.Enabled {
			t.Fatalf("candidate was upgraded by design-side evidence: %+v", c)
		}
	}
}
