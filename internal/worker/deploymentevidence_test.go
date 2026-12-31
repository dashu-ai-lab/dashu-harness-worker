package worker

// 本文件用表驱动 t.Run 覆盖 HWRC-02：Evidence 13 必填字段、
// state/capacity_state 组合与 if/then、独立容量证明，以及 503／超时／
// 证据不匹配返回 503002 正式依赖错误且不伪造 NEVER_CREATED／无实例事实。
// 隔离测试只使用内存夹具，不依赖网络或外部 SDK，也不作验收证据。

import (
	"context"
	"errors"
	"testing"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// hwrcScope 与 hwrcKey 对应评审稿回显的原作用域及原 run_key 四元组。
func hwrcScope() Scope {
	return Scope{Tenant: "tenant_a", Environment: "env_a", Lane: "lane_a", Worker: "worker_a"}
}

// hwrcEvidenceFixture 构造符合 13 必填字段的报文；null 值按评审稿 if/then 设置。
func hwrcEvidenceFixture(state, capacity string) map[string]any {
	v := map[string]any{
		"tenant_id": "tenant_a", "environment_ref": "env_a", "task_id": "task_a",
		"attempt_id": "attempt_a", "claim_id": "claim_a", "epoch": int64(1),
		"backend": BackendDockerGvisor, "instance_uid": "uid_1", "state": state,
		"observed_at": "2026-12-30T12:00:00Z", "evidence_ref": "evidence_1",
		"capacity_state": capacity, "capacity_evidence_ref": nil,
	}
	if state == EvidenceNeverCreated {
		v["instance_uid"] = nil
	}
	if state == EvidenceUnknown {
		v["backend"], v["instance_uid"], v["evidence_ref"] = nil, nil, nil
	}
	if capacity == CapacityReleased {
		v["capacity_evidence_ref"] = "capacity_1"
	}
	return v
}

// hwrcEvidenceSource 是只读窄端口的内存夹具，用于注入权威事实或依赖故障。
type hwrcEvidenceSource struct {
	evidence Evidence
	err      error
	calls    int
}

func (s *hwrcEvidenceSource) Read(context.Context, inputRunKey) (Evidence, error) {
	s.calls++
	return s.evidence, s.err
}

// TestDecodeEvidenceRequiredAndIfThenTable 核对组合约束的正例与反例。
func TestDecodeEvidenceRequiredAndIfThenTable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		state    string
		capacity string
		mutate   func(map[string]any)
		raw      string
		wantOK   bool
	}{
		{name: "RUNNING 加 PENDING", state: EvidenceRunning, capacity: CapacityPending, wantOK: true},
		{name: "STOPPED 加 PENDING", state: EvidenceStopped, capacity: CapacityPending, wantOK: true},
		{name: "STOPPED 加 UNKNOWN", state: EvidenceStopped, capacity: CapacityUnknown, wantOK: true},
		{name: "STOPPED 加 RELEASED", state: EvidenceStopped, capacity: CapacityReleased, wantOK: true},
		{name: "NEVER_CREATED 加 PENDING", state: EvidenceNeverCreated,
			capacity: CapacityPending, wantOK: true},
		{name: "NEVER_CREATED 加 RELEASED", state: EvidenceNeverCreated,
			capacity: CapacityReleased, wantOK: true},
		{name: "UNKNOWN 加 UNKNOWN", state: EvidenceUnknown, capacity: CapacityUnknown, wantOK: true},
		{name: "未知字段", state: EvidenceRunning, capacity: CapacityPending, mutate: hwrcSet("extra", "x")},
		{name: "RUNNING 不得 RELEASED", state: EvidenceRunning, capacity: CapacityReleased},
		{name: "UNKNOWN 不得带 evidence_ref", state: EvidenceUnknown, capacity: CapacityUnknown,
			mutate: hwrcSet("evidence_ref", "evidence_1")},
		{name: "NEVER_CREATED 不得带 UID", state: EvidenceNeverCreated, capacity: CapacityPending,
			mutate: hwrcSet("instance_uid", "uid_1")},
		{name: "STOPPED 缺后端", state: EvidenceStopped, capacity: CapacityPending,
			mutate: hwrcSet("backend", nil)},
		{name: "STOPPED 缺 UID", state: EvidenceStopped, capacity: CapacityPending,
			mutate: hwrcSet("instance_uid", nil)},
		{name: "STOPPED 缺证据引用", state: EvidenceStopped, capacity: CapacityPending,
			mutate: hwrcSet("evidence_ref", nil)},
		{name: "RELEASED 缺独立容量证明", state: EvidenceStopped, capacity: CapacityReleased,
			mutate: hwrcSet("capacity_evidence_ref", nil)},
		{name: "PENDING 不得带容量证明", state: EvidenceStopped, capacity: CapacityPending,
			mutate: hwrcSet("capacity_evidence_ref", "capacity_1")},
		{name: "UNKNOWN 容量不得带容量证明", state: EvidenceUnknown, capacity: CapacityUnknown,
			mutate: hwrcSet("capacity_evidence_ref", "capacity_1")},
		{name: "候选后端", state: EvidenceRunning, capacity: CapacityPending, mutate: hwrcSet("backend", "KATA")},
		{name: "state 未知", state: EvidenceRunning, capacity: CapacityPending,
			mutate: hwrcSet("state", "DELETED")},
		{name: "capacity_state 未知", state: EvidenceRunning, capacity: CapacityPending,
			mutate: hwrcSet("capacity_state", "FREED")},
		{name: "Id 为空串", state: EvidenceRunning, capacity: CapacityPending, mutate: hwrcSet("tenant_id", "")},
		{name: "epoch 越界", state: EvidenceRunning, capacity: CapacityPending,
			mutate: hwrcSet("epoch", int64(0))},
		{name: "观察时点格式错误", state: EvidenceRunning, capacity: CapacityPending,
			mutate: hwrcSet("observed_at", "bad")},
		{name: "重复键", raw: `{"state":"RUNNING","state":"STOPPED"}`},
		{name: "非对象报文", raw: `[]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.raw)
			if tc.raw == "" {
				v := hwrcEvidenceFixture(tc.state, tc.capacity)
				if tc.mutate != nil {
					tc.mutate(v)
				}
				raw = hwrcControlRaw(t, v)
			}
			e, err := DecodeEvidence(raw)
			if tc.wantOK {
				if err != nil || !e.valid() || !e.matches(hwrcScope(), hwrcKey()) {
					t.Fatalf("合法证据组合被拒绝：e=%+v err=%v", e, err)
				}
				return
			}
			if err == nil || e != (Evidence{}) {
				t.Fatalf("反例未拒绝：e=%+v err=%v", e, err)
			}
			if got := hwrcCode(t, err); got != specconst.CodeInvalidStructure {
				t.Fatalf("证据结构反例选码错误：%d", got)
			}
			if !errors.Is(err, errEvidenceShape) {
				t.Fatal("证据反例缺少登记哨兵原因")
			}
			hwrcCause(t, err)
		})
	}
}

// TestDecodeEvidenceMissingRequiredFields 逐项断言 13 必填字段缺一即拒绝。
func TestDecodeEvidenceMissingRequiredFields(t *testing.T) {
	for _, field := range evidenceRequired {
		t.Run(field, func(t *testing.T) {
			v := hwrcEvidenceFixture(EvidenceStopped, CapacityPending)
			delete(v, field)
			if _, err := DecodeEvidence(hwrcControlRaw(t, v)); err == nil {
				t.Fatalf("缺 %s 未被拒绝", field)
			} else if got := hwrcCode(t, err); got != specconst.CodeInvalidStructure {
				t.Fatalf("缺 %s 选码错误：%d", field, got)
			}
		})
	}
}

// TestEvidenceVerdictCombinationTable 核对 state/capacity_state 组合结论。
func TestEvidenceVerdictCombinationTable(t *testing.T) {
	for _, tc := range []struct {
		name         string
		state        string
		capacity     string
		wantReleased bool
		wantUID      string
		wantBackend  string
	}{
		{name: "RUNNING 占位", state: EvidenceRunning, capacity: CapacityPending,
			wantUID: "uid_1", wantBackend: BackendDockerGvisor},
		{name: "证据冲突 STOPPED 加 UNKNOWN", state: EvidenceStopped, capacity: CapacityUnknown,
			wantUID: "uid_1", wantBackend: BackendDockerGvisor},
		{name: "STOPPED 加 PENDING 不释放", state: EvidenceStopped, capacity: CapacityPending,
			wantUID: "uid_1", wantBackend: BackendDockerGvisor},
		{name: "STOPPED 加 RELEASED 有独立证明", state: EvidenceStopped,
			capacity: CapacityReleased, wantReleased: true,
			wantUID: "uid_1", wantBackend: BackendDockerGvisor},
		{name: "NEVER_CREATED 不替代容量证明", state: EvidenceNeverCreated,
			capacity: CapacityPending, wantBackend: BackendDockerGvisor},
		{name: "NEVER_CREATED 加 RELEASED", state: EvidenceNeverCreated,
			capacity: CapacityReleased, wantReleased: true, wantBackend: BackendDockerGvisor},
		{name: "UNKNOWN 不释放不再派", state: EvidenceUnknown, capacity: CapacityUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, err := DecodeEvidence(hwrcControlRaw(t, hwrcEvidenceFixture(tc.state, tc.capacity)))
			if err != nil {
				t.Fatal(err)
			}
			src := &hwrcEvidenceSource{evidence: e}
			v, err := VerifyDeploymentEvidence(context.Background(), src, hwrcScope(), hwrcKey())
			if err != nil {
				t.Fatalf("合法组合不应返回依赖错误：%v", err)
			}
			if v.State != tc.state || v.CapacityState != tc.capacity ||
				v.CapacityReleased != tc.wantReleased || v.InstanceUID != tc.wantUID ||
				v.Backend != tc.wantBackend || v.ExecutionPermit {
				t.Fatalf("组合结论或未知授许可不符合：%+v", v)
			}
			if src.calls != 1 {
				t.Fatalf("权威读取次数异常：%d", src.calls)
			}
		})
	}
}

// TestEvidenceDependencyErrorsTable 断言 503／超时／不匹配不伪造无实例事实。
func TestEvidenceDependencyErrorsTable(t *testing.T) {
	mismatch, err := DecodeEvidence(hwrcControlRaw(t, hwrcEvidenceFixture(EvidenceStopped, CapacityPending)))
	if err != nil {
		t.Fatal(err)
	}
	other := mismatch
	other.ClaimID = "claim_other"
	invalid := mismatch
	invalid.CapacityState, invalid.CapacityEvidenceRef = CapacityReleased, nil
	for _, tc := range []struct {
		name      string
		src       EvidenceSource
		scope     Scope
		wantCause error
	}{
		{name: "503 权威不可用", src: &hwrcEvidenceSource{
			err: RemoteFault{503, specconst.CodeAuthorizationDown}}, scope: hwrcScope()},
		{name: "读取超时", src: &hwrcEvidenceSource{err: context.DeadlineExceeded}, scope: hwrcScope(),
			wantCause: context.DeadlineExceeded},
		{name: "证据不匹配", src: &hwrcEvidenceSource{evidence: other}, scope: hwrcScope()},
		{name: "组合非法的证据", src: &hwrcEvidenceSource{evidence: invalid}, scope: hwrcScope()},
		{name: "来源缺失", src: nil, scope: hwrcScope()},
		{name: "作用域不合法", src: &hwrcEvidenceSource{evidence: mismatch}, scope: Scope{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, got := VerifyDeploymentEvidence(context.Background(), tc.src, tc.scope, hwrcKey())
			if got == nil {
				t.Fatal("权威不可用或错绑未返回正式依赖错误")
			}
			code := hwrcCode(t, got)
			if code != specconst.CodeAuthorizationDown || specconst.StatusOf(code) != 503 ||
				!errors.Is(got, ErrUnavailable) {
				t.Fatalf("未按 503002 收敛依赖错误：%d err=%v", code, got)
			}
			hwrcCause(t, got)
			if tc.wantCause != nil && !errors.Is(got, tc.wantCause) {
				t.Fatal("超时原因链丢失")
			}
			// 零值结论：不推为 NEVER_CREATED、无实例、容量已释放或已授执行许可。
			if v != (EvidenceVerdict{}) {
				t.Fatalf("依赖失败时伪造了事实：%+v", v)
			}
		})
	}
}

// TestStopProofDoesNotReplaceIndependentCapacityProofTable 单独核对容量证明独立性。
func TestStopProofDoesNotReplaceIndependentCapacityProofTable(t *testing.T) {
	for _, tc := range []struct {
		name         string
		state        string
		capacity     string
		wantReleased bool
	}{
		{name: "STOPPED 不代替容量证明", state: EvidenceStopped, capacity: CapacityPending},
		{name: "STOPPED 容量未知不释放", state: EvidenceStopped, capacity: CapacityUnknown},
		{name: "NEVER_CREATED 不代替容量证明", state: EvidenceNeverCreated, capacity: CapacityPending},
		{name: "NEVER_CREATED 容量未知不释放", state: EvidenceNeverCreated, capacity: CapacityUnknown},
		{name: "独立 RELEASED 证明才释放", state: EvidenceStopped,
			capacity: CapacityReleased, wantReleased: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, err := DecodeEvidence(hwrcControlRaw(t, hwrcEvidenceFixture(tc.state, tc.capacity)))
			if err != nil {
				t.Fatal(err)
			}
			if got := verdictOf(e).CapacityReleased; got != tc.wantReleased {
				t.Fatalf("容量释放结论错误：%v want=%v", got, tc.wantReleased)
			}
			if verdictOf(e).ExecutionPermit {
				t.Fatal("证据读取不得授执行许可")
			}
		})
	}
}
