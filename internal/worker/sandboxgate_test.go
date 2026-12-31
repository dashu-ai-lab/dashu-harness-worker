package worker

// 本文件用表驱动 t.Run 覆盖 HWRC-03／04／07 与 6.6：五语义窄端口、
// Inspect 四态与独立门禁条件、六类边界默认拒绝、后端核验、
// 创建响应未知按原对象查证、独占 journal，以及候选默认关闭与无业务路由。
// 全部断言仅针对隔离实现与本地静态源码，不依赖网络或外部 SDK。

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 门禁夹具的固定时刻与三项权威期限；收紧后的有效截止早于许可截止。
func hwrcGateTime() time.Time { return time.Date(2026, 12, 30, 11, 50, 0, 0, time.UTC) }

func hwrcDeadlines(base time.Time) ExecutionDeadlines {
	return ExecutionDeadlines{Task: base.Add(10 * time.Minute),
		Lease: base.Add(9 * time.Minute), Delegation: base.Add(8 * time.Minute)}
}

func hwrcObservation() GateObservation {
	now := hwrcGateTime()
	return GateObservation{RunKey: hwrcKey(), InstanceUID: "uid_1", Revision: 1,
		Decision: DecisionExecute, State: InspectApplied, ExpiresAt: now.Add(10 * time.Minute),
		EffectiveUntil: now.Add(9 * time.Minute), ObservedAt: now.Add(-time.Second)}
}

func hwrcControlSnapshot() ControlSnapshot {
	return ControlSnapshot{Key: hwrcKey(), LastRevision: 1, LastDecision: DecisionExecute,
		AppliedRevision: 1, AppliedDecision: DecisionExecute, InstanceUID: "uid_1", Bound: true}
}

func hwrcGateContext() GateContext {
	now := hwrcGateTime()
	return GateContext{RunKey: hwrcKey(),
		Instance: SandboxInstance{SandboxRef: "sandbox_1", InstanceUID: "uid_1"},
		Now:      now, Deadlines: hwrcDeadlines(now)}
}

// hwrcRuntimeStub 是五语义窄端口的内存实现，只统计调用次数与注入观察。
type hwrcRuntimeStub struct {
	obs                                    GateObservation
	inspectErr, attachErr                  error
	inspectCalls, attachCalls, ensureCalls int
	stopCalls, reclaimCalls                int
}

func (s *hwrcRuntimeStub) Ensure(context.Context, SandboxEnsure) (SandboxInstance, error) {
	s.ensureCalls++
	return SandboxInstance{}, ErrUnavailable
}

func (s *hwrcRuntimeStub) Inspect(context.Context, SandboxRef) (GateObservation, error) {
	s.inspectCalls++
	return s.obs, s.inspectErr
}

func (s *hwrcRuntimeStub) Attach(context.Context, SandboxRef) error {
	s.attachCalls++
	return s.attachErr
}

func (s *hwrcRuntimeStub) Stop(context.Context, SandboxRef, string) error {
	s.stopCalls++
	return nil
}

func (s *hwrcRuntimeStub) Reclaim(context.Context, SandboxRef) error {
	s.reclaimCalls++
	return nil
}

// hwrcAppliedControl 建立已绑定原 UID 且经可信记录生效的 EXECUTE 控制状态。
func hwrcAppliedControl(t *testing.T) *ControlDelivery {
	t.Helper()
	d := NewControlDelivery(hwrcKey())
	if _, err := d.BindInstanceUID("uid_1"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Deliver(hwrcControlRaw(t, hwrcControlFixture(DecisionExecute, 1))); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ApplyEffective(1, DecisionExecute); err != nil {
		t.Fatal(err)
	}
	return d
}

// hwrcGateCase 与三个构造器把门禁反例压缩为可定位的单行表驱动用例。
type hwrcGateCase struct {
	name   string
	mutate func(*GateObservation, *ControlSnapshot, *GateContext)
	want   bool
}

func hwrcObsCase(name string, set func(*GateObservation)) hwrcGateCase {
	return hwrcGateCase{name: name,
		mutate: func(o *GateObservation, _ *ControlSnapshot, _ *GateContext) { set(o) }}
}

func hwrcSnapCase(name string, set func(*ControlSnapshot)) hwrcGateCase {
	return hwrcGateCase{name: name,
		mutate: func(_ *GateObservation, s *ControlSnapshot, _ *GateContext) { set(s) }}
}

func hwrcCtxCase(name string, set func(*GateContext)) hwrcGateCase {
	return hwrcGateCase{name: name,
		mutate: func(_ *GateObservation, _ *ControlSnapshot, c *GateContext) { set(c) }}
}

// hwrcGateCases 登记决定/状态/围栏/版本/期限五类反例与唯一正例。
func hwrcGateCases() []hwrcGateCase {
	return []hwrcGateCase{
		{name: "全部核验通过", want: true,
			mutate: func(*GateObservation, *ControlSnapshot, *GateContext) {}},
		hwrcObsCase("决定为 PREPARE", func(o *GateObservation) { o.Decision = DecisionPrepare }),
		hwrcObsCase("Inspect 为 PENDING", func(o *GateObservation) { o.State = InspectPending }),
		hwrcObsCase("Inspect 为 UNKNOWN", func(o *GateObservation) { o.State = InspectUnknown }),
		hwrcObsCase("Inspect 为 CLOSED", func(o *GateObservation) { o.State = InspectClosed }),
		hwrcObsCase("观察围栏不一致", func(o *GateObservation) { o.RunKey.Claim = "claim_other" }),
		hwrcCtxCase("本地围栏不一致", func(c *GateContext) { c.RunKey.Epoch = 2 }),
		hwrcObsCase("原实例 UID 不一致", func(o *GateObservation) { o.InstanceUID = "uid_other" }),
		hwrcSnapCase("控制未绑定", func(s *ControlSnapshot) { s.Bound = false }),
		hwrcSnapCase("控制绑定别的 UID", func(s *ControlSnapshot) { s.InstanceUID = "uid_other" }),
		hwrcObsCase("观察版本非最新", func(o *GateObservation) { o.Revision = 2 }),
		hwrcSnapCase("生效记录缺版本", func(s *ControlSnapshot) { s.AppliedRevision = 0 }),
		hwrcSnapCase("生效决定非 EXECUTE", func(s *ControlSnapshot) {
			s.AppliedDecision = DecisionPrepare
		}),
		hwrcSnapCase("最后受理决定非 EXECUTE", func(s *ControlSnapshot) {
			s.LastDecision = DecisionPrepare
		}),
		hwrcSnapCase("已决定关闭", func(s *ControlSnapshot) { s.Closed = true }),
		hwrcSnapCase("缺序封闭", func(s *ControlSnapshot) { s.Sealed = true }),
		hwrcSnapCase("出站已封闭", func(s *ControlSnapshot) { s.EgressClosed = true }),
		hwrcSnapCase("撤权待停止", func(s *ControlSnapshot) { s.StopRequested = true }),
		hwrcObsCase("观察时点晚于当前时刻", func(o *GateObservation) {
			o.ObservedAt = hwrcGateTime().Add(time.Minute)
		}),
		hwrcObsCase("许可截止已过", func(o *GateObservation) {
			o.EffectiveUntil = hwrcGateTime().Add(-time.Minute)
		}),
		hwrcCtxCase("权威期限晚于许可截止", func(c *GateContext) {
			c.Deadlines = hwrcDeadlines(c.Now.Add(20 * time.Minute))
		}),
		hwrcCtxCase("权威期限不完整", func(c *GateContext) { c.Deadlines.Delegation = time.Time{} }),
		hwrcCtxCase("权威期限已过", func(c *GateContext) {
			c.Deadlines = hwrcDeadlines(c.Now.Add(-20 * time.Minute))
		}),
	}
}

// TestGateSatisfiedTable 断言仅 EXECUTE + APPLIED 且围栏/版本/期限齐备才通过。
func TestGateSatisfiedTable(t *testing.T) {
	for _, tc := range hwrcGateCases() {
		t.Run(tc.name, func(t *testing.T) {
			o, s, c := hwrcObservation(), hwrcControlSnapshot(), hwrcGateContext()
			tc.mutate(&o, &s, &c)
			if got := GateSatisfied(o, s, c); got != tc.want {
				t.Fatalf("独立门禁结论错误：%v want=%v", got, tc.want)
			}
		})
	}
}

// TestFirstBusinessEgressTable 断言 READY 单独存在或 Inspect 未决时按关闭路径处理。
func TestFirstBusinessEgressTable(t *testing.T) {
	for _, tc := range []struct {
		name       string
		ready      bool
		mutate     func(*GateObservation, *hwrcRuntimeStub)
		wantAllow  bool
		wantAttach int
	}{
		{name: "READY 单独存在", mutate: func(*GateObservation, *hwrcRuntimeStub) {}},
		{name: "Inspect UNKNOWN", ready: true,
			mutate: func(o *GateObservation, _ *hwrcRuntimeStub) { o.State = InspectUnknown }},
		{name: "Inspect PENDING", ready: true,
			mutate: func(o *GateObservation, _ *hwrcRuntimeStub) { o.State = InspectPending }},
		{name: "Inspect CLOSED", ready: true,
			mutate: func(o *GateObservation, _ *hwrcRuntimeStub) { o.State = InspectClosed }},
		{name: "Inspect 不可用", ready: true,
			mutate: func(_ *GateObservation, r *hwrcRuntimeStub) { r.inspectErr = ErrUnavailable }},
		{name: "APPLIED 版本过旧", ready: true,
			mutate: func(o *GateObservation, _ *hwrcRuntimeStub) { o.Revision = 2 }},
		{name: "Attach 失败", ready: true,
			mutate:     func(_ *GateObservation, r *hwrcRuntimeStub) { r.attachErr = ErrUnavailable },
			wantAttach: 1},
		{name: "全条件通过", ready: true, wantAllow: true, wantAttach: 1,
			mutate: func(*GateObservation, *hwrcRuntimeStub) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl, end := hwrcAppliedControl(t), NewEndPath()
			r := &hwrcRuntimeStub{obs: hwrcObservation()}
			tc.mutate(&r.obs, r)
			gate := &EgressGate{Control: ctrl, Runtime: r}
			allowed, err := gate.FirstBusinessEgress(context.Background(), hwrcGateContext(), tc.ready, end)
			if allowed != tc.wantAllow {
				t.Fatalf("首次业务出站结论错误：%v want=%v", allowed, tc.wantAllow)
			}
			if tc.wantAllow {
				if err != nil || end.Snapshot().EgressClosed || ctrl.Snapshot().EgressClosed {
					t.Fatalf("合法门禁不应进入关闭路径：err=%v", err)
				}
			} else {
				if got := hwrcCode(t, err); got != specconst.CodeStateConflict {
					t.Fatalf("阻断选码错误：%d", got)
				}
				if !end.Snapshot().EgressClosed || !end.Snapshot().InFlightAborted ||
					!ctrl.Snapshot().StopRequested {
					t.Fatal("阻断后未按关闭路径立即封闭出站")
				}
			}
			if r.attachCalls != tc.wantAttach || r.ensureCalls != 0 || r.stopCalls != 0 {
				t.Fatalf("窄端口副作用不一致：attach=%d ensure=%d stop=%d",
					r.attachCalls, r.ensureCalls, r.stopCalls)
			}
		})
	}
}

// TestSixBoundariesDefaultDenyTable 核对六类边界登记与默认拒绝进出站。
func TestSixBoundariesDefaultDenyTable(t *testing.T) {
	want := []SandboxBoundary{BoundaryInstance, BoundaryPermission, BoundaryFiles,
		BoundaryCapacity, BoundaryNetwork, BoundaryTools}
	for _, tc := range []struct {
		name   string
		mutate func([]BoundaryRule)
		want   bool
	}{
		{name: "六类边界齐全", mutate: func([]BoundaryRule) {}, want: true},
		{name: "缺少网络边界", mutate: func(r []BoundaryRule) { _ = r }, want: false},
		{name: "出站默认拒绝被改写", mutate: func(r []BoundaryRule) { r[0].OutboundDenied = false }},
		{name: "入站默认拒绝被改写", mutate: func(r []BoundaryRule) { r[1].InboundDenied = false }},
		{name: "规则为空", mutate: func(r []BoundaryRule) { r[2].Rules = nil }},
		{name: "登记为空", mutate: func(r []BoundaryRule) { _ = r }, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rules := SixBoundaries()
			if tc.name == "缺少网络边界" {
				rules = rules[:len(rules)-1]
			}
			if tc.name == "登记为空" {
				rules = nil
			}
			if len(rules) == len(want) {
				for i, rule := range rules {
					if rule.Boundary != want[i] {
						t.Fatalf("边界登记顺序不一致：%s", rule.Boundary)
					}
				}
			}
			tc.mutate(rules)
			if got := DefaultDenyVerified(rules); got != tc.want {
				t.Fatalf("默认拒绝结论错误：%v want=%v", got, tc.want)
			}
		})
	}
}

// TestNetworkEgressDeniesNonTargetsTable 断言非目标网络出站被默认拒绝阻断。
func TestNetworkEgressDeniesNonTargetsTable(t *testing.T) {
	for _, tc := range []struct {
		name      string
		kind      string
		verified  bool
		other     bool
		breakRule bool
		want      bool
	}{
		{name: "本次模型代理固定端点", kind: TargetModelProxy, verified: true, want: true},
		{name: "已批准业务 MCP", kind: TargetApprovedMCP, verified: true, want: true},
		{name: "模型代理未核验", kind: TargetModelProxy},
		{name: "围栏不一致", kind: TargetModelProxy, verified: true, other: true},
		{name: "任意公网", kind: "PUBLIC_INTERNET", verified: true},
		{name: "元数据服务", kind: "METADATA", verified: true},
		{name: "其他沙箱", kind: "OTHER_SANDBOX", verified: true},
		{name: "控制面", kind: "CONTROL_PLANE", verified: true},
		{name: "管理网", kind: "MANAGEMENT_NETWORK", verified: true},
		{name: "默认拒绝登记被破坏", kind: TargetModelProxy, verified: true, breakRule: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := hwrcKey()
			fence := key
			if tc.other {
				fence.Claim = "claim_other"
			}
			rules := SixBoundaries()
			if tc.breakRule {
				rules[4].OutboundDenied = false
			}
			target := NetworkTarget{Kind: tc.kind, Verified: tc.verified, Fence: fence}
			if got := NetworkEgressAllowed(key, target, rules); got != tc.want {
				t.Fatalf("网络出站结论错误：%v want=%v", got, tc.want)
			}
		})
	}
}

// TestVerifyEnsureBackendTable 断言未核验后端与候选后端均拒绝 Ensure。
func TestVerifyEnsureBackendTable(t *testing.T) {
	matching, err := DecodeEvidence(hwrcControlRaw(t, hwrcEvidenceFixture(EvidenceRunning, CapacityPending)))
	if err != nil {
		t.Fatal(err)
	}
	mismatched := matching
	backend := BackendKubernetesGvisor
	mismatched.Backend = &backend
	invalid := matching
	invalid.CapacityEvidenceRef, invalid.CapacityState = nil, CapacityReleased
	for _, tc := range []struct {
		name     string
		backend  string
		evidence *Evidence
		wantErr  bool
	}{
		{name: "已核验 Docker gVisor", backend: BackendDockerGvisor},
		{name: "已核验 Kubernetes gVisor 且证据一致", backend: BackendKubernetesGvisor,
			evidence: &mismatched},
		{name: "后端与证据不一致", backend: BackendDockerGvisor, evidence: &mismatched, wantErr: true},
		{name: "证据组合非法", backend: BackendDockerGvisor, evidence: &invalid, wantErr: true},
		{name: "本机隔离开发档", backend: "LOCAL_RUNC", wantErr: true},
		{name: "Kata 备选", backend: "KATA", wantErr: true},
		{name: "Firecracker 备选", backend: "FIRECRACKER", wantErr: true},
		{name: "双后端复验结论", backend: "DUAL_BACKEND", wantErr: true},
		{name: "后端为空", backend: "", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := SandboxEnsure{RunKey: hwrcKey(), Backend: tc.backend}
			got := VerifyEnsureBackend(req, tc.evidence)
			if tc.wantErr {
				if hwrcCode(t, got) != specconst.CodeStateConflict {
					t.Fatalf("未核验后端选码错误：%v", got)
				}
				hwrcCause(t, got)
			} else if got != nil {
				t.Fatalf("已核验后端被拒绝：%v", got)
			}
			if LocalDevelopmentBackend() != "" || len(CandidateBackendEvidence()) != 0 {
				t.Fatal("不得回落本机开发档或生成候选后端证据")
			}
			want := []string{BackendDockerGvisor, BackendKubernetesGvisor}
			if !slices.Equal(VerifiedBackends(), want) {
				t.Fatalf("已核验后端枚举越界：%v", VerifiedBackends())
			}
		})
	}
}

// TestCreationUnknownChecksOriginalTable 断言创建超时只查原对象、不重建第二实例。
func TestCreationUnknownChecksOriginalTable(t *testing.T) {
	for _, tc := range []struct {
		name       string
		state      string
		uid        string
		inspectErr error
		wantCode   int
	}{
		{name: "原对象仍 PENDING", state: InspectPending, uid: "uid_1"},
		{name: "原对象 UNKNOWN", state: InspectUnknown, uid: "uid_1"},
		{name: "原对象已 APPLIED", state: InspectApplied, uid: "uid_1"},
		{name: "创建响应超时", state: InspectUnknown, uid: "uid_1",
			inspectErr: context.DeadlineExceeded, wantCode: specconst.CodeAuthorizationDown},
		{name: "原 UID 被替换", state: InspectApplied, uid: "uid_other",
			wantCode: specconst.CodeStateConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &hwrcRuntimeStub{obs: GateObservation{RunKey: hwrcKey(),
				InstanceUID: tc.uid, State: tc.state}, inspectErr: tc.inspectErr}
			original := SandboxInstance{SandboxRef: "sandbox_1", InstanceUID: "uid_1"}
			out, err := VerifyCreationUnknown(context.Background(), r, hwrcKey(), original)
			if !out.CheckedOriginal || out.RebuildCount != 0 || out.RestartCount != 0 ||
				out.JobRetryCount != 0 {
				t.Fatalf("创建未知后出现重建或重启副作用：%+v", out)
			}
			if r.ensureCalls != 0 || r.stopCalls != 0 || r.reclaimCalls != 0 || r.inspectCalls != 1 {
				t.Fatalf("创建未知未只按原对象查证：ensure=%d inspect=%d",
					r.ensureCalls, r.inspectCalls)
			}
			if tc.wantCode != 0 {
				if got := hwrcCode(t, err); got != tc.wantCode || out.State != "" {
					t.Fatalf("未知不得伪造原对象状态：%d out=%+v", got, out)
				}
				if tc.inspectErr != nil && specconst.StatusOf(tc.wantCode) != 503 {
					t.Fatal("超时未按正式依赖错误返回")
				}
			} else if err != nil || out.State != tc.state || out.InstanceUID != "uid_1" {
				t.Fatalf("原对象查证结论错误：out=%+v err=%v", out, err)
			}
		})
	}
}

// TestSerialSlotJournalIsolationTable 断言首期串行执行位与 journal 不跨围栏共享。
func TestSerialSlotJournalIsolationTable(t *testing.T) {
	type step struct {
		key     inputRunKey
		journal string
		release bool
		wantErr bool
	}
	other := hwrcKey()
	other.Claim = "claim_other"
	for _, tc := range []struct {
		name        string
		steps       []step
		wantJournal string
	}{
		{name: "同键同 journal 幂等", wantJournal: "journal_a",
			steps: []step{{hwrcKey(), "journal_a", false, false},
				{hwrcKey(), "journal_a", false, false}}},
		{name: "异围栏复用 journal 拒绝", wantJournal: "journal_a",
			steps: []step{{hwrcKey(), "journal_a", false, false}, {other, "journal_a", false, true}}},
		{name: "执行位被占用拒绝", wantJournal: "journal_a",
			steps: []step{{hwrcKey(), "journal_a", false, false}, {other, "journal_b", false, true}}},
		{name: "释放后新围栏用新 journal", wantJournal: "journal_a",
			steps: []step{{hwrcKey(), "journal_a", false, false},
				{hwrcKey(), "", true, false}, {other, "journal_b", false, false}}},
		{name: "空 journal 拒绝", steps: []step{{hwrcKey(), "", false, true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slot := NewSerialExecutionSlot()
			for i, s := range tc.steps {
				if s.release {
					slot.Release(s.key)
					continue
				}
				err := slot.Acquire(s.key, s.journal)
				if (err != nil) != s.wantErr {
					t.Fatalf("第 %d 步串行位结论错误：err=%v wantErr=%v", i, err, s.wantErr)
				}
				if s.wantErr && hwrcCode(t, err) != specconst.CodeStateConflict {
					t.Fatalf("第 %d 步选码错误：%v", i, err)
				}
			}
			// journal 归属只认本围栏；拒绝空 journal 或跨围栏复用后不得出现共享记录。
			journal, ok := slot.JournalFor(hwrcKey())
			if journal != tc.wantJournal || ok != (tc.wantJournal != "") {
				t.Fatalf("journal 归属不一致：%s %v want=%s", journal, ok, tc.wantJournal)
			}
		})
	}
}

// TestNewTimeCandidatesRemainPendingAndOff 断言两个新候选与既有时间档默认关闭。
func TestNewTimeCandidatesRemainPendingAndOff(t *testing.T) {
	seen := map[CandidateID]bool{}
	for _, c := range Candidates() {
		seen[c.ID] = true
		if c.Status != GatePendingStatus || c.Enabled {
			t.Fatalf("候选 %s 状态被提级或默认启用", c.ID)
		}
	}
	if len(seen) < 14 {
		t.Fatalf("两个独立候选未登记：%d", len(seen))
	}
	for _, id := range []CandidateID{
		CandidateExpiresBaseline90s, CandidateEffectiveUpperBound40s,
		CandidateEgressProtection, CandidateStopDelivery, CandidateDualBackend,
	} {
		t.Run(string(id), func(t *testing.T) {
			if !seen[id] {
				t.Fatalf("候选 %s 未登记", id)
			}
			// 显式启用配置被忽略，候选一律保持默认关闭。
			if CandidateEnabled(id, false) || CandidateEnabled(id, true) {
				t.Fatalf("候选 %s 启用请求被接受", id)
			}
		})
	}
	if len(CandidateRoutes()) != 0 {
		t.Fatal("候选默认关闭时不得登记入口")
	}
}

// TestNoBusinessListeningRoutesAndNonBusinessReadyz 断言 /readyz 仍是非业务健康探测。
func TestNoBusinessListeningRoutesAndNonBusinessReadyz(t *testing.T) {
	src, err := os.ReadFile("../../cmd/harness-worker/main.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(src)
	if !strings.Contains(text, `"GET /readyz"`) || strings.Count(text, "mux.HandleFunc(") != 1 ||
		strings.Contains(text, "mux.Handle(") {
		t.Fatal("组合根不得注册业务监听路由，/readyz 应是唯一入口")
	}
	if strings.Contains(text, "/internal/v1/") || strings.Contains(text, "/artifact") {
		t.Fatal("组合根不得出现业务路径")
	}
	for _, banned := range []string{"EXPIRES_AT_MINUS_90S_BASELINE", "EFFECTIVE_UNTIL_MINUS_40S_BOUND",
		"EGRESS_PROTECTION_20S", "STOP_DELIVERY_40S", "KATA", "FIRECRACKER"} {
		if strings.Contains(text, banned) {
			t.Fatalf("组合根不得引用候选或备选后端标识：%s", banned)
		}
	}
	// 健康探测只写固定状态码，不输出业务正文或候选后端证据。
	if strings.Count(text, "w.WriteHeader(") != 2 || strings.Contains(text, "w.Write(") ||
		!strings.Contains(text, "Cache-Control") {
		t.Fatal("/readyz 不是固定状态码的非业务健康探测")
	}
	if len(CandidateRoutes()) != 0 || len(CandidateBackendEvidence()) != 0 ||
		LocalDevelopmentBackend() != "" {
		t.Fatal("候选路由、候选后端证据或本机开发档回落不应存在")
	}
}
