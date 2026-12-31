package worker

// 本文件用表驱动 t.Run 覆盖 HWRC-01 的控制线规、连续 revision 投递、
// CLOSE 永久优先、撤权立即封闭与 EXECUTE 先到仅 PENDING；
// 同时覆盖 HWRC-05 的四步结束路径、独立停止事实与并发停止路径。
// 断言只证明隔离实现行为，不代表联签、真实联验或生产放行证据。

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 测试夹具只承接评审稿既有字段，不新增协议字段或业务监听。
func hwrcKey() inputRunKey {
	return inputRunKey{Task: "task_a", Attempt: "attempt_a", Claim: "claim_a", Epoch: 1}
}

func hwrcControlFixture(decision string, revision int64) map[string]any {
	v := map[string]any{
		"tenant_id": "tenant_a", "environment_ref": "env_a", "lane_ref": "lane_a",
		"worker_ref": "worker_a", "registration_ref": "registration_a",
		"backend": BackendDockerGvisor, "task_id": "task_a", "attempt_id": "attempt_a",
		"claim_id": "claim_a", "epoch": int64(1), "revision": revision, "decision": decision,
		"expires_at": "2026-12-30T12:00:00Z", "effective_until": "2026-12-30T11:59:00Z",
	}
	if decision == DecisionClose {
		delete(v, "expires_at")
		delete(v, "effective_until")
	}
	return v
}

// hwrcSet 与 hwrcDel 是报文字段替换夹具，避免表驱动用例重复闭包文本。
func hwrcSet(key string, value any) func(map[string]any) {
	return func(v map[string]any) { v[key] = value }
}

func hwrcDel(key string) func(map[string]any) {
	return func(v map[string]any) { delete(v, key) }
}

func hwrcControlRaw(t *testing.T, v map[string]any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// hwrcCode 核对错误带已登记六位码、可安全展示描述，且状态等式沿用 specconst。
func hwrcCode(t *testing.T, err error) int {
	t.Helper()
	if err == nil {
		t.Fatal("期望带登记码的拒绝错误")
	}
	code, message, ok := specconst.CodeOf(err)
	if !ok || message == "" {
		t.Fatalf("错误缺少登记码或安全描述：%v", err)
	}
	if _, registered := specconst.RegisteredCodes()[code]; !registered {
		t.Fatalf("使用未登记编号：%d", code)
	}
	if specconst.StatusOf(code) != code/specconst.StatusScale {
		t.Fatal("同步错误状态等式不成立")
	}
	return code
}

func hwrcCause(t *testing.T, err error) {
	t.Helper()
	if errors.Unwrap(err) == nil {
		t.Fatalf("错误缺少原因链：%v", err)
	}
}

// TestDecodeControlDecisionTable 核对 12 必填、条件 if/then、枚举与严格解码反例。
func TestDecodeControlDecisionTable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		decision string
		revision int64
		mutate   func(map[string]any)
		raw      string
		wantOK   bool
	}{
		{name: "PREPARE 首版", decision: DecisionPrepare, revision: 1, wantOK: true},
		{name: "EXECUTE 连续版", decision: DecisionExecute, revision: 2, wantOK: true},
		{name: "CLOSE 不带期限", decision: DecisionClose, revision: 3, wantOK: true},
		{name: "缺必填 tenant_id", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { delete(v, "tenant_id") }},
		{name: "未知字段", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { v["extra"] = "x" }},
		{name: "CLOSE 携带 expires_at", decision: DecisionClose, revision: 2,
			mutate: func(v map[string]any) { v["expires_at"] = "2026-12-30T12:00:00Z" }},
		{name: "PREPARE 缺 effective_until", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { delete(v, "effective_until") }},
		{name: "条件字段为 null", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { v["effective_until"] = nil }},
		{name: "后端非目标档", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { v["backend"] = "LOCAL_RUNC" }},
		{name: "决定未知", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { v["decision"] = "OPEN" }},
		{name: "epoch 越界", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { v["epoch"] = int64(0) }},
		{name: "revision 越界", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { v["revision"] = int64(maxEpoch + 1) }},
		{name: "有效截止晚于租约截止", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { v["effective_until"] = "2026-12-30T12:01:00Z" }},
		{name: "Id 为空串", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { v["tenant_id"] = "" }},
		{name: "期限格式错误", decision: DecisionPrepare, revision: 1,
			mutate: func(v map[string]any) { v["expires_at"] = "not-a-time" }},
		{name: "重复键", raw: `{"tenant_id":"tenant_a","decision":"PREPARE","decision":"CLOSE"}`},
		{name: "尾随第二对象", raw: `{"tenant_id":"tenant_a"} {"tenant_id":"tenant_a"}`},
		{name: "非对象报文", raw: `[1,2]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.raw)
			if tc.raw == "" {
				v := hwrcControlFixture(tc.decision, tc.revision)
				if tc.mutate != nil {
					tc.mutate(v)
				}
				raw = hwrcControlRaw(t, v)
			}
			c, err := DecodeControlDecision(raw)
			if tc.wantOK {
				if err != nil || !c.valid() || c.runKey() != hwrcKey() {
					t.Fatalf("合法控制决定被拒绝：c=%+v err=%v", c, err)
				}
				return
			}
			if err == nil || c != (ControlDecision{}) {
				t.Fatalf("反例未拒绝：c=%+v err=%v", c, err)
			}
			if got := hwrcCode(t, err); got != specconst.CodeInvalidStructure {
				t.Fatalf("结构反例选码错误：%d", got)
			}
			if !errors.Is(err, errControlShape) {
				t.Fatal("结构反例缺少登记哨兵原因")
			}
			hwrcCause(t, err)
		})
	}
}

type hwrcStep struct {
	decision string
	revision int64
	mutate   func(map[string]any)
}

// TestControlDeliveryRevisionOrderTable 覆盖缺序、乱序、重复与关闭后只投 CLOSE。
// 每项都断言拒绝后的状态与投递台账副作用，且受理不推进生效记录。
// hwrcRevisionCase 是连续 revision 投递表驱动用例的字段集合。
type hwrcRevisionCase struct {
	name          string
	steps         []hwrcStep
	wantAccepted  int
	wantRevision  int64
	wantSealed    bool
	wantClosed    bool
	wantEgress    bool
	wantErrCode   int
	wantDecisions []string
}

// hwrcRevisionCases 登记缺序、乱序、重复、CLOSE 优先与跨版本等反例。
func hwrcRevisionCases() []hwrcRevisionCase {
	return []hwrcRevisionCase{
		{name: "首版 1 PREPARE", steps: []hwrcStep{{DecisionPrepare, 1, nil}},
			wantAccepted: 1, wantRevision: 1, wantDecisions: []string{DecisionPrepare}},
		{name: "PREPARE 1 后连续 EXECUTE 2",
			steps:        []hwrcStep{{DecisionPrepare, 1, nil}, {DecisionExecute, 2, nil}},
			wantAccepted: 2, wantRevision: 2, wantDecisions: []string{DecisionPrepare, DecisionExecute}},
		{name: "缺序 EXECUTE 3",
			steps:        []hwrcStep{{DecisionPrepare, 1, nil}, {DecisionExecute, 3, nil}},
			wantAccepted: 1, wantRevision: 1, wantSealed: true, wantEgress: true,
			wantErrCode: specconst.CodeStateConflict, wantDecisions: []string{DecisionPrepare}},
		{name: "乱序回退版本",
			steps: []hwrcStep{{DecisionPrepare, 1, nil}, {DecisionExecute, 2, nil},
				{DecisionPrepare, 1, nil}},
			wantAccepted: 2, wantRevision: 2, wantSealed: true, wantEgress: true,
			wantErrCode: specconst.CodeStateConflict},
		{name: "同版本重复投递",
			steps:        []hwrcStep{{DecisionPrepare, 1, nil}, {DecisionPrepare, 1, nil}},
			wantAccepted: 1, wantRevision: 1, wantSealed: true, wantEgress: true,
			wantErrCode: specconst.CodeStateConflict},
		{name: "同版本异参投递",
			steps:        []hwrcStep{{DecisionPrepare, 1, nil}, {DecisionExecute, 1, nil}},
			wantAccepted: 1, wantRevision: 1, wantSealed: true, wantEgress: true,
			wantErrCode: specconst.CodeStateConflict},
		{name: "已关闭后只投 CLOSE",
			steps: []hwrcStep{{DecisionPrepare, 1, nil}, {DecisionClose, 2, nil},
				{DecisionExecute, 3, nil}},
			wantAccepted: 2, wantRevision: 2, wantClosed: true, wantEgress: true,
			wantErrCode:   specconst.CodeStateConflict,
			wantDecisions: []string{DecisionPrepare, DecisionClose}},
		{name: "CLOSE 允许跨版本",
			steps:        []hwrcStep{{DecisionPrepare, 1, nil}, {DecisionClose, 5, nil}},
			wantAccepted: 2, wantRevision: 5, wantClosed: true, wantEgress: true,
			wantDecisions: []string{DecisionPrepare, DecisionClose}},
		{name: "同版本同内容重投 CLOSE",
			steps: []hwrcStep{{DecisionPrepare, 1, nil}, {DecisionClose, 2, nil},
				{DecisionClose, 2, nil}},
			wantAccepted: 2, wantRevision: 2, wantClosed: true, wantEgress: true,
			wantDecisions: []string{DecisionPrepare, DecisionClose}},
		{name: "异 run_key 拒绝",
			steps: []hwrcStep{{DecisionPrepare, 1, nil},
				{DecisionExecute, 2, hwrcSet("claim_id", "claim_other")}},
			wantAccepted: 1, wantRevision: 1, wantErrCode: specconst.CodeStateConflict,
			wantDecisions: []string{DecisionPrepare}},
	}
}

// TestControlDeliveryRevisionOrderTable 断言拒绝后的状态与投递台账副作用。
func TestControlDeliveryRevisionOrderTable(t *testing.T) {
	for _, tc := range hwrcRevisionCases() {
		t.Run(tc.name, func(t *testing.T) {
			hwrcAssertRevisionCase(t, tc)
		})
	}
}

// hwrcAssertRevisionCase 逐项核对受理台账、生效记录与封闭结论。
func hwrcAssertRevisionCase(t *testing.T, tc hwrcRevisionCase) {
	t.Helper()
	d := NewControlDelivery(hwrcKey())
	var lastErr error
	for _, step := range tc.steps {
		v := hwrcControlFixture(step.decision, step.revision)
		if step.mutate != nil {
			step.mutate(v)
		}
		_, lastErr = d.Deliver(hwrcControlRaw(t, v))
	}
	if tc.wantErrCode != 0 {
		if got := hwrcCode(t, lastErr); got != tc.wantErrCode {
			t.Fatalf("拒绝选码错误：%d want=%d", got, tc.wantErrCode)
		}
		hwrcCause(t, lastErr)
	} else if lastErr != nil {
		t.Fatalf("合法投递被拒绝：%v", lastErr)
	}
	s := d.Snapshot()
	if s.LastRevision != tc.wantRevision || s.Sealed != tc.wantSealed ||
		s.Closed != tc.wantClosed || s.EgressClosed != tc.wantEgress {
		t.Fatalf("拒绝后状态与预期不符：%+v", s)
	}
	if s.AppliedDecision != "" || s.AppliedRevision != 0 {
		t.Fatalf("控制受理不应推进生效记录：%+v", s)
	}
	if !d.OutboundDecisionAllowed(DecisionClose) || d.OutboundDecisionAllowed("OPEN") {
		t.Fatal("投递白名单未按三态固定")
	}
	if (tc.wantSealed || tc.wantClosed) && d.OutboundDecisionAllowed(DecisionExecute) {
		t.Fatal("封闭后不得再投许可")
	}
	deliveries := d.Deliveries()
	if len(deliveries) != tc.wantAccepted {
		t.Fatalf("投递台账副作用不一致：%d want=%d", len(deliveries), tc.wantAccepted)
	}
	for i, want := range tc.wantDecisions {
		if deliveries[i].Decision != want {
			t.Fatalf("投递顺序不一致：%s want=%s", deliveries[i].Decision, want)
		}
	}
}

// TestControlClosePrioritySideEffectsTable 断言关闭后任何许可都不改变状态与台账。
func TestControlClosePrioritySideEffectsTable(t *testing.T) {
	for _, tc := range []struct {
		name     string
		decision string
		revision int64
		wantErr  bool
	}{
		{name: "关闭后投 EXECUTE", decision: DecisionExecute, revision: 3, wantErr: true},
		{name: "关闭后投 PREPARE", decision: DecisionPrepare, revision: 3, wantErr: true},
		{name: "关闭后投旧版 CLOSE", decision: DecisionClose, revision: 1, wantErr: true},
		{name: "同版本同内容 CLOSE 重投", decision: DecisionClose, revision: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := NewControlDelivery(hwrcKey())
			if _, err := d.Deliver(hwrcControlRaw(t, hwrcControlFixture(DecisionPrepare, 1))); err != nil {
				t.Fatal(err)
			}
			if _, err := d.Deliver(hwrcControlRaw(t, hwrcControlFixture(DecisionClose, 2))); err != nil {
				t.Fatal(err)
			}
			before := d.Snapshot()
			_, err := d.Deliver(hwrcControlRaw(t, hwrcControlFixture(tc.decision, tc.revision)))
			if tc.wantErr {
				if got := hwrcCode(t, err); got != specconst.CodeStateConflict {
					t.Fatalf("关闭后拒绝选码错误：%d", got)
				}
			} else if err != nil {
				t.Fatalf("同版本同内容重投被拒绝：%v", err)
			}
			if after := d.Snapshot(); after != before {
				t.Fatalf("关闭后状态被改写：before=%+v after=%+v", before, after)
			}
			if got := len(d.Deliveries()); got != 2 {
				t.Fatalf("关闭后投递台账被追加：%d", got)
			}
			if !before.EgressClosed || d.EgressAllowed() || !before.StopRequested {
				t.Fatalf("CLOSE 未立即封闭出站并请求停止：%+v", before)
			}
		})
	}
}

// TestControlRevokeClosesImmediatelyWithoutPolling 断言撤权即刻封闭，不等轮询或续租。
func TestControlRevokeClosesImmediatelyWithoutPolling(t *testing.T) {
	d := NewControlDelivery(hwrcKey())
	if _, err := d.BindInstanceUID("uid_1"); err != nil {
		t.Fatal(err)
	}
	for _, step := range []hwrcStep{{DecisionPrepare, 1, nil}, {DecisionExecute, 2, nil}} {
		raw := hwrcControlRaw(t, hwrcControlFixture(step.decision, step.revision))
		if _, err := d.Deliver(raw); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.ApplyEffective(2, DecisionExecute); err != nil || !d.EgressAllowed() {
		t.Fatalf("生效记录未按预期建立：err=%v", err)
	}
	// 立即断言，不经过任何轮询、心跳、续租或计时等待。
	snap := d.Revoke()
	if !snap.EgressClosed || !snap.StopRequested || d.EgressAllowed() {
		t.Fatalf("撤权未立即封闭出站：%+v", snap)
	}
	_, err := d.Deliver(hwrcControlRaw(t, hwrcControlFixture(DecisionPrepare, 3)))
	if got := hwrcCode(t, err); got != specconst.CodeStateConflict {
		t.Fatalf("撤权后许可未拒绝：%d", got)
	}
	if len(d.Deliveries()) != 2 {
		t.Fatal("撤权后投递台账被追加")
	}
}

// TestControlExecuteBeforeBindingOnlyPending 断言 EXECUTE 先到仅 PENDING 且受理≠生效。
func TestControlExecuteBeforeBindingOnlyPending(t *testing.T) {
	d := NewControlDelivery(hwrcKey())
	s, err := d.Deliver(hwrcControlRaw(t, hwrcControlFixture(DecisionExecute, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if !s.PendingExecute || s.Bound || s.PrepareRevision != 0 ||
		s.AppliedDecision != "" || s.AppliedRevision != 0 || d.EgressAllowed() {
		t.Fatalf("EXECUTE 先到应仅 PENDING 且不生效：%+v", s)
	}
	s, err = d.BindInstanceUID("uid_1")
	if err != nil || !s.Bound || !s.PendingExecute || s.AppliedDecision != "" {
		t.Fatalf("绑定原 UID 不得直接推进生效：s=%+v err=%v", s, err)
	}
	s, err = d.ApplyEffective(1, DecisionExecute)
	if err != nil || s.AppliedDecision != DecisionExecute || s.PendingExecute || !d.EgressAllowed() {
		t.Fatalf("可信生效记录未推进：s=%+v err=%v", s, err)
	}
	// 后续 PREPARE 不回退已保留的 EXECUTE 决定，也不刷新创建资格到已生效版本。
	s, err = d.Deliver(hwrcControlRaw(t, hwrcControlFixture(DecisionPrepare, 2)))
	if err != nil || s.ExecuteRevision != 1 || s.PrepareRevision != 2 ||
		s.AppliedDecision != DecisionExecute || s.AppliedRevision != 1 {
		t.Fatalf("PREPARE 不应回退 EXECUTE 或改写生效版本：s=%+v err=%v", s, err)
	}
}

// hwrcEndFacts 是隔离测试用的独立核验端口夹具，不调用网络或外部 SDK。
type hwrcEndFacts struct {
	tree, network, reclaim bool
	errAt                  string
	err                    error
}

func (f hwrcEndFacts) fault(at string) error {
	if f.errAt == at {
		return f.err
	}
	return nil
}

func (f hwrcEndFacts) ProcessTreeExited(context.Context, inputRunKey) (bool, error) {
	return f.tree, f.fault("tree")
}

func (f hwrcEndFacts) NetworkIsolated(context.Context, inputRunKey) (bool, error) {
	return f.network, f.fault("network")
}

func (f hwrcEndFacts) ReclaimConfirmed(context.Context, inputRunKey) (bool, error) {
	return f.reclaim, f.fault("reclaim")
}

// TestEndPathFourStepsTable 覆盖四步编排、UNKNOWN 阻断重启与错误选码。
func TestEndPathFourStepsTable(t *testing.T) {
	for _, tc := range []struct {
		name           string
		facts          hwrcEndFacts
		wantVerdict    string
		wantErrCode    int
		wantReportable bool
	}{
		{name: "三项事实独立证实", facts: hwrcEndFacts{tree: true, network: true, reclaim: true},
			wantVerdict: EvidenceStopped, wantReportable: true},
		{name: "进程树不可证", facts: hwrcEndFacts{network: true, reclaim: true},
			wantVerdict: EvidenceUnknown},
		{name: "网络隔离核验不可用", facts: hwrcEndFacts{tree: true, reclaim: true,
			errAt: "network", err: context.DeadlineExceeded},
			wantVerdict: EvidenceUnknown, wantErrCode: specconst.CodeAuthorizationDown},
		{name: "回收事实不可证", facts: hwrcEndFacts{tree: true, network: true},
			wantVerdict: EvidenceUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewEndPath()
			first := p.CloseAdmission()
			if !first.EgressClosed || !first.StopRequested || !first.InFlightAborted ||
				first.Step != endStepVerify || first.Verdict != EvidenceUnknown {
				t.Fatalf("第一步未关闭新准入并中止在途：%+v", first)
			}
			verdict, err := p.VerifyIndependent(context.Background(), tc.facts, hwrcKey())
			if verdict != tc.wantVerdict {
				t.Fatalf("独立核验结论错误：%s want=%s", verdict, tc.wantVerdict)
			}
			if tc.wantErrCode != 0 {
				if got := hwrcCode(t, err); got != tc.wantErrCode || specconst.StatusOf(got) != 503 {
					t.Fatalf("权威不可用未按 503002 返回：%d err=%v", got, err)
				}
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("超时原因链丢失")
				}
			} else if tc.wantVerdict == EvidenceUnknown && err == nil {
				t.Fatal("事实不可证时应返回拒绝错误")
			}
			report, reportErr := p.ConditionalReport()
			hand, handErr := p.HandOffToTaskCenter()
			s := p.Snapshot()
			if report != tc.wantReportable || hand != tc.wantReportable ||
				s.ReportAllowed != tc.wantReportable || s.HandedOff != tc.wantReportable {
				t.Fatalf("有条件报告／恢复步骤与结论不符：%+v", s)
			}
			if !tc.wantReportable && (reportErr == nil || handErr == nil) {
				t.Fatal("UNKNOWN 不得允许报告或交恢复")
			}
			if s.RestartBlocked != !tc.wantReportable {
				t.Fatalf("重启阻断结论错误：%+v", s)
			}
		})
	}
}

// TestEndPathBestEffortSignalDoesNotClaimDescendants 断言进程组信号不冒充独立证明。
func TestEndPathBestEffortSignalDoesNotClaimDescendants(t *testing.T) {
	p := NewEndPath()
	p.CloseAdmission()
	s := p.RecordProcessGroupSignal()
	if !s.BestEffortSignal || s.Verdict != EvidenceUnknown || !s.RestartBlocked {
		t.Fatalf("进程组信号不得宣称 SDK 后代已结束：%+v", s)
	}
	if _, err := p.ConditionalReport(); err == nil || !p.Snapshot().RestartBlocked {
		t.Fatal("未独立证明时不得报告或解除重启阻断")
	}
}

// TestEndPathConcurrentStopPath 用并发调用覆盖停止路径的竞态与幂等性。
func TestEndPathConcurrentStopPath(t *testing.T) {
	p := NewEndPath()
	facts := hwrcEndFacts{tree: true, network: true, reclaim: true}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			switch n % 5 {
			case 0:
				p.CloseAdmission()
			case 1:
				_, _ = p.VerifyIndependent(context.Background(), facts, hwrcKey())
			case 2:
				p.RecordProcessGroupSignal()
			case 3:
				_, _ = p.ConditionalReport()
			case 4:
				_, _ = p.HandOffToTaskCenter()
			}
		}(i)
	}
	wg.Wait()
	// 按当前步骤收敛到四步终态；并发只允许一次第一步状态转移。
	p.CloseAdmission()
	for i := 0; i < 10 && p.Snapshot().Step < endStepDone; i++ {
		switch p.Snapshot().Step {
		case endStepVerify:
			_, _ = p.VerifyIndependent(context.Background(), facts, hwrcKey())
		case endStepReport:
			_, _ = p.ConditionalReport()
		case endStepHandoff:
			_, _ = p.HandOffToTaskCenter()
		}
	}
	s := p.Snapshot()
	if s.StopTransitions != 1 || !s.EgressClosed || !s.InFlightAborted ||
		s.Step != endStepDone || s.Verdict != EvidenceStopped || s.RestartBlocked || !s.HandedOff {
		t.Fatalf("并发停止路径状态不一致：%+v", s)
	}
}
