package worker

// 本文件用表驱动 t.Run 核对 HWCD-01 的门禁正例与四类反例。
// 测试只使用仓内窄端口与内存事实，不依赖外部 SDK、网络或真实联验回执。
// 断言覆盖已登记码、失败关闭、封闭出站与不回落静态开发 token。

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// gateAuthorityFunc 让测试把权威读端限定为可控的函数，不构造网络服务。
type gateAuthorityFunc func(context.Context, InvocationGateBinding) (InvocationGateReceipt, error)

func (f gateAuthorityFunc) ReadAttemptInvocationGate(
	ctx context.Context, b InvocationGateBinding,
) (InvocationGateReceipt, error) {
	return f(ctx, b)
}

func gateTestFence() InvocationGateFence {
	return InvocationGateFence{
		Scope: Scope{Tenant: "tenant", Environment: "environment", Lane: "lane", Worker: "worker"},
		Claim: Claim{ID: "claim1", Task: "task1", Attempt: "attempt1", Epoch: 1,
			Expires: time.Now().Add(time.Hour), Delegation: "delegation1"},
		Config:        Ref{ID: "config", Version: "v2", Digest: "sha256:" + strings.Repeat("a", 64)},
		Audience:      "model-test",
		TargetKind:    ModelGateway,
		InstanceProof: "instance-channel-001",
	}
}

func gateTestReceipt(f InvocationGateFence) InvocationGateReceipt {
	return InvocationGateReceipt{Binding: gateBinding(f), GateRef: "gate-ref-001", State: attemptGateOpenState}
}

func gateTestDelegation(f InvocationGateFence, expiry time.Time) *TargetDelegation {
	b := gateBinding(f)
	claim := taskClaim{b.Task, b.Attempt, b.Claim, b.Epoch}
	return &TargetDelegation{receipt: delegationReceipt{
		Ref: "delegation-ref", Subject: "WORKER", Audience: f.Audience,
		Environment: f.Scope.Environment, Context: taskContext{"TASK", claim},
		Target:  runtimeTarget{Kind: f.TargetKind, Config: f.Config},
		Models:  []Ref{{ID: "model", Version: "v1", Digest: "sha256:" + strings.Repeat("b", 64)}},
		Expires: expiry, Policy: "policy1",
	}, fence: identityFence{claim, f.Config}, claimExpires: time.Now().Add(time.Hour)}
}

func gateTestCredential(d *TargetDelegation, expiry time.Time) GatewayCredential {
	return GatewayCredential{delegation: d, id: "credential1",
		token: "in-memory-gateway-token", expires: expiry}
}

// currentGateAuthority 返回当前状态成立时的原 OPEN 回执，并累计权威读取次数。
func currentGateAuthority(f InvocationGateFence, reads *int) InvocationGateAuthority {
	return gateAuthorityFunc(func(context.Context, InvocationGateBinding) (InvocationGateReceipt, error) {
		*reads++
		return gateTestReceipt(f), nil
	})
}

// 三种漂移回执用于证明本地不会补写或伪造权威事实。
func nonOpenReceipt(f InvocationGateFence) InvocationGateReceipt {
	r := gateTestReceipt(f)
	r.State = "CLOSED"
	return r
}

func shiftedReceipt(f InvocationGateFence) InvocationGateReceipt {
	r := gateTestReceipt(f)
	r.Binding.Epoch++
	return r
}

func noRefReceipt(f InvocationGateFence) InvocationGateReceipt {
	r := gateTestReceipt(f)
	r.GateRef = ""
	return r
}

// gateAuthorityReceipt 让反例只给出一份权威回执，不内联长函数签名。
func gateAuthorityReceipt(r InvocationGateReceipt) InvocationGateAuthority {
	return gateAuthorityFunc(func(context.Context, InvocationGateBinding) (InvocationGateReceipt, error) {
		return r, nil
	})
}

// gateAuthorityFailure 模拟权威不可用，不推断任何 OPEN 状态。
func gateAuthorityFailure(err error) InvocationGateAuthority {
	return gateAuthorityFunc(func(context.Context, InvocationGateBinding) (InvocationGateReceipt, error) {
		return InvocationGateReceipt{}, err
	})
}

func openGate(t *testing.T, f InvocationGateFence, a InvocationGateAuthority) *AttemptInvocationGate {
	t.Helper()
	g, err := NewAttemptInvocationGate(a, f)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Register(t.Context()); err != nil {
		t.Fatal(err)
	}
	d := gateTestDelegation(f, time.Now().Add(time.Minute))
	if err := g.AttachCredential(d, gateTestCredential(d, time.Now().Add(time.Minute))); err != nil {
		t.Fatal(err)
	}
	return g
}

// assertGateRejected 核对拒绝带登记码、出站封闭且没有静态开发 token 回落。
func assertGateRejected(t *testing.T, err error, token string, g *AttemptInvocationGate) {
	t.Helper()
	if err == nil {
		t.Fatal("越权出站未被拒绝")
	}
	code, message, ok := specconst.CodeOf(err)
	if !ok || message == "" {
		t.Fatalf("拒绝缺少登记码与安全描述：%v", err)
	}
	if _, registered := specconst.RegisteredCodes()[code]; !registered {
		t.Fatalf("拒绝使用未登记编号：%d", code)
	}
	if specconst.StatusOf(code) != code/specconst.StatusScale {
		t.Fatal("状态码等式不成立")
	}
	if token != "" || !g.OutboundClosed() {
		t.Fatal("拒绝后仍返回令牌或出站未封闭")
	}
}

// TestAttemptInvocationGateOpenChain 核对正常链路与未接线／伪造回执的失败关闭。
func TestAttemptInvocationGateOpenChain(t *testing.T) {
	f := gateTestFence()
	for _, tc := range []struct {
		name      string
		authority InvocationGateAuthority
		wantToken bool
		wantCode  int
	}{
		{"当前OPEN逐请求核验", currentGateAuthority(f, new(int)), true, 0},
		{"门禁权威未接线", nil, false, specconst.CodeAuthorizationDown},
		{"权威读取失败", gateAuthorityFailure(ErrUnavailable), false, specconst.CodeAuthorizationDown},
		{"回执状态非OPEN", gateAuthorityReceipt(nonOpenReceipt(f)), false, specconst.CodeAuthorizationDown},
		{"回执绑定越界", gateAuthorityReceipt(shiftedReceipt(f)), false, specconst.CodeAuthorizationDown},
		{"回执缺gate_ref", gateAuthorityReceipt(noRefReceipt(f)), false, specconst.CodeAuthorizationDown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, err := NewAttemptInvocationGate(tc.authority, f)
			if err != nil {
				if tc.wantToken || !assertCode(t, err, tc.wantCode) {
					t.Fatalf("门禁构造未按预期收敛：%v", err)
				}
				return
			}
			if err := g.Register(t.Context()); err != nil {
				if tc.wantToken || !assertCode(t, err, tc.wantCode) {
					t.Fatalf("门禁登记未按预期收敛：%v", err)
				}
				assertGateRejected(t, err, "", g)
				return
			}
			d := gateTestDelegation(f, time.Now().Add(time.Minute))
			cred := gateTestCredential(d, time.Now().Add(time.Minute))
			if err := g.AttachCredential(d, cred); err != nil {
				t.Fatal(err)
			}
			token, err := g.AuthorizeOutbound(t.Context(),
				OutboundRequest{Fence: f, InstanceProof: f.InstanceProof})
			if !tc.wantToken {
				assertGateRejected(t, err, token, g)
				return
			}
			if err != nil || token != cred.token || g.OutboundClosed() {
				t.Fatalf("当前 OPEN 未放行本次出站：token=%q err=%v", token, err)
			}
		})
	}
}

func assertCode(t *testing.T, err error, want int) bool {
	t.Helper()
	code, _, ok := specconst.CodeOf(err)
	return ok && code == want
}

// TestAttemptInvocationGateCounterexamples 覆盖委托过期、受众不匹配、无委托出站与历史回执越权。
func TestAttemptInvocationGateCounterexamples(t *testing.T) {
	f := gateTestFence()
	old := shiftedReceipt(f)
	old.State = attemptGateOpenState
	old.GateRef = "gate-old"
	historical := gateAuthorityReceipt(old)
	stale := gateTestReceipt(f)
	stale.GateRef = "gate-old"
	staleAfterRegister := func(reads *int) InvocationGateAuthority {
		return gateAuthorityFunc(func(context.Context, InvocationGateBinding) (InvocationGateReceipt, error) {
			*reads++
			if *reads > 1 {
				return stale, nil
			}
			return gateTestReceipt(f), nil
		})
	}
	for _, tc := range []struct {
		name     string
		build    func(*int) (*AttemptInvocationGate, OutboundRequest)
		wantCode int
	}{
		{"委托过期", func(reads *int) (*AttemptInvocationGate, OutboundRequest) {
			a := currentGateAuthority(f, reads)
			g, _ := NewAttemptInvocationGate(a, f)
			_ = g.Register(t.Context())
			d := gateTestDelegation(f, time.Now().Add(time.Minute))
			_ = g.AttachCredential(d, gateTestCredential(d, time.Now().Add(time.Minute)))
			d.receipt.Expires = time.Now().Add(-time.Second)
			return g, OutboundRequest{Fence: f, InstanceProof: f.InstanceProof}
		}, specconst.CodeExpiredCredential},
		{"受众不匹配", func(reads *int) (*AttemptInvocationGate, OutboundRequest) {
			g := openGate(t, f, currentGateAuthority(f, reads))
			req := OutboundRequest{Fence: f, InstanceProof: f.InstanceProof}
			req.Fence.Audience = "mcp-test"
			return g, req
		}, specconst.CodeForbidden},
		{"无委托直接出站", func(reads *int) (*AttemptInvocationGate, OutboundRequest) {
			a := currentGateAuthority(f, reads)
			g, _ := NewAttemptInvocationGate(a, f)
			_ = g.Register(t.Context())
			return g, OutboundRequest{Fence: f, InstanceProof: f.InstanceProof}
		}, specconst.CodeAuthorizationDown},
		{"历史回执越权", func(reads *int) (*AttemptInvocationGate, OutboundRequest) {
			return openGate(t, f, staleAfterRegister(reads)),
				OutboundRequest{Fence: f, InstanceProof: f.InstanceProof}
		}, specconst.CodeAuthorizationDown},
		{"历史绑定登记", func(reads *int) (*AttemptInvocationGate, OutboundRequest) {
			g, _ := NewAttemptInvocationGate(historical, f)
			_ = g.Register(t.Context())
			return g, OutboundRequest{Fence: f, InstanceProof: f.InstanceProof}
		}, specconst.CodeAuthorizationDown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			g, req := tc.build(&reads)
			token, err := g.AuthorizeOutbound(t.Context(), req)
			assertGateRejected(t, err, token, g)
			if !assertCode(t, err, tc.wantCode) {
				t.Fatalf("反例未按登记码收敛：got=%v want=%d", err, tc.wantCode)
			}
		})
	}
}

// gateIssuerSpy 记录 ISSUE／EXCHANGE 调用顺序，不产生任何网络请求。
type gateIssuerSpy struct {
	steps []string
	d     *TargetDelegation
	c     GatewayCredential
}

func (s *gateIssuerSpy) Issue(context.Context, string, Execution, string, []string) (*TargetDelegation, error) {
	s.steps = append(s.steps, "ISSUE")
	return s.d, nil
}

func (s *gateIssuerSpy) Exchange(context.Context, string, *TargetDelegation) (GatewayCredential, error) {
	s.steps = append(s.steps, "EXCHANGE")
	return s.c, nil
}

// TestInitializeAttemptInvocationGateChainOrder 核对 ISSUE→OPEN→EXCHANGE 顺序与未接线失败关闭。
func TestInitializeAttemptInvocationGateChainOrder(t *testing.T) {
	e := identityFixture()
	const proof = "gate-instance-channel"
	fence := InvocationGateFence{Scope: e.Scope, Claim: e.Binding.Claim, Config: e.Config.Ref,
		Audience: "model-test", TargetKind: ModelGateway, InstanceProof: proof}
	d := gateTestDelegation(fence, time.Now().Add(time.Minute))
	spy := &gateIssuerSpy{d: d, c: gateTestCredential(d, time.Now().Add(time.Minute))}
	// 权威只在首次读取登记 OPEN，逐请求读取不改变链路顺序记录。
	ordered := gateAuthorityFunc(func(context.Context, InvocationGateBinding) (InvocationGateReceipt, error) {
		if len(spy.steps) == 1 {
			spy.steps = append(spy.steps, "OPEN")
		}
		return gateTestReceipt(fence), nil
	})
	unconfirmed := gateAuthorityFunc(func(context.Context, InvocationGateBinding) (InvocationGateReceipt, error) {
		spy.steps = append(spy.steps, "OPEN")
		return InvocationGateReceipt{}, ErrUnavailable
	})
	for _, tc := range []struct {
		name      string
		authority InvocationGateAuthority
		wantSteps []string
		wantCode  int
	}{
		{"链路顺序", ordered, []string{"ISSUE", "OPEN", "EXCHANGE"}, 0},
		{"门禁未接线", nil, []string{}, specconst.CodeAuthorizationDown},
		{"OPEN未确认", unconfirmed, []string{"ISSUE", "OPEN"}, specconst.CodeAuthorizationDown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy.steps = nil
			g, err := InitializeAttemptInvocationGate(t.Context(), spy, tc.authority, e,
				ModelGateway, nil, proof)
			if tc.wantCode != 0 {
				if !assertCode(t, err, tc.wantCode) || g != nil {
					t.Fatalf("未接线或未确认未失败关闭：gate=%v err=%v", g, err)
				}
			} else if err != nil || g == nil || g.OutboundClosed() {
				t.Fatalf("门禁链路未建立：gate=%v err=%v", g, err)
			} else {
				token, err := g.AuthorizeOutbound(t.Context(), invocationGateRequest(e, d, proof))
				if err != nil || token != spy.c.token {
					t.Fatalf("链路凭据未放行：token=%q err=%v", token, err)
				}
			}
			if strings.Join(spy.steps, ",") != strings.Join(tc.wantSteps, ",") {
				t.Fatalf("链路顺序不符：got=%v want=%v", spy.steps, tc.wantSteps)
			}
		})
	}
}

// TestBearerForRequestFenceChecks 核对逐请求围栏接入点不接受错绑受众或缺失实例绑定。
func TestBearerForRequestFenceChecks(t *testing.T) {
	f := gateTestFence()
	d := gateTestDelegation(f, time.Now().Add(time.Minute))
	c := gateTestCredential(d, time.Now().Add(time.Minute))
	for _, tc := range []struct {
		name   string
		mutate func(*OutboundRequest)
		err    bool
	}{
		{"本次围栏", func(*OutboundRequest) {}, false},
		{"受众错绑", func(r *OutboundRequest) { r.Fence.Audience = "mcp-test" }, true},
		{"纪元错绑", func(r *OutboundRequest) { r.Fence.Claim.Epoch++ }, true},
		{"缺实例绑定", func(r *OutboundRequest) { r.InstanceProof = "" }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := OutboundRequest{Fence: f, InstanceProof: f.InstanceProof}
			tc.mutate(&req)
			token, err := c.BearerForRequest(req)
			if (err != nil) != tc.err || (!tc.err && token != c.token) {
				t.Fatalf("逐请求围栏校验不符：token=%q err=%v", token, err)
			}
		})
	}
}

// TestGateErrorsKeepCauseChain 核对门禁错误仍可用 errors.Is 诊断且不泄漏凭据。
func TestGateErrorsKeepCauseChain(t *testing.T) {
	err := gateUnavailable(errors.Join(ErrUnavailable, context.Canceled))
	if !errors.Is(err, context.Canceled) || !assertCode(t, err, specconst.CodeAuthorizationDown) {
		t.Fatalf("门禁错误丢失原因链或登记码：%v", err)
	}
	if strings.Contains(err.Error(), "secret") {
		t.Fatal("错误文本含敏感值")
	}
}
