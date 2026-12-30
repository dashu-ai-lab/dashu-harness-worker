package specconst

// 本文件核对登记码表、状态等式与层间带码错误的选码/原因链语义。
// 只做纯静态与内存断言，不涉及 HTTP 传输、授权判断或下游调用。

import (
	"errors"
	"strings"
	"testing"
)

// TestRegisteredCodesAndStatusEquation 核对 23 个登记码与同步状态等式。
func TestRegisteredCodesAndStatusEquation(t *testing.T) {
	codes := RegisteredCodes()
	if len(codes) != 23 {
		t.Fatalf("登记码数量变化：%d", len(codes))
	}
	for code, message := range codes {
		// 纯六位十进制编号与可安全展示描述是登记表的硬条件。
		if code < MinRegisteredCode || code > MaxRegisteredCode || message == "" {
			t.Fatalf("非法登记项：%d %s", code, message)
		}
		if StatusOf(code) != code/StatusScale {
			t.Fatalf("状态等式不成立：%d", code)
		}
	}
}

// TestFailConvergesWithoutDroppingCause 核对未登记编号收敛且原因链不丢失。
func TestFailConvergesWithoutDroppingCause(t *testing.T) {
	cause := errors.New("upstream detail")
	err := Fail(799999, "", cause)
	code, message, ok := CodeOf(err)
	if !ok || code != CodeManagedConfigError || message != RegisteredCodes()[CodeManagedConfigError] {
		t.Fatalf("未登记编号未按 500002 收敛：%v", err)
	}
	// 原因链仅供诊断，不得出现在可安全展示的错误文本里。
	if !errors.Is(err, ErrUnregisteredCode) || !errors.Is(err, cause) ||
		strings.Contains(err.Error(), "upstream detail") {
		t.Fatalf("收敛错误丢失原因链或外泄上游原文：%v", err)
	}
	var coded *CodedError
	if !errors.As(err, &coded) || coded.Status() != StatusOf(CodeManagedConfigError) {
		t.Fatal("收敛错误未使用带码载体")
	}
}

// TestWrapKeepsFirstCodeAndCause 核对跨层包装不改写下游选码结论。
func TestWrapKeepsFirstCodeAndCause(t *testing.T) {
	cause := errors.New("driver detail")
	inner := Fail(CodeAuthorizationDown, "", cause)
	outer := Wrap(CodeInternalError, inner)
	code, message, ok := CodeOf(outer)
	if !ok || code != CodeAuthorizationDown || message != RegisteredCodes()[CodeAuthorizationDown] {
		t.Fatalf("二次包装改写了原选码：%v", outer)
	}
	if !errors.Is(outer, cause) || !errors.Is(outer, inner) {
		t.Fatal("二次包装丢失原因链")
	}
	// 裸错误按调用方给定的登记码收敛，不自行编号。
	bare := Wrap(CodeDependencyUnavailable, cause)
	if code, _, ok := CodeOf(bare); !ok || code != CodeDependencyUnavailable {
		t.Fatalf("裸错误未按登记码收敛：%v", bare)
	}
	if _, _, ok := CodeOf(cause); ok {
		t.Fatal("裸错误被误判为带码错误")
	}
}

// TestFailureEnvelope 核对三字段失败信封与非法映射的收敛行为。
func TestFailureEnvelope(t *testing.T) {
	env, status, err := Failure(CodeForbidden, StatusOf(CodeForbidden))
	if err != nil || env.Code != CodeForbidden || env.Message == "" || env.Data != nil || status != 403 {
		t.Fatalf("合法映射未返回三字段失败信封：%+v %d %v", env, status, err)
	}
	for _, tc := range []struct {
		name       string
		code, http int
	}{
		{"状态漂移", CodeForbidden, 500},
		{"未登记编号", 123456, 123},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env, status, err := Failure(tc.code, tc.http)
			// 非法映射一律收敛，客户端看到的仍是登记码与登记描述。
			if err == nil || env.Code != CodeManagedConfigError || env.Data != nil ||
				env.Message != RegisteredCodes()[CodeManagedConfigError] ||
				status != StatusOf(CodeManagedConfigError) {
				t.Fatalf("非法映射未收敛：%+v %d %v", env, status, err)
			}
		})
	}
}
