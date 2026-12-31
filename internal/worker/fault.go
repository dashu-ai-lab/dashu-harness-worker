package worker

// 层间错误统一取 internal/platform/specconst 的登记码与带码载体。
// 本文件只保留本仓库既有别名与收敛入口，不另造第二套错误框架。
// 编号来自 05 平台统一错误码规范，描述可安全展示，原因链只用于诊断。

import (
	"errors"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 已登记码别名：同步错误满足 floor(code/1000) 等于实际 HTTP 状态。
// 500001 为明确内部异常，503002 为确认必需授权服务不可用。
// 403001 为确定权限拒绝，409002 为同键异参冲突。
const (
	CodeInternalFault        = specconst.CodeInternalError
	CodeAuthorityUnavailable = specconst.CodeAuthorizationDown
	CodePermissionDenied     = specconst.CodeForbidden
	CodeIdempotencyConflict  = specconst.CodeIdempotencyConflict
)

// Fault 是 specconst 带码载体的别名，保留 Code／Message／Cause 既有语义。
// 载体由指针实现 error，构造层间错误请用 specconst.Fail 或 specconst.Wrap。
type Fault = specconst.CodedError

// AsFault 把层间错误收敛到登记码并保留原因链，不猜码、不外传上游原文。
// 已有具名错误沿用其码与描述；确认不可用的依赖按 503002，其余按 500001。
func AsFault(err error) error {
	// 已有具名错误优先复用，避免层层包装改变下游选码结论。
	if _, _, ok := specconst.CodeOf(err); ok {
		return specconst.Wrap(CodeInternalFault, err)
	}
	// 依赖不可用属于已确认的必需授权服务不可用。
	if errors.Is(err, ErrUnavailable) {
		return specconst.Wrap(CodeAuthorityUnavailable, err)
	}
	// 其余本地错误按明确内部异常收敛，描述取登记表唯一文案。
	return specconst.Wrap(CodeInternalFault, err)
}

// withCause 把底层原因挂到已登记的哨兵上，保留 errors.Is 判定与可诊断原因链。
// 原因链只用于排障，错误文本仍是登记码与安全描述，不含上游原文或凭据。
func withCause(sentinel, cause error) error {
	// 选码与描述沿用哨兵，不因底层原因改写下游已确定的结论。
	code, message, _ := specconst.CodeOf(sentinel)
	return specconst.Fail(code, message, errors.Join(sentinel, cause))
}
