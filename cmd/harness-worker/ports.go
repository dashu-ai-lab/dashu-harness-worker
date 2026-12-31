package main

// 本文件给出组合根注入的仓内窄端口实现，只作受管适配层。
// 不注入内存 fixture、静态开发 token 或拼接提示词的模拟分层。
// 权威内容读取与短期凭据签发未接线时一律失败关闭并返回正式依赖错误。
// 未接线状态登记在 docs/gate-pending.md，不因本实现提级为已启用。

import (
	"context"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
	"github.com/dashu-ai-lab/dashu-harness-worker/internal/worker"
)

// governedMaterializer 承接锁定引用到一次性执行描述的解析。
// 受管内容通道未接线前不产生任何启动参数，避免伪造指令分层。
type governedMaterializer struct{}

// Materialize 在无受管内容通道时返回正式依赖错误，不构造提示词正文。
func (governedMaterializer) Materialize(ctx context.Context, _ worker.Execution) (
	worker.RunStartParams, error,
) {
	// 上下文已取消时同样归入依赖不可用，不返回可解释为空的结果。
	if ctx.Err() != nil {
		return worker.RunStartParams{}, specconst.Fail(
			specconst.CodeAuthorizationDown, "受管指令材料读取未接线", ctx.Err())
	}
	// 未取得锁定引用的可信读取通道，禁止以本地文本模拟平台指令层。
	return worker.RunStartParams{}, specconst.Fail(
		specconst.CodeAuthorizationDown, "受管指令材料读取未接线", worker.ErrUnavailable)
}

// governedReadCredentialSource 承接每次读回的短期凭据签发。
// 它不是 Identity HTTP 契约，只是仓内注入点，不缓存或复用协调令牌。
type governedReadCredentialSource struct{}

// ExecutionReadBearer 在无 Identity 签发链路时返回正式依赖错误。
func (governedReadCredentialSource) ExecutionReadBearer(
	ctx context.Context, _ worker.ExecutionReadCredentialRequest,
) (string, error) {
	// 空令牌会造成客户端误判为已签发，因此必须显式给出错误码与描述。
	if ctx.Err() != nil {
		return "", specconst.Fail(
			specconst.CodeAuthorizationDown, "短期读凭据签发未接线", ctx.Err())
	}
	// 不回落静态开发 token、员工会话或历史回执取得新动作权限。
	return "", specconst.Fail(
		specconst.CodeAuthorizationDown, "短期读凭据签发未接线", worker.ErrUnavailable)
}
