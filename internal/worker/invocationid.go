package worker

// 本文件实现 HWCD-05 的调用关联与计量边界，并承接 HWCD-04 的诊断字段职责。
// invocation_id 只取可信 Higress 目标后台成功模型 HTTPS 响应头 X-Dashu-Invocation-ID。
// 缺头或网关事实未确认不构造 invocation_id、不发送 gateway_receipt_ref、不宣称发送事实。
// CPU、内存与执行位只作隔离与容量证据，不生成计量上报、Token 折算或额度扣减。
// 结构化日志的 request_id／trace_id／invocation_id 职责保持独立，不承载凭据对象。
// 技术方案定行为、分册与 Schema 定线规，本文件只作代码侧适配，不新增报文字段。

import (
	"errors"
	"net/http"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// InvocationIDHeader 是可信网关成功模型响应头，SSE 情形只在响应头而非每帧出现。
const InvocationIDHeader = "X-Dashu-Invocation-ID"

// GatewayReceiptRefField 只用于断言 Worker 不发送该字段，本包不构造该字段名的值。
// 成果接纳与网关事实由统一成果服务与 Higress／计量权威给出，Worker 不代判权。
const GatewayReceiptRefField = "gateway_receipt_ref"

// InvocationFact 是宿主对可信网关成功模型 HTTPS 响应的本地只读投影。
// Trusted 只能由宿主按已验证通道与成功响应确认，不接受沙箱或任务数据自报。
// 投影只保留响应头，不保存响应正文、完整提示词、工具原文或供应方原始响应。
type InvocationFact struct {
	Trusted bool
	Header  http.Header
}

// invocationMissing 把缺响应头、缺网关事实或非法标识收敛为 400002 与原因链。
// 描述取登记表唯一文案，原因链只用于排障，不进入对外正文或结构化日志敏感字段。
func invocationMissing(cause error) error {
	return specconst.Fail(specconst.CodeMissingParameter, "", errors.Join(ErrInvalid, cause))
}

// InvocationIDFromGateway 只从可信成功响应头读取唯一的 invocation_id。
// 缺头、多头、事实未确认或形状不合法一律返回空串，不做本地构造或推断。
func InvocationIDFromGateway(fact InvocationFact) (string, error) {
	// 网关事实未确认时连响应头都不读取，避免把普通响应当权威回执。
	if !fact.Trusted || fact.Header == nil {
		return "", invocationMissing(ErrUnavailable)
	}
	// 只允许一个不透明标识；空白、超长或未登记字符都按缺关联收敛。
	values := fact.Header.Values(InvocationIDHeader)
	if len(values) != 1 || !id(values[0]) {
		return "", invocationMissing(ErrInvalid)
	}
	return values[0], nil
}

// ArtifactWriteBinding 只登记成果写入绑定保留的 invocation_id 与 model_ref。
// 不携带 gateway_receipt_ref、发送事实声明或任何额度／结算字段。
type ArtifactWriteBinding struct {
	InvocationID string
	ModelRef     Ref
}

// Fields 返回成果写入绑定字段名；缺调用关联或模型引用无效时不构造绑定。
func (b ArtifactWriteBinding) Fields() (map[string]any, error) {
	// 未取得可信关联即失败关闭，不用本地调用键、随机号或计时补位。
	if !id(b.InvocationID) || !b.ModelRef.valid() {
		return nil, invocationMissing(ErrUnavailable)
	}
	// 形状固定为分册已登记的两项，禁止追加自定义字段。
	return map[string]any{"invocation_id": b.InvocationID, "model_ref": b.ModelRef}, nil
}

// DiagnosticFields 固定结构化日志三项诊断字段的职责，不承载凭据对象或原文。
// request_id 是请求关联标识，trace_id 是链路追踪标识，两者都不冒充 invocation_id。
type DiagnosticFields struct {
	RequestID    string `json:"request_id"`
	TraceID      string `json:"trace_id"`
	InvocationID string `json:"invocation_id"`
}

// NewDiagnosticFields 从请求关联标识、链路标识与可信网关事实构造诊断字段。
// invocation_id 为可选：缺网关事实保持空串，且不改变其他两项诊断字段职责。
func NewDiagnosticFields(reqID, traceID string, fact InvocationFact) (DiagnosticFields, error) {
	// 请求关联标识必填；重试时更新，永不充当原键或调用关联。
	if !id(reqID) || (traceID != "" && !id(traceID)) {
		return DiagnosticFields{}, invocationMissing(ErrInvalid)
	}
	fields := DiagnosticFields{RequestID: reqID, TraceID: traceID}
	// 只有可信成功响应头给出唯一标识时才登记调用关联。
	value, err := InvocationIDFromGateway(fact)
	if err == nil {
		fields.InvocationID = value
	}
	return fields, nil
}

// ResourceStatistics 是运行时给出的 CPU、内存与执行位消耗，只作隔离与容量证据。
// 三项统计不折算 Token、不生成计量上报、不扣减模型额度，也不重复计费。
type ResourceStatistics struct {
	CPU, Memory, ExecutionSlots int64
}

// CapacityEvidence 只保留隔离与容量事实，不含 Token、额度、账本或结算字段。
type CapacityEvidence struct {
	CPUNanos, MemoryBytes, ExecutionSlots int64
}

// Isolate 把资源统计投影为容量证据，非负值才接受；不产生任何计量动作。
func (s ResourceStatistics) Isolate() (CapacityEvidence, error) {
	// 负值或空统计不代表可信容量事实，按登记码收敛而不猜零。
	if s.CPU < 0 || s.Memory < 0 || s.ExecutionSlots < 0 {
		return CapacityEvidence{}, specconst.Fail(specconst.CodeInvalidParameter, "", ErrInvalid)
	}
	return CapacityEvidence{CPUNanos: s.CPU, MemoryBytes: s.Memory,
		ExecutionSlots: s.ExecutionSlots}, nil
}

// UsageSink 是计量与额度的外部权威窄端口；本 Worker 不实现，也不向其上报。
// 接口存在只为显式标注边界，不代表下游已接线、已联签或已具备放行证据。
type UsageSink interface {
	ReportMetering(CapacityEvidence) error
	DeductQuota(CapacityEvidence) error
}

// DispatchUsage 明确拒绝把资源统计折算为计量上报或额度扣减。
// 返回 403001 的可安全展示描述与原因链，且任何 UsageSink 都不会被调用。
func DispatchUsage(_ ResourceStatistics, _ UsageSink) error {
	return specconst.Fail(specconst.CodeForbidden, "", errors.Join(ErrInvalid, ErrUnavailable))
}
