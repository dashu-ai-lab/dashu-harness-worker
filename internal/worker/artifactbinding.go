// 本文件按后台成果联合评审稿适配成果绑定、阶段资格与两步查证。
// 字段名、14 个必填绑定字段、阶段资格、FACT／ACCEPTANCE 与 proof_ref 口径
// 全部取自 02-服务 API 分册的 openapi.worker-background-artifact-v1-review.yaml，
// Worker 只作线规适配，不自造字段，也不代统一成果服务或任务中心判权。
// 查证顺序固定为「先以 FACT 查原坐标，再以 proof_ref 查 ACCEPTANCE」；
// 不申请完整性证据或接纳保护，不发送 gateway_receipt_ref。
package worker

// 反例覆盖的判定口径（对应 HWRR-01／HWRR-05 的两个场景）：
// 资格回执 404 或超时不推为未写或已完成，只保留 RECONCILING 原意图。
// FACT 超时、FACT 404 或未决操作都不发起 ACCEPTANCE 查询。
// ACCEPTANCE 超时、404、错绑或完整性版本不一致都不进入 COMMIT。
// 缺 invocation_id 或 gateway_fact.state 非 CONFIRMED 不构造确切版本 Ref。
// 提交回执的 Ref 集与原证明不一致时不生成已接纳版本 Ref。
// 上述拒绝后断言 CommitSent 为假、请求正文不含受禁字段、无保护申请。
// 下游未接线返回正式依赖错误，不以 Mock 成功或空列表代替权威事实。
// 受理中继续按原键与原操作查证，不展示成功、不提级 GATE_PENDING。

// 权威线规对照（仅复述 02-服务 API 分册成果评审稿，不新增契约口径）：
// 一、Binding 的 14 个必填字段：
//   tenant_id、environment_ref、task_id、attempt_id、claim_id、epoch、
//   source_kind、purpose、deadline_at、worker_ref、lane_key、
//   effective_runtime_config_ref、invocation_id、model_ref。
//   source_kind 固定 BACKGROUND，purpose 固定 RELEASE，additionalProperties 为 false。
//   invocation_id 只取可信 Higress 目标后台成功模型 HTTPS 响应头
//   X-Dashu-Invocation-ID，仍须独立核对任务中心阶段事实。
//   effective_runtime_config_ref 与 model_ref 都是含 id/version_id/digest 的 Ref。
//   epoch 为无前导零字符串，运行时须拒绝超过有符号 int64 最大值的取值。
//   deadline_at 为 RFC 3339 日期时间，Id 与 Digest 分别沿用评审稿正则。
// 二、阶段资格与送出事实：
//   Stage 枚举为 RESERVE／UPLOAD／COMMIT／FINALIZE，每阶段重新核验当前资格。
//   资格端由任务中心核对原调用及精确后台绑定的 CONFIRMED 送出事实，
//   不直接读网关；可信不可变送出事实可复用，当前资格不可缓存。
//   Eligibility 必填 claim_id、epoch、worker_ref、invocation_id、
//   manifest_digest、stage、lease_expires_at、expires_at、
//   source_fact、gateway_fact；source_fact 固定 EMPTY_EXTERNAL。
//   gateway_fact 必填 dispatch_ref、request_digest、state、model_ref，
//   且 state 固定 CONFIRMED；它不表示计量结算或任务终态。
// 三、两步查证：
//   lookupArtifactCommitment 的 FACT 仅配 factRead，ACCEPTANCE 仅配
//   acceptanceRead 且必须传 proof_ref；查询坐标固定 task_id、attempt_id、
//   execution_id、epoch、source_kind、purpose、evidence_use、proof_ref。
//   任务中心缺可信原证明时，先用原坐标查 FACT，发现原 proof_ref 后
//   以其查 ACCEPTANCE 并核对确切 Ref 集；未决、错绑或不可读不推进接纳。
//   FACT 只返回批次、操作、原证明三者之一且不带完整性证据；
//   ACCEPTANCE 成功同时返回限时完整性证据，且不得混入批次或操作。
//   Operation 仅 SUCCEEDED 才带 proof_ref 与单元素 RefSet，
//   其余状态不得携带二者；ACCEPTED 只是原封存请求已持久受理。
//   Proof 含 18 个必填字段，execution_id 等于 binding 中原 claim_id，
//   artifacts 单元素且 role 固定 PRIMARY；确切版本 Ref 由此而来。
// 四、提交与边界：
//   commitments 正文只含 manifest_digest 与 binding_digest。
//   成功必须由统一成果服务按原调用、阶段资格和权威发送事实校验并持久化，
//   之后才附非空确切版本 Ref；202 只表示受理中，接纳决定未出。
//   Worker 不申请完整性证据或接纳保护，不发送 gateway_receipt_ref，
//   不直写领域库、不代领域判权、不重算费用、不写审计或缓存权威余额。
//   404、超时、证据不匹配、未决与缺发送事实都不进入 COMMIT，
//   不构造确切版本 Ref，也不把本地产物当作已接纳成果。
// 五、异常返回：
//   层间错误统一携带已登记六位码、可安全展示描述与原因链，
//   同步错误满足 floor(code/1000) 等于实际 HTTP 状态；
//   503002 用于确认授权依赖不可用，403001 为确定权限拒绝，其余按 500001。
//   不裸错误上抛、不用纯文本 http.Error、不自行编号或借用专属码。

import (
	"context"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 常量只登记评审稿已有的枚举值与固定字段值，不新增编号或阶段。
const (
	ArtifactSourceBackground  = "BACKGROUND"
	ArtifactPurposeRelease    = "RELEASE"
	ArtifactGatewayConfirmed  = "CONFIRMED"
	ArtifactEmptyExternalFact = "EMPTY_EXTERNAL"
	EvidenceUseFact           = "FACT"
	EvidenceUseAcceptance     = "ACCEPTANCE"

	ArtifactStageReserve  = "RESERVE"
	ArtifactStageUpload   = "UPLOAD"
	ArtifactStageCommit   = "COMMIT"
	ArtifactStageFinalize = "FINALIZE"

	// 内部查证状态不是报文字段；RECONCILING 表示未决，不表示确定失败或已接纳。
	ArtifactStateReconciling = "RECONCILING"
	ArtifactStateEligible    = "ELIGIBLE"
	ArtifactStateAccepted    = "ACCEPTED_PENDING"
	ArtifactStateVerified    = "ACCEPTANCE_VERIFIED"
)

// 评审稿的 Epoch 为无前导零字符串；运行时另拒绝对有符号 int64 上界的越界值。
var artifactEpochPattern = regexp.MustCompile(`^[1-9][0-9]{0,18}$`)

// Epoch 无前导零且不得超过有符号 int64 上界；本仓另按 §4.12 的纪元上界收紧。
// 数值越界或格式漂移不按四舍五入、截断或本地纪元补出。
func artifactEpoch(s string) bool {
	if !artifactEpochPattern.MatchString(s) {
		return false
	}
	v, err := strconv.ParseInt(s, 10, 64)
	return err == nil && v > 0 && v <= maxEpoch
}

// 评审稿的 Time 为 RFC 3339 日期时间；本地不按时钟推断未决事实。
// 期限取评审稿 Time 的 RFC 3339 形状，本地不推断观察时点或延长资格窗口。
func artifactTime(s string) bool {
	_, err := time.Parse(time.RFC3339, s)
	return err == nil
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func artifactDigest(s string) bool { return digestPattern.MatchString(s) }

// 阶段枚举来自评审稿 Stage，每阶段都须重新核验当前资格，当前资格不可缓存。
func artifactStage(s string) bool {
	return s == ArtifactStageReserve || s == ArtifactStageUpload ||
		s == ArtifactStageCommit || s == ArtifactStageFinalize
}

// ArtifactBinding 是评审稿 Binding 的 14 个必填字段，additionalProperties 为 false。
// invocation_id 只取可信网关响应头，不能由本地构造；model_ref 与配置引用都是确切 Ref。
type ArtifactBinding struct {
	Tenant      string `json:"tenant_id"`
	Environment string `json:"environment_ref"`
	Task        string `json:"task_id"`
	Attempt     string `json:"attempt_id"`
	Claim       string `json:"claim_id"`
	Epoch       string `json:"epoch"`
	SourceKind  string `json:"source_kind"`
	Purpose     string `json:"purpose"`
	Deadline    string `json:"deadline_at"`
	Worker      string `json:"worker_ref"`
	Lane        string `json:"lane_key"`
	Config      Ref    `json:"effective_runtime_config_ref"`
	Invocation  string `json:"invocation_id"`
	Model       Ref    `json:"model_ref"`
}

// DecodeArtifactBinding 严格解码绑定；重复键、额外键或缺失字段都不进入阶段资格。
// strict 先拒绝重复键、未知键与尾随数据，再逐项核对 14 个必填字段。
// 解码失败只返回带登记码的层间错误，不返回部分绑定供调用方猜测。
func DecodeArtifactBinding(raw []byte) (ArtifactBinding, error) {
	var b ArtifactBinding
	if strict(raw, &b) != nil || !b.valid() {
		return ArtifactBinding{}, ErrInvalid
	}
	return b, nil
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func (b ArtifactBinding) valid() bool {
	return id(b.Tenant) && id(b.Environment) && id(b.Task) && id(b.Attempt) && id(b.Claim) &&
		artifactEpoch(b.Epoch) && b.SourceKind == ArtifactSourceBackground &&
		b.Purpose == ArtifactPurposeRelease && artifactTime(b.Deadline) &&
		id(b.Worker) && id(b.Lane) && b.Config.valid() && id(b.Invocation) && b.Model.valid()
}

// ArtifactGatewayFact 是资格回执中的权威送出事实，state 必须为 CONFIRMED。
// 它与顶层 invocation_id 绑定，不表示计量结算或任务终态。
type ArtifactGatewayFact struct {
	Dispatch      string `json:"dispatch_ref"`
	RequestDigest string `json:"request_digest"`
	State         string `json:"state"`
	Model         Ref    `json:"model_ref"`
}

// ArtifactEligibility 是任务中心逐阶段重新核验的肯定资格；未知不返回肯定证据。
type ArtifactEligibility struct {
	Claim          string              `json:"claim_id"`
	Epoch          string              `json:"epoch"`
	Worker         string              `json:"worker_ref"`
	Invocation     string              `json:"invocation_id"`
	ManifestDigest string              `json:"manifest_digest"`
	Stage          string              `json:"stage"`
	LeaseExpires   string              `json:"lease_expires_at"`
	Expires        string              `json:"expires_at"`
	SourceFact     string              `json:"source_fact"`
	GatewayFact    ArtifactGatewayFact `json:"gateway_fact"`
}

// matches 逐项核对原调用、阶段、期限、原清单与 CONFIRMED 送出事实。
// 任何缺项、错绑或未确认事实都不构成肯定资格，也不缓存当前资格。
// 资格回执须与顶层 invocation_id、model_ref、原清单、阶段及期限逐项核对。
// gateway_fact.state 非 CONFIRMED 即缺权威送出事实，不构成肯定资格。
func (e ArtifactEligibility) matches(q ArtifactEligibilityQuery, b ArtifactBinding) bool {
	return e.Claim == b.Claim && e.Epoch == b.Epoch && e.Worker == b.Worker &&
		e.Invocation == b.Invocation && e.ManifestDigest == q.ManifestDigest &&
		e.Stage == q.Stage && artifactTime(e.LeaseExpires) && artifactTime(e.Expires) &&
		e.SourceFact == ArtifactEmptyExternalFact && e.GatewayFact.State == ArtifactGatewayConfirmed &&
		e.GatewayFact.Model == b.Model && artifactDigest(e.GatewayFact.RequestDigest) &&
		artifactDigest(e.ManifestDigest) && id(e.GatewayFact.Dispatch)
}

// ArtifactUpload 是原批次回执中的单段上传坐标，只有一项且 part_count 恒为 1。
type ArtifactUpload struct {
	Slot      int    `json:"slot"`
	Upload    string `json:"upload_id"`
	Storage   string `json:"storage_kind"`
	PartSize  int64  `json:"part_size_bytes"`
	PartCount int    `json:"part_count"`
	Expires   string `json:"expires_at"`
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func (u ArtifactUpload) valid() bool {
	return u.Slot == 1 && id(u.Upload) && u.Storage != "" && u.PartSize > 0 &&
		u.PartCount == 1 && artifactTime(u.Expires)
}

// ArtifactSubmissionReceipt 是 FACT 可返回的已知原批次状态，不代表已接纳。
type ArtifactSubmissionReceipt struct {
	ID             string           `json:"submission_id"`
	Key            string           `json:"submission_key"`
	ManifestDigest string           `json:"manifest_digest"`
	State          string           `json:"state"`
	Uploads        []ArtifactUpload `json:"uploads"`
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func (r ArtifactSubmissionReceipt) valid() bool {
	return id(r.ID) && id(r.Key) && artifactDigest(r.ManifestDigest) && r.State != "" &&
		len(r.Uploads) == 1 && r.Uploads[0].valid()
}

// ArtifactOperation 按评审稿 if/then：仅 SUCCEEDED 携带 proof_ref 与确切 Ref 集。
type ArtifactOperation struct {
	ID         string `json:"operation_id"`
	Submission string `json:"submission_id"`
	Status     string `json:"status"`
	Proof      string `json:"proof_ref,omitempty"`
	Artifacts  []Ref  `json:"artifact_refs,omitempty"`
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func operationStatus(s string) bool {
	return s == "ACCEPTED" || s == "VERIFYING" || s == "SUCCEEDED" ||
		s == "FAILED" || s == "RECOVERY_REQUIRED"
}

// 评审稿 if/then：ACCEPTED／VERIFYING 等未决状态不得带证明引用或成果引用。
// 只有 SUCCEEDED 才允许单元素确切 Ref 集，防止把受理回执展示为已接纳。
func (o ArtifactOperation) valid() bool {
	if !id(o.ID) || !id(o.Submission) || !operationStatus(o.Status) {
		return false
	}
	if o.Status == "SUCCEEDED" {
		return id(o.Proof) && len(o.Artifacts) == 1 && o.Artifacts[0].valid()
	}
	return o.Proof == "" && len(o.Artifacts) == 0
}

// ProofArtifact 是原证明中的确切版本项，role 只能为 PRIMARY。
type ProofArtifact struct {
	ID      string `json:"id"`
	Version string `json:"version_id"`
	Digest  string `json:"digest"`
	Size    int64  `json:"size_bytes"`
	Role    string `json:"role"`
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func (a ProofArtifact) ref() Ref { return Ref{ID: a.ID, Version: a.Version, Digest: a.Digest} }

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func (a ProofArtifact) valid() bool {
	return id(a.ID) && id(a.Version) && artifactDigest(a.Digest) && a.Size > 0 && a.Role == "PRIMARY"
}

// ArtifactProof 是 ACCEPTANCE 回执的原证明，18 个必填字段逐项核对。
// execution_id 等于 binding 中原 claim_id，不由 Worker 改写。
type ArtifactProof struct {
	Tenant         string          `json:"tenant_id"`
	Environment    string          `json:"environment_ref"`
	Task           string          `json:"task_id"`
	Attempt        string          `json:"attempt_id"`
	SourceKind     string          `json:"source_kind"`
	Execution      string          `json:"execution_id"`
	Epoch          string          `json:"epoch"`
	Purpose        string          `json:"purpose"`
	Submission     string          `json:"submission_id"`
	SubmissionKey  string          `json:"submission_key"`
	CommitKey      string          `json:"commit_key"`
	ManifestDigest string          `json:"manifest_digest"`
	Binding        ArtifactBinding `json:"binding"`
	RequestDigest  string          `json:"request_digest"`
	ProofRef       string          `json:"proof_ref"`
	Operation      string          `json:"operation_id"`
	Committed      string          `json:"committed_at"`
	Artifacts      []ProofArtifact `json:"artifacts"`
}

// 原证明 18 个必填字段缺一不可；提交事实、纪元与绑定都不由 Worker 改写。
func (p ArtifactProof) valid() bool {
	return id(p.Tenant) && id(p.Environment) && id(p.Task) && id(p.Attempt) &&
		p.SourceKind == ArtifactSourceBackground && id(p.Execution) && artifactEpoch(p.Epoch) &&
		p.Purpose == ArtifactPurposeRelease && id(p.Submission) && id(p.SubmissionKey) &&
		id(p.CommitKey) && artifactDigest(p.ManifestDigest) && p.Binding.valid() &&
		artifactDigest(p.RequestDigest) && id(p.ProofRef) && id(p.Operation) &&
		artifactTime(p.Committed) && len(p.Artifacts) == 1 && p.Artifacts[0].valid()
}

// matches 核对原坐标与绑定；证据不匹配、错绑或缺项都不推进接纳。
// 原证明的租户、环境、任务、尝试、执行、纪元与绑定必须与原坐标一致。
// 错绑、缺项或 proof_ref 不一致即证据不匹配，不推进接纳。
func (p ArtifactProof) matches(intent ArtifactIntent, proofRef string) bool {
	b := intent.Binding
	if !p.valid() || p.Tenant != b.Tenant || p.Environment != b.Environment ||
		p.Task != b.Task || p.Attempt != b.Attempt || p.Execution != b.Claim ||
		p.Epoch != b.Epoch || p.ManifestDigest != intent.ManifestDigest ||
		p.Binding != b || p.ProofRef != proofRef {
		return false
	}
	return true
}

// exactRefs 只复制权威原证明中的确切 Ref 集，Worker 不构造版本 Ref。
// 确切版本 Ref 集只能复制权威原证明，Worker 不生成、不猜测版本 Ref。
func (p ArtifactProof) exactRefs() []Ref {
	out := make([]Ref, 0, len(p.Artifacts))
	for _, a := range p.Artifacts {
		out = append(out, a.ref())
	}
	return out
}

// ArtifactIntegrity 是 ACCEPTANCE 成功同时返回的限时完整性证据。
// Worker 只核对它的版本集合，不申请完整性证据或接纳保护。
type ArtifactIntegrity struct {
	Evidence  string   `json:"evidence_ref"`
	Versions  []string `json:"version_ids"`
	Retention string   `json:"retention_revision"`
	Expires   string   `json:"expires_at"`
}

// 完整性证据只核对单元素版本集合与原证明一致，不申请证据或重算期限。
func (i ArtifactIntegrity) matches(p ArtifactProof) bool {
	return id(i.Evidence) && id(i.Retention) && artifactTime(i.Expires) &&
		len(i.Versions) == 1 && len(p.Artifacts) == 1 &&
		i.Versions[0] == p.Artifacts[0].Version
}

// ArtifactLookup 对应评审稿 Lookup 的 evidence_use 与条件必填分支。
type ArtifactLookup struct {
	EvidenceUse string                     `json:"evidence_use"`
	Submission  *ArtifactSubmissionReceipt `json:"submission,omitempty"`
	Operation   *ArtifactOperation         `json:"operation,omitempty"`
	Proof       *ArtifactProof             `json:"proof,omitempty"`
	Integrity   *ArtifactIntegrity         `json:"integrity,omitempty"`
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func lookupBranches(l ArtifactLookup) int {
	n := 0
	if l.Submission != nil {
		n++
	}
	if l.Operation != nil {
		n++
	}
	if l.Proof != nil {
		n++
	}
	return n
}

// valid 落实 FACT 的 oneOf 与 ACCEPTANCE 的 proof+integrity 且不带批次/操作。
// FACT 的 oneOf 只允许批次、操作、原证明三者之一，且不得带完整性证据。
// ACCEPTANCE 必须带 proof+integrity，且不得混入批次或操作回执。
func (l ArtifactLookup) valid(use, proofRef string) bool {
	if use == EvidenceUseAcceptance {
		return l.EvidenceUse == use && proofRef != "" && l.Proof != nil && l.Integrity != nil &&
			l.Submission == nil && l.Operation == nil && l.Proof.ProofRef == proofRef &&
			l.Integrity.matches(*l.Proof)
	}
	return l.EvidenceUse == EvidenceUseFact && l.Integrity == nil && lookupBranches(l) == 1 &&
		(l.Submission == nil || l.Submission.valid()) &&
		(l.Operation == nil || l.Operation.valid()) && (l.Proof == nil || l.Proof.valid())
}

// factProofRef 只从 SUCCEEDED 操作或原证明读取原 proof_ref；未决不推进接纳。
// 只有 SUCCEEDED 操作或原证明能给出原 proof_ref；未决状态不推进接纳。
func factProofRef(l ArtifactLookup) string {
	if l.Operation != nil && l.Operation.Status == "SUCCEEDED" {
		return l.Operation.Proof
	}
	if l.Proof != nil {
		return l.Proof.ProofRef
	}
	return ""
}

// ArtifactEligibilityQuery 是资格端的原坐标，字段名取自评审稿路径与查询参数。
type ArtifactEligibilityQuery struct {
	Task, Attempt, Claim, Worker, Invocation, Epoch, Stage, ManifestDigest string
}

// ArtifactLookupQuery 是查证端的原坐标；execution_id 等于原 claim_id。
// 只有 ACCEPTANCE 才带 proof_ref，FACT 查询不附带证明引用。
type ArtifactLookupQuery struct {
	Task, Attempt, Execution, Epoch, SourceKind, Purpose, EvidenceUse, ProofRef string
}

// ArtifactCommitRequest 是 commitments 正文的两个必填摘要，不附加其他键。
// 不发送 gateway_receipt_ref，也不携带停止、计量或接纳保护字段。
// commitments 正文固定两个必填摘要且 additionalProperties 为 false。
type ArtifactCommitRequest struct {
	ManifestDigest string `json:"manifest_digest"`
	BindingDigest  string `json:"binding_digest"`
}

// ArtifactIntent 是本地已登记的提交意图，只含评审稿已有坐标与摘要。
type ArtifactIntent struct {
	Binding        ArtifactBinding
	ManifestDigest string
	BindingDigest  string
}

// 提交意图只含绑定与两个评审稿已有摘要，不携带停止、计量或审计字段。
func (i ArtifactIntent) valid() bool {
	return i.Binding.valid() && artifactDigest(i.ManifestDigest) && artifactDigest(i.BindingDigest)
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func eligibilityQuery(stage string, i ArtifactIntent) ArtifactEligibilityQuery {
	b := i.Binding
	return ArtifactEligibilityQuery{Task: b.Task, Attempt: b.Attempt, Claim: b.Claim,
		Worker: b.Worker, Invocation: b.Invocation, Epoch: b.Epoch, Stage: stage,
		ManifestDigest: i.ManifestDigest}
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func lookupQuery(b ArtifactBinding, use, proofRef string) ArtifactLookupQuery {
	return ArtifactLookupQuery{Task: b.Task, Attempt: b.Attempt, Execution: b.Claim,
		Epoch: b.Epoch, SourceKind: ArtifactSourceBackground, Purpose: ArtifactPurposeRelease,
		EvidenceUse: use, ProofRef: proofRef}
}

// ArtifactPorts 是统一成果服务与任务中心的窄端口。
// 未接线实现只返回正式依赖错误，不用 Mock 伪造成功或空列表代替权威事实。
// 窄端口只覆盖资格核验、两步查证与封存提交三类权威动作。
// 端口不含接纳保护、完整性证据申请、审计写入或费用重算能力。
type ArtifactPorts interface {
	Eligibility(context.Context, ArtifactEligibilityQuery) (ArtifactEligibility, error)
	Lookup(context.Context, ArtifactLookupQuery) (ArtifactLookup, error)
	Commit(context.Context, ArtifactCommitRequest) (ArtifactOperation, error)
}

// ErrDownstreamUnwired 是未接线依赖的正式错误：登记码、可安全展示描述与原因链齐备。
// 未接线依赖按确认必需的授权服务不可用选 503002，不回落 Mock 或空列表。
var ErrDownstreamUnwired = specconst.Fail(specconst.CodeAuthorizationDown,
	"成果或报告所需下游未接线，返回正式依赖错误", nil)

// UnwiredArtifactPorts 保留原意图并失败关闭，不注册候选路由、不生成伪造回执。
type UnwiredArtifactPorts struct{}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func unwired() error { return withCause(ErrDownstreamUnwired, ErrUnavailable) }

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func (UnwiredArtifactPorts) Eligibility(context.Context, ArtifactEligibilityQuery) (
	ArtifactEligibility, error,
) {
	return ArtifactEligibility{}, unwired()
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func (UnwiredArtifactPorts) Lookup(context.Context, ArtifactLookupQuery) (ArtifactLookup, error) {
	return ArtifactLookup{}, unwired()
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func (UnwiredArtifactPorts) Commit(context.Context, ArtifactCommitRequest) (ArtifactOperation, error) {
	return ArtifactOperation{}, unwired()
}

// artifactReason 只承载内部诊断原因链，不进入错误的可展示描述或响应正文。
type artifactReason string

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func (r artifactReason) Error() string { return string(r) }

// reviewFault 沿用下游已登记码、描述与原因链，不把 404／超时改写成确定失败。
// 下游已带登记码时沿用其码与可安全展示描述，仅补充可诊断原因链。
// 404、超时与结构错绑都不改写成确定失败或确定已写。
func reviewFault(err error) error {
	if err == nil {
		return withCause(ErrInvalid, artifactReason("下游回执结构与评审稿不匹配"))
	}
	return AsFault(err)
}

// ArtifactReview 是查证结论；CommitSent 与 ExactRefs 用于断言拒绝后的副作用。
// 结论只记录内部查证状态、原证明引用与权威确切 Ref 集。
// CommitSent 与 AcceptanceQueried 供反例断言拒绝后的状态与副作用。
type ArtifactReview struct {
	Stage             string
	State             string
	ProofRef          string
	ExactRefs         []Ref
	CommitSent        bool
	AcceptanceQueried bool
}

// ArtifactReviewer 按阶段资格与两步查证决定是否允许进入 COMMIT。
type ArtifactReviewer struct{ Ports ArtifactPorts }

// Review 每阶段重新核验当前资格；只有 COMMIT／FINALIZE 才进行两步查证。
// 资格核验失败、未决或错绑一律保留 RECONCILING，不进入 COMMIT。
func (v ArtifactReviewer) Review(ctx context.Context, stage string, intent ArtifactIntent) (
	ArtifactReview, error,
) {
	rev := ArtifactReview{Stage: stage, State: ArtifactStateReconciling}
	// 阶段、绑定或端口任一不合法都失败关闭，不生成伪造的资格回执。
	if !artifactStage(stage) || !intent.valid() || v.Ports == nil {
		return rev, withCause(ErrDownstreamUnwired, ErrInvalid)
	}
	q := eligibilityQuery(stage, intent)
	elig, err := v.Ports.Eligibility(ctx, q)
	if err != nil || !elig.matches(q, intent.Binding) {
		return rev, reviewFault(err)
	}
	rev.State = ArtifactStateEligible
	if stage != ArtifactStageCommit && stage != ArtifactStageFinalize {
		return rev, nil
	}
	return v.verifyThenCommit(ctx, stage, intent, rev)
}

// 字段名与取值口径只取成果评审稿，代码只作适配，不自造字段或编号。
// 未决、错绑或缺少权威事实一律失败关闭，不代权威判权。
func (v ArtifactReviewer) verifyThenCommit(ctx context.Context, stage string,
	intent ArtifactIntent, rev ArtifactReview,
) (ArtifactReview, error) {
	rev, err := v.verifyTwoStep(ctx, intent, rev)
	if err != nil {
		return rev, err
	}
	if stage != ArtifactStageCommit {
		return rev, nil
	}
	// FINALIZE 止于两步查证结论，只有 COMMIT 才发出封存提交。
	return v.commitVerified(ctx, intent, rev)
}

// verifyTwoStep 固定先以 FACT 查原坐标，发现原 proof_ref 后才查 ACCEPTANCE。
// 两步顺序由调用记录可判定：FACT 先于 ACCEPTANCE，且 ACCEPTANCE 必带 proof_ref。
// 任一步 404、超时、未决或证据不匹配都不生成确切版本 Ref。
func (v ArtifactReviewer) verifyTwoStep(ctx context.Context, intent ArtifactIntent,
	rev ArtifactReview,
) (ArtifactReview, error) {
	fact, err := v.Ports.Lookup(ctx, lookupQuery(intent.Binding, EvidenceUseFact, ""))
	if err != nil || !fact.valid(EvidenceUseFact, "") {
		return rev, reviewFault(err)
	}
	proofRef := factProofRef(fact)
	// 未决 FACT 不推为未写或已完成，保留原意图交任务中心恢复。
	if proofRef == "" {
		return rev, withCause(ErrHeld, artifactReason("FACT 未给出原证明引用，保留未决"))
	}
	// 只有拿到原 proof_ref 才发起 ACCEPTANCE，查询仍按原坐标进行。
	rev.AcceptanceQueried = true
	acc, err := v.Ports.Lookup(ctx, lookupQuery(intent.Binding, EvidenceUseAcceptance, proofRef))
	if err != nil || !acc.valid(EvidenceUseAcceptance, proofRef) {
		return rev, reviewFault(err)
	}
	if !acc.Proof.matches(intent, proofRef) || !acc.Integrity.matches(*acc.Proof) {
		return rev, withCause(ErrInvalid, artifactReason("原证明与绑定或完整性证据不匹配"))
	}
	rev.ProofRef, rev.State, rev.ExactRefs = proofRef, ArtifactStateVerified, acc.Proof.exactRefs()
	return rev, nil
}

// commitVerified 只在两步查证通过后发出 commitments 正文；202 只记受理中。
// 提交只在两步查证通过后发生；回执未达 SUCCEEDED 时清空确切 Ref 集。
func (v ArtifactReviewer) commitVerified(ctx context.Context, intent ArtifactIntent,
	rev ArtifactReview,
) (ArtifactReview, error) {
	op, err := v.Ports.Commit(ctx, ArtifactCommitRequest{
		ManifestDigest: intent.ManifestDigest, BindingDigest: intent.BindingDigest})
	rev.CommitSent = true
	if err != nil || !op.valid() {
		rev.ExactRefs, rev.ProofRef, rev.State = nil, "", ArtifactStateReconciling
		return rev, reviewFault(err)
	}
	// 202／ACCEPTED 与 VERIFYING 都只是未决受理，继续按原键查证。
	if op.Status != "SUCCEEDED" {
		// 受理中继续按原键查证，不展示成功、不生成已接纳版本 Ref。
		rev.ExactRefs, rev.State = nil, ArtifactStateAccepted
		return rev, withCause(ErrAcceptedPending, artifactReason("原封存请求已受理，接纳决定未出"))
	}
	// SUCCEEDED 的确切 Ref 集仍须与原证明逐项一致，否则不生成版本 Ref。
	if !slices.Equal(op.Artifacts, rev.ExactRefs) {
		rev.ExactRefs, rev.ProofRef, rev.State = nil, "", ArtifactStateReconciling
		return rev, withCause(ErrInvalid, artifactReason("操作回执的确切 Ref 集与原证明不一致"))
	}
	return rev, nil
}
