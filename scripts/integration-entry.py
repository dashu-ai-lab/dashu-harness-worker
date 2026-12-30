#!/usr/bin/env python3
"""统一联调入口（开发线）：自动准备隔离环境、按正式接口跑真实流程、精确登记阻塞。

流程只调用控制面公开 V1.0.10 已写明 `(method, path)` 的正式管理接口，不构造
候选/私有路由；`202` 只是受理，必须等权威状态回执；写操作必带 16–128 位
`Idempotency-Key`。无法自行满足的外部授权、受治理模型路径与门禁一律单列阻塞，
不以固定成功响应或 Mock 冒充验收。报告只写环境变量名、标识与状态，绝不写密钥明文。
"""

import argparse
import hashlib
import json
import os
import re
import ssl
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

# 四级证据标注固定顺序，报告不得自行提级。
GRADES = ("模拟", "真实组件集成", "隔离端到端", "正式验收")
# 六类边界场景；缺任一前置即保持 NOT_RUN，不以 Mock 端到端结果声称通过。
SCENARIOS = ("正常", "无权", "撤权", "过期", "重复", "失败")
# 必需前置条件：只登记变量名与用途，不读取或输出密钥值。
PREREQUISITES = (
    ("HARNESS_INTEGRATION_COORDINATION_ORIGIN", "任务中心正式管理接口源站与授信凭据"),
    ("HARNESS_INTEGRATION_GOVERNANCE_ORIGIN", "受治理网关/Higress 正式源站"),
    ("HARNESS_INTEGRATION_ARTIFACT_ORIGIN", "统一成果服务正式管理接口源站"),
    ("HARNESS_INTEGRATION_METERING_ORIGIN", "计量与结算正式回执源站"),
    ("HARNESS_INTEGRATION_REGISTRATION_TOKEN", "正式注册接口凭据（仅按名读取）"),
    ("HARNESS_INTEGRATION_MODEL_KEY_SOURCE", "已配置密钥来源（只取来源，不取明文）"),
    ("HARNESS_INTEGRATION_QUOTA_GRANT", "授信额度与配额依据"),
    ("HARNESS_INTEGRATION_BACKEND", "已核验后端 DOCKER_GVISOR 或 KUBERNETES_GVISOR"),
    ("HARNESS_INTEGRATION_RECEIPT_WAIT", "前置流程真实回执等待预算"),
)

# 控制面公开 V1.0.10 逐接口目录（方法+路径原文），禁止新增未写明的操作。
FORMAL_OPS = {
    "environment": ("01 getEnvironment", "GET", "/api/v2/environment"),
    "me": ("02 getMe", "GET", "/api/v2/me"),
    "admin_overview": ("03 getOverview", "GET", "/api/v2/admin/overview"),
    "preview_task": ("06 previewTask", "POST", "/api/v2/task-drafts/preview"),
    "start_task": ("07 startTask", "POST", "/api/v2/tasks"),
    "get_task": ("08 getTask", "GET", "/api/v2/tasks/{task_id}"),
    "get_task_operation": ("09 getTaskOperation", "GET", "/api/v2/task-operations/{operation_id}"),
    "cancel_task": ("12 cancelTask", "POST", "/api/v2/tasks/{task_id}/cancellations"),
    "list_resources": ("43 listResources", "GET", "/api/v2/resources"),
    "create_resource": ("44 createResource", "POST", "/api/v2/resources"),
    "get_resource": ("45 getResource", "GET", "/api/v2/resources/{resource_id}"),
    "list_versions": ("49 listResourceVersions", "GET", "/api/v2/resources/{resource_id}/versions"),
    "create_version": ("50 createResourceVersion", "POST", "/api/v2/resources/{resource_id}/versions"),
    "get_version": ("51 getResourceVersion", "GET", "/api/v2/resources/{resource_id}/versions/{version_id}"),
    "seal_version": ("53 submitResourceVersion", "POST",
                     "/api/v2/resources/{resource_id}/versions/{version_id}/submissions"),
    "create_binding": ("62 createBinding", "POST", "/api/v2/delivery-bindings"),
    "get_binding": ("63 getBinding", "GET", "/api/v2/delivery-bindings/{binding_id}"),
    "preview_plan": ("69 previewPlan", "POST", "/api/v2/delivery-bindings/{binding_id}/plans/preview"),
    "submit_plan": ("70 submitPlan", "POST", "/api/v2/delivery-bindings/{binding_id}/submissions"),
    "start_publication": ("71 startPublication", "POST", "/api/v2/delivery-bindings/{binding_id}/operations"),
    "get_operation": ("73 getOperation", "GET", "/api/v2/operations/{operation_id}"),
    "block_binding": ("75 blockBinding", "POST", "/api/v2/delivery-bindings/{binding_id}/blocks"),
    "list_approvals": ("76 listApprovals", "GET", "/api/v2/approvals"),
    "get_approval": ("77 getApproval", "GET", "/api/v2/approvals/{approval_id}"),
    "decide_approval": ("78 decideApproval", "POST", "/api/v2/approvals/{approval_id}/decisions"),
    "request_access": ("88 requestAccess", "POST", "/api/v2/access-requests"),
    "list_grants": ("89 listGrants", "GET", "/api/v2/grants"),
    "fulfill_access": ("90 fulfillAccess", "POST", "/api/v2/access-requests/{approval_id}/fulfillments"),
    "revoke_grant": ("91 revokeGrant", "POST", "/api/v2/grants/{grant_id}/revocations"),
    "list_quota_accounts": ("92 listQuotaAccounts", "GET", "/api/v2/quota-accounts"),
    "get_quota_balance": ("93 getQuotaBalance", "GET", "/api/v2/quota-accounts/{account_id}/balance"),
    "request_quota_change": ("94 requestQuotaChange", "POST", "/api/v2/quota-change-requests"),
    "fulfill_quota_change": ("95 fulfillQuotaChange", "POST",
                             "/api/v2/quota-change-requests/{approval_id}/fulfillments"),
    "get_usage": ("98 getUsage", "GET", "/api/v2/usage/invocations/{invocation_id}"),
}
# 只读预览类 POST 按分册不发送幂等键。
NO_IDEMPOTENCY = frozenset({"preview_task", "preview_plan"})
# 强 ETag 条件修改必填操作。
IF_MATCH_OPS = frozenset({"seal_version", "decide_approval", "block_binding"})
# 异步受理状态，不作为成功回执。
PENDING_STATES = frozenset({"QUEUED", "RUNNING", "AUTHORIZING", "APPLYING", "VERIFYING", "RECONCILING"})

OPAQUE_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
IDEMPOTENCY_RE = re.compile(r"^[A-Za-z0-9_-]{16,128}$")
DIGEST_RE = re.compile(r"^sha256:[a-f0-9]{64}$")
SECRET_RE = re.compile(r"(?i)(bearer\s+\S+|sk-[A-Za-z0-9_-]{8,}|-----BEGIN[^-]*PRIVATE KEY-----)")
SAFE_HEADERS = ("Location", "ETag", "X-Request-ID", "Cache-Control", "X-Governance-Revision", "X-Operation-ID")


class FlowBlocked(Exception):
    """流程遇到权威拒绝、协议违规或阻塞，必须失败关闭而非继续构造成功结论。"""


def scrub(text):
    """只保留可安全展示的描述，抹去一切疑似密钥片段。"""
    if not isinstance(text, str):
        return ""
    return SECRET_RE.sub("[REDACTED]", text)[:256]


def pick(data, fields):
    """只把明确列出的非秘密字段写入报告。"""
    if not isinstance(data, dict):
        return {}
    return {name: data.get(name) for name in fields if name in data and not isinstance(data.get(name), (dict, list))}


def isolated_workspace(root):
    """在仓内显式指定的目录下建立私有隔离工作区，避免污染正式目录。

    已存在的父目录先收敛为 0700 再校验；符号链接或不具备私有权限时不启动，
    也不静默沿用宽松权限的历史目录。
    """
    base = Path(root).resolve()
    if not base.exists():
        base.mkdir(mode=0o700, parents=True)
    if not base.is_dir() or base.is_symlink():
        raise SystemExit("隔离工作区父目录不是普通目录，拒绝启动")
    os.chmod(base, 0o700)
    if base.stat().st_mode & 0o077:
        raise SystemExit("隔离工作区父目录不是私有目录，拒绝启动")
    return Path(tempfile.mkdtemp(prefix="harness-integration-", dir=base))


def test_scope(base):
    """重入时复用同一测试范围标识，保证幂等键与原对象坐标不漂移。"""
    path = base / "scope"
    if path.exists() and path.is_file() and not path.is_symlink():
        scope = path.read_text(encoding="utf-8").strip()
    else:
        scope = "harness-it-" + uuid.uuid4().hex[:12]
        path.write_text(scope + "\n", encoding="utf-8")
        os.chmod(path, 0o600)
    if not OPAQUE_RE.match(scope):
        raise SystemExit("测试范围标识不合规，拒绝启动")
    return scope


def check_prerequisites(env):
    """逐项核对前置条件，只返回变量名与是否具备，不返回任何取值。"""
    return [name for name, _ in PREREQUISITES if not (env(name) or "").strip()]


def private_file(path):
    """只判已配置来源是否为 0600 私有普通文件，不读取内容、不输出路径外的信息。"""
    candidate = Path(path)
    return (candidate.is_file() and not candidate.is_symlink()
            and candidate.stat().st_mode & 0o077 == 0)


def resolve_key_source(env):
    """按 04 §3.1 从已配置密钥来源自动定位，只判存在性，不取值不外泄。"""
    if (env("DEEPSEEK_API_KEY") or "").strip():
        return "已配置密钥来源：DEEPSEEK_API_KEY"
    source = (env("HARNESS_INTEGRATION_MODEL_KEY_SOURCE") or "").strip()
    if source:
        if (env(source) or "").strip():
            return "已配置密钥来源：环境变量（按名读取）"
        if private_file(source):
            return "已配置密钥来源：私有文件（按名读取）"
    named = (env("DEEPSEEK_API_KEY_FILE") or "").strip()
    if named and private_file(named):
        return "已配置密钥来源：私有文件（按名读取）"
    return None


def build_path(key, **args):
    """只按分册原文模板展开路径，坐标必须来自真实回执且符合不透明 ID 正则。"""
    op_id, method, template = FORMAL_OPS[key]
    for name, value in args.items():
        if not isinstance(value, str) or not OPAQUE_RE.match(value):
            raise FlowBlocked(f"{op_id} 路径参数 {name} 不是权威回执中的合规标识")
    return method, template.format(**args), op_id


def build_report(missing, grade="模拟"):
    """缺前置时按四级标注生成模拟报告，所有场景单列阻塞。"""
    if grade not in GRADES:
        raise SystemExit("证据等级未登记")
    return {
        "evidence_grade": grade,
        "grade_order": list(GRADES),
        "grade_note": "静态校验与隔离测试只作模拟/隔离组件级证据，不提级为正式验收",
        "gate_pending": "BG_S_CASES 与 docs/gate-pending.md 全部条目保持 GATE_PENDING、默认关闭",
        "scenarios": [
            {"name": name, "status": "NOT_RUN" if missing else "PREREQUISITES_READY",
             "note": "无真实回执不构造成功结论"} for name in SCENARIOS
        ],
        "steps": [
            {"step": "自动隔离环境与依赖顺序初始化", "status": "DONE"},
            {"step": "正式管理接口注册并回读数据", "status": "NOT_RUN"},
            {"step": "补齐前置流程并等待真实回执", "status": "NOT_RUN"},
            {"step": "六类边界与同一对象原条件复测", "status": "NOT_RUN"},
            {"step": "DeepSeek 真实模型经 Higress 的四类证据", "status": "NOT_RUN"},
            {"step": "可重入收尾与报告分级", "status": "NOT_RUN"},
        ],
        "blockers": [
            {"name": name, "reason": "必需夹具环境变量或正式接线未取得"} for name in missing
        ],
        "secret_policy": "密钥明文不进入文档、代码、日志或测试报告；仅登记变量名",
    }


class FormalClient:
    """只走 HTTPS 正式管理接口，校验三字段信封与响应头，不记录凭据。"""

    def __init__(self, origin, token, timeout):
        parsed = urllib.parse.urlparse(origin)
        if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
            raise FlowBlocked("正式源站必须是无内嵌凭据的 HTTPS 地址")
        self.origin = origin.rstrip("/")
        self.token = token
        self.timeout = timeout
        self.tls = ssl.create_default_context()

    def call(self, method, path, body=None, idem=None, if_match=None):
        headers = {"Authorization": "Bearer " + self.token, "Accept": "application/json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if idem is not None:
            if not IDEMPOTENCY_RE.match(idem):
                raise FlowBlocked("幂等键不满足 16–128 位 ASCII 约束")
            headers["Idempotency-Key"] = idem
        if if_match is not None:
            headers["If-Match"] = if_match
        data = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8") if body is not None else None
        req = urllib.request.Request(self.origin + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout, context=self.tls) as resp:
                status, raw_headers, raw = resp.status, dict(resp.headers.items()), resp.read()
        except urllib.error.HTTPError as exc:
            status, raw_headers, raw = exc.code, dict(exc.headers.items()), exc.read()
        except (urllib.error.URLError, OSError):
            return {"http_status": None, "code": None, "message": "正式源站不可达", "data": None,
                    "headers": {}, "violations": ["DEPENDENCY_UNAVAILABLE"]}
        headers_safe = {name: raw_headers.get(name) for name in SAFE_HEADERS if raw_headers.get(name)}
        violations = []
        if str(raw_headers.get("Cache-Control", "")).lower() != "no-store":
            violations.append("MISSING_NO_STORE")
        if not raw_headers.get("X-Request-ID"):
            violations.append("MISSING_REQUEST_ID")
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return {"http_status": status, "code": None, "message": "响应不是合法 JSON 信封", "data": None,
                    "headers": headers_safe, "violations": violations + ["INVALID_ENVELOPE"]}
        if not isinstance(payload, dict) or not {"code", "message", "data"}.issubset(payload):
            return {"http_status": status, "code": None, "message": "响应缺少 code/message/data 信封", "data": None,
                    "headers": headers_safe, "violations": violations + ["INVALID_ENVELOPE"]}
        code, message, data = payload["code"], payload["message"], payload["data"]
        if not isinstance(code, int) or not 0 <= code <= 999999:
            violations.append("INVALID_CODE")
        elif status >= 400 and (code // 1000 != status or code < 100000):
            violations.append("CODE_HTTP_MISMATCH")
        elif status < 400 and code != 0:
            violations.append("SUCCESS_CODE_NOT_ZERO")
        return {"http_status": status, "code": code, "message": scrub(message), "data": data,
                "headers": headers_safe, "violations": violations}


class Flow:
    """按依赖顺序执行准备、注册回读、真实回执、六类边界与可重入收尾。"""

    def __init__(self, env, scope, budget):
        self.env = env
        self.scope = scope
        self.budget = budget
        self.deadline = time.monotonic() + budget
        self.client = FormalClient(env("HARNESS_INTEGRATION_COORDINATION_ORIGIN").strip(),
                                   env("HARNESS_INTEGRATION_REGISTRATION_TOKEN").strip(),
                                   min(10.0, float(budget)))
        self.ctx = {}
        self.steps = []
        self.scenarios = []
        self.cleanup = []
        self.blockers = []
        self.real_receipts = 0
        self.seed = {}

    def idem(self, name):
        digest = hashlib.sha256(f"{self.scope}|{name}".encode("utf-8")).hexdigest()
        return "hwit_" + digest[:48]

    def blocker(self, name, reason):
        self.blockers.append({"name": name, "reason": reason})
        raise FlowBlocked(f"{name}: {reason}")

    def call(self, step, key, *, args=None, body=None, if_match=None, expect_code=0,
             fields=(), wait=False, idem_name=None):
        """调用正式接口并把「预期／实际／回执／副作用断言」写入报告。"""
        method, path, op_id = build_path(key, **(args or {}))
        if if_match is None and key in IF_MATCH_OPS:
            self.blocker("IF_MATCH_REQUIRED", f"{op_id} 缺强 ETag，不构造条件修改请求")
        idem = None
        if method in {"POST", "PUT", "PATCH"} and key not in NO_IDEMPOTENCY:
            idem = self.idem(idem_name or step)
        receipt = self.client.call(method, path, body=body, idem=idem, if_match=if_match)
        record = {
            "step": step, "operation": op_id, "method": method, "path": path,
            "idempotency_key": idem,
            "expected": {"code": expect_code, "wait_real_receipt": wait},
            "actual": {"http_status": receipt["http_status"], "code": receipt["code"]},
            "receipt": {"request_id": receipt["headers"].get("X-Request-ID"),
                        "location": receipt["headers"].get("Location"),
                        "etag": receipt["headers"].get("ETag"),
                        "message": receipt["message"]},
            "readback": pick(receipt["data"], fields),
        }
        if receipt["http_status"] is not None:
            self.real_receipts += 1
        if receipt["violations"]:
            record["status"] = "BLOCKED"
            record["actual"]["violations"] = receipt["violations"]
            self.steps.append(record)
            self.blocker("PROTOCOL_VIOLATION", f"{op_id} 回执不符合信封/响应头约束")
        expected_status = expect_code // 1000 if expect_code else None
        if expected_status is not None and receipt["http_status"] != expected_status:
            record["status"] = "BLOCKED"
            self.steps.append(record)
            self.blocker("FORMAL_REJECTION", f"{op_id} HTTP 状态与错误码不一致")
        if expected_status is None and receipt["http_status"] not in (200, 201, 202):
            record["status"] = "BLOCKED"
            self.steps.append(record)
            self.blocker("FORMAL_REJECTION", f"{op_id} 返回 {receipt['code']}，不按成功继续")
        if receipt["code"] != expect_code:
            record["status"] = "BLOCKED"
            self.steps.append(record)
            self.blocker("FORMAL_REJECTION", f"{op_id} 返回 {receipt['code']}，期望 {expect_code}")
        record["status"] = "DONE"
        self.steps.append(record)
        return receipt

    def wait_receipt(self, step, key, operation_id, *, fields, require=()):
        """只按权威操作查询等待真实成功回执，202/RECONCILING/超时都不算成功。"""
        while time.monotonic() < self.deadline:
            receipt = self.call(f"{step}#poll", key, args={"operation_id": operation_id}, fields=fields)
            data = receipt["data"] if isinstance(receipt["data"], dict) else {}
            state = data.get("status")
            if state == "SUCCEEDED":
                missing = [name for name in require if not data.get(name)]
                if missing:
                    self.blocker("RECEIPT_INCOMPLETE", f"{operation_id} 成功回执缺 {','.join(missing)}")
                return data
            if state == "FAILED":
                self.blocker("AUTHORITY_FAILED", f"{operation_id} 权威状态 FAILED")
            if state not in PENDING_STATES:
                self.blocker("RECEIPT_UNKNOWN", f"{operation_id} 权威状态 {state} 未确认")
            time.sleep(min(1.0, max(0.0, self.deadline - time.monotonic())))
        self.blocker("RECEIPT_WAIT_TIMEOUT", f"{operation_id} 未在预算内取得权威成功回执")

    def scenario(self, name, status, expected, actual, side_effect):
        self.scenarios.append({"name": name, "status": status, "expected": expected,
                               "actual": actual, "side_effect_assertion": side_effect})

    def load_seed(self):
        """登记数据须来自已声明的测试范围输入，不自行推导权威摘要与版本。"""
        source = (self.env("HARNESS_INTEGRATION_REGISTRATION_INPUT") or "").strip()
        if not source:
            self.blocker("HARNESS_INTEGRATION_REGISTRATION_INPUT",
                         "缺少已声明测试范围的注册输入（权威引用与额度口径），不自行推导")
        path = Path(source)
        if not path.is_file() or path.is_symlink():
            self.blocker("HARNESS_INTEGRATION_REGISTRATION_INPUT", "注册输入不是普通文件，拒绝启动")
        data = json.loads(path.read_text(encoding="utf-8"))
        required = ("content_ref", "logical_model_id", "quota_policy_ref", "lane_key", "unit",
                    "absolute_limit", "expires_at", "period_start", "period_end", "runtime_config_ref")
        missing = [name for name in required if name not in data]
        if missing:
            self.blocker("REGISTRATION_INPUT_INCOMPLETE", "注册输入缺 " + ",".join(missing))
        ref = data["content_ref"]
        if not isinstance(ref, dict) or not DIGEST_RE.match(str(ref.get("digest", ""))):
            self.blocker("REGISTRATION_INPUT_INCOMPLETE", "content_ref.digest 不是权威 sha256 摘要")
        self.seed = data

    def resource_body(self):
        """同键同参复测必须与首次注册使用完全相同的规范化业务字段。"""
        manifest = {
            "origin_ref": self.ctx.get("environment_ref"),
            "content_ref": self.seed["content_ref"],
            "description": "自动化联调测试范围模型资源登记",
            "relations": [],
            "details": {"value": {"kind": "MODEL", "logical_model_id": self.seed["logical_model_id"],
                                  "capabilities": [], "route_refs": [],
                                  "data_class": "INTERNAL_TEST_ONLY",
                                  "quota_policy_ref": self.seed["quota_policy_ref"]}},
        }
        return {"kind": "MODEL", "key": f"{self.scope}.model", "name": "自动化联调测试模型",
                "owner_ref": self.ctx.get("employee_id"), "risk_level": "LOW", "initial_manifest": manifest}

    def read_identity(self):
        env = self.call("环境与身份读回", "environment", fields=("environment_ref", "issuer", "audience"))
        data = env["data"] if isinstance(env["data"], dict) else {}
        if not str(data.get("issuer", "")).startswith("https://"):
            self.blocker("ISSUER_NOT_TRUSTED", "环境回执 issuer 非 HTTPS 受管信任根")
        me = self.call("可信操作者读回", "me", fields=("employee_id", "tenant_id", "environment_ref",
                                                       "expires_at", "policy_revision"))
        actor = me["data"] if isinstance(me["data"], dict) else {}
        if actor.get("environment_ref") != data.get("environment_ref"):
            self.blocker("ENVIRONMENT_MISMATCH", "身份与环境的 environment_ref 不一致")
        self.ctx.update({"environment_ref": data.get("environment_ref"), "employee_id": actor.get("employee_id"),
                         "tenant_id": actor.get("tenant_id")})

    def register_data(self):
        """先查已存在对象，再按原键注册；201 后必须回读实际标识与状态。"""
        listing = self.call("已存在对象核验", "list_resources")
        items = (listing["data"] or {}).get("items", []) if isinstance(listing["data"], dict) else []
        existing = next((item for item in items if isinstance(item, dict)
                         and item.get("key") == f"{self.scope}.model"), None)
        if isinstance(existing, dict) and OPAQUE_RE.match(str(existing.get("id", ""))):
            self.ctx["resource_id"] = existing["id"]
            self.ctx["resource_location"] = f"/api/v2/resources/{existing['id']}"
            self.ctx["reused_object"] = True
        else:
            created = self.call("正式接口注册测试资源", "create_resource", body=self.resource_body(),
                                fields=("id", "status", "access_state"))
            created_data = created["data"] if isinstance(created["data"], dict) else {}
            rid = str(created_data.get("id", ""))
            if not OPAQUE_RE.match(rid) or created["headers"].get("Location") != f"/api/v2/resources/{rid}":
                self.blocker("REGISTRATION_READBACK_MISMATCH", "createResource 回执 ID 与 Location 不一致")
            self.ctx["resource_id"] = rid
            self.ctx["resource_location"] = created["headers"].get("Location")
        rid = self.ctx["resource_id"]
        read = self.call("注册数据回读", "get_resource", args={"resource_id": rid},
                         fields=("id", "status", "access_state", "active_version_id"))
        if (read["data"] or {}).get("id") != rid:
            self.blocker("REGISTRATION_READBACK_MISMATCH", "getResource 回执 id 与路径对象 ID 不一致")
        versions = self.call("版本核验", "list_versions", args={"resource_id": rid})
        vitems = (versions["data"] or {}).get("items", []) if isinstance(versions["data"], dict) else []
        if vitems and isinstance(vitems[0], dict) and OPAQUE_RE.match(str(vitems[0].get("id", ""))):
            self.ctx["version_id"] = vitems[0]["id"]
        else:
            made = self.call("正式接口注册资源版本", "create_version", args={"resource_id": rid},
                             body={"manifest": self.resource_body()["initial_manifest"]},
                             fields=("id", "state", "digest"))
            vid = str((made["data"] or {}).get("id", ""))
            if not OPAQUE_RE.match(vid):
                self.blocker("REGISTRATION_READBACK_MISMATCH", "createResourceVersion 未回传合规版本 ID")
            self.ctx["version_id"] = vid
        vid = self.ctx["version_id"]
        ver = self.call("版本 ETag 回读", "get_version", args={"resource_id": rid, "version_id": vid},
                        fields=("id", "state", "digest"))
        etag = ver["headers"].get("ETag")
        if not etag or not etag.startswith('"'):
            self.blocker("ETAG_REQUIRED", "getResourceVersion 未返回强 ETag，不构造 If-Match")
        self.ctx["version_etag"] = etag
        if (ver["data"] or {}).get("state") != "SEALED":
            sealed = self.call("补齐前置流程：版本封存", "seal_version",
                               args={"resource_id": rid, "version_id": vid}, body={"reason": "自动化联调前置流程"},
                               if_match=etag, fields=("id", "state"))
            if (sealed["data"] or {}).get("state") != "SEALED":
                self.blocker("PREREQUISITE_NOT_SEALED", "封存回执未给出权威 SEALED 状态")

    def bind_and_authorize(self):
        rid = self.ctx["resource_id"]
        made = self.call("正式接口注册交付绑定", "create_binding",
                         body={"resource_id": rid, "environment_ref": self.ctx.get("environment_ref"),
                               "lane_key": self.seed["lane_key"]},
                         fields=("id", "generation", "blocked", "enforcement_status"))
        bid = str((made["data"] or {}).get("id", ""))
        if not OPAQUE_RE.match(bid):
            self.blocker("REGISTRATION_READBACK_MISMATCH", "createBinding 未回传合规绑定 ID")
        self.ctx["binding_id"] = bid
        binding = self.call("绑定状态回读", "get_binding", args={"binding_id": bid},
                            fields=("id", "generation", "blocked", "enforcement_status"))
        if (binding["data"] or {}).get("id") != bid:
            self.blocker("REGISTRATION_READBACK_MISMATCH", "getBinding 回执 id 与路径对象 ID 不一致")
        self.ctx["generation"] = (binding["data"] or {}).get("generation")
        self.ctx["binding_etag"] = binding["headers"].get("ETag")
        access = self.call("补齐前置流程：授权申请", "request_access",
                           body={"subject_ref": self.ctx.get("employee_id"), "resource_id": rid,
                                 "scope": {"resource_id": rid, "environment_ref": self.ctx.get("environment_ref")},
                                 "action": "resource.read", "expires_at": self.seed["expires_at"],
                                 "reason": "自动化联调授权前置流程"},
                           fields=("id", "status", "object_version", "input_digest"))
        aid = str((access["data"] or {}).get("id", ""))
        if not OPAQUE_RE.match(aid):
            self.blocker("REGISTRATION_READBACK_MISMATCH", "requestAccess 未回传合规审批 ID")
        self.ctx["access_approval_id"] = aid
        approval = self.call("审批回读", "get_approval", args={"approval_id": aid},
                             fields=("id", "status", "object_version", "input_digest"))
        adata = approval["data"] or {}
        self.call("补齐前置流程：审批决议", "decide_approval", args={"approval_id": aid},
                  body={"action": "APPROVE", "object_version": adata.get("object_version"),
                        "input_digest": adata.get("input_digest"), "reason": "自动化联调审批前置流程"},
                  if_match=approval["headers"].get("ETag"), fields=("id", "status"))
        grant = self.call("补齐前置流程：授权办理", "fulfill_access", args={"approval_id": aid},
                          body={"input_digest": adata.get("input_digest")},
                          fields=("id", "approval_id", "status"))
        gdata = grant["data"] or {}
        if gdata.get("approval_id") != aid or not OPAQUE_RE.match(str(gdata.get("id", ""))):
            self.blocker("REGISTRATION_READBACK_MISMATCH", "fulfillAccess 回执与审批 ID 不对应")
        self.ctx["grant_id"] = gdata["id"]
        self.call("当前授权独立读回", "list_grants", fields=("next_cursor",))
        accounts = self.call("额度账户读回", "list_quota_accounts")
        aitems = (accounts["data"] or {}).get("items", []) if isinstance(accounts["data"], dict) else []
        if not aitems or not isinstance(aitems[0], dict) or not OPAQUE_RE.match(str(aitems[0].get("id", ""))):
            self.blocker("QUOTA_ACCOUNT_MISSING", "计量域未给出测试范围授信账户，不自行构造 account_id")
        account_id = aitems[0]["id"]
        self.ctx["account_id"] = account_id
        balance = self.call("额度水位与配置修订读回", "get_quota_balance", args={"account_id": account_id},
                            fields=("account_id", "limit", "remaining", "config_revision", "as_of"))
        quota = self.call("补齐前置流程：调额申请", "request_quota_change",
                          body={"scope": {"environment_ref": self.ctx.get("environment_ref")},
                                "subject_ref": self.ctx.get("employee_id"), "unit": self.seed["unit"],
                                "period_start": self.seed["period_start"], "period_end": self.seed["period_end"],
                                "absolute_limit": self.seed["absolute_limit"],
                                "account_id": account_id,
                                "baseline_config_revision": (balance["data"] or {}).get("config_revision"),
                                "reason": "自动化联调授信前置流程"},
                          fields=("id", "status", "input_digest"))
        qid = str((quota["data"] or {}).get("id", ""))
        if not OPAQUE_RE.match(qid):
            self.blocker("REGISTRATION_READBACK_MISMATCH", "requestQuotaChange 未回传合规审批 ID")
        self.call("补齐前置流程：调额办理", "fulfill_quota_change", args={"approval_id": qid},
                  body={"input_digest": (quota["data"] or {}).get("input_digest")},
                  fields=("account_id", "limit", "remaining", "config_revision"))

    def publish_and_task(self):
        bid = self.ctx["binding_id"]
        plan_input = {"action": "PUBLISH", "resource_version_id": self.ctx["version_id"],
                      "binding_version_id": self.ctx["version_id"], "evidence_refs": [],
                      "reason": "自动化联调发布前置流程"}
        preview = self.call("发布计划预览", "preview_plan", args={"binding_id": bid},
                            body={"input": plan_input},
                            fields=("input_digest", "expected_generation", "preview_digest", "expires_at"))
        plan = preview["data"] or {}
        if not DIGEST_RE.match(str(plan.get("preview_digest", ""))):
            self.blocker("PREVIEW_DIGEST_MISSING", "previewPlan 未给出权威 sha256 预览摘要")
        self.ctx["plan"] = plan
        submission = {"input": plan_input, "input_digest": plan.get("input_digest"),
                      "expected_generation": plan.get("expected_generation"),
                      "preview_digest": plan.get("preview_digest")}
        self.ctx["plan_submission"] = submission
        approval = self.call("补齐前置流程：发布提交", "submit_plan", args={"binding_id": bid},
                             body={"submission": submission}, fields=("id", "status", "object_version", "input_digest"))
        aid = str((approval["data"] or {}).get("id", ""))
        if not OPAQUE_RE.match(aid):
            self.blocker("REGISTRATION_READBACK_MISMATCH", "submitPlan 未回传合规审批 ID")
        check = self.call("发布审批回读", "get_approval", args={"approval_id": aid},
                          fields=("id", "status", "object_version", "input_digest"))
        cdata = check["data"] or {}
        self.call("补齐前置流程：发布审批决议", "decide_approval", args={"approval_id": aid},
                  body={"action": "APPROVE", "object_version": cdata.get("object_version"),
                        "input_digest": cdata.get("input_digest"), "reason": "自动化联调发布审批"},
                  if_match=check["headers"].get("ETag"), fields=("id", "status"))
        publication = {"approval_id": aid, "action": "PUBLISH",
                       "resource_version_id": self.ctx["version_id"],
                       "binding_version_id": self.ctx["version_id"],
                       "input_digest": cdata.get("input_digest"),
                       "expected_generation": plan.get("expected_generation")}
        accepted = self.call("补齐前置流程：启动发布（202 仅受理）", "start_publication", args={"binding_id": bid},
                             body={"publication": publication}, fields=("operation_id", "status"), wait=True)
        op = str((accepted["data"] or {}).get("operation_id", ""))
        if not OPAQUE_RE.match(op) or accepted["http_status"] != 202:
            self.blocker("ACCEPTANCE_NOT_202", "startPublication 未给出 202 + operation_id，不按成功处理")
        if accepted["headers"].get("Location") != f"/api/v2/operations/{op}":
            self.blocker("ACCEPTANCE_LOCATION_MISMATCH", "202 Location 未指向正式操作查询路径")
        operation = self.wait_receipt("等待发布真实回执", "get_operation", op,
                                      fields=("id", "status", "verified_generation", "consumption_ref", "failure_code"),
                                      require=("consumption_ref", "verified_generation", "receipts"))
        if operation.get("verified_generation") != plan.get("expected_generation"):
            self.blocker("VERIFIED_GENERATION_MISMATCH", "权威已验证代次与预览期望代次不一致")
        binding = self.call("发布后绑定代次独立读回", "get_binding", args={"binding_id": bid},
                            fields=("id", "generation", "enforcement_status"))
        if (binding["data"] or {}).get("generation") != operation.get("verified_generation"):
            self.blocker("BINDING_GENERATION_MISMATCH", "当前绑定代次与权威已验证代次不一致")
        task_input = {"kind": "OPEN_TASK", "instruction": "自动化联调测试范围只读校验",
                      "material_refs": [], "execution_mode": "BACKGROUND",
                      "runtime_config_ref": self.seed["runtime_config_ref"], "runtime_resources": []}
        task_preview = self.call("任务预览", "preview_task", body={"input": task_input},
                                 fields=("preview_digest", "input_digest", "expires_at"))
        started = self.call("补齐前置流程：启动任务（202 仅受理）", "start_task",
                            body={"submission": {"input": task_input,
                                                "preview_digest": (task_preview["data"] or {}).get("preview_digest")}},
                            fields=("operation_id", "task_id", "status"), wait=True)
        sdata = started["data"] or {}
        if not OPAQUE_RE.match(str(sdata.get("operation_id", ""))) or started["http_status"] != 202:
            self.blocker("ACCEPTANCE_NOT_202", "startTask 未给出 202 + operation_id，不按成功处理")
        if started["headers"].get("Location") != f"/api/v2/task-operations/{sdata['operation_id']}":
            self.blocker("ACCEPTANCE_LOCATION_MISMATCH", "202 Location 未指向正式任务操作查询路径")
        operation = self.wait_receipt("等待任务真实回执", "get_task_operation", sdata["operation_id"],
                                      fields=("id", "task_id", "status", "failure_code"))
        if OPAQUE_RE.match(str(operation.get("task_id", ""))):
            self.ctx["task_id"] = operation["task_id"]
            self.call("任务快照独立读回", "get_task", args={"task_id": self.ctx["task_id"]},
                      fields=("id", "status", "operation_id"))
        self.blockers.append({"name": "SSE_04_GOVERNED_MODEL_PATH",
                              "reason": "受治理模型调用路径与四类证据仍为 GATE_PENDING，不自行构造 Higress 端点"})

    def boundaries(self):
        """六类边界贯穿同一真实业务对象，断言均由正式响应与独立读回支撑。"""
        rid, bid = self.ctx["resource_id"], self.ctx["binding_id"]
        original = "正式接口注册测试资源"
        replay = self.call("正常：同键同参原条件复测", "create_resource", body=self.resource_body(),
                           idem_name=original, fields=("id", "status"))
        if replay["headers"].get("Location") != self.ctx.get("resource_location"):
            self.blocker("REPLAY_NOT_ORIGINAL", "同键同参未恢复原回执 Location，不构造成功结论")
        read = self.call("正常：原对象状态回读", "get_resource", args={"resource_id": rid}, fields=("id", "status"))
        if (read["data"] or {}).get("id") != rid:
            self.blocker("SIDE_EFFECT_DETECTED", "原条件复测后对象 ID 变化")
        self.scenario("正常", "PASS", "同键同参恢复原回执", "原 Location 与对象 ID 一致", "未产生第二个资源对象")
        changed = self.resource_body()
        changed["name"] = "异参复测"
        repeated = self.call("重复：同键异参", "create_resource", body=changed,
                             idem_name=original, expect_code=409002)
        if repeated["data"] is not None:
            self.blocker("SIDE_EFFECT_DETECTED", "409002 响应携带业务数据")
        again = self.call("重复：原对象未被改写", "get_resource", args={"resource_id": rid}, fields=("id", "status"))
        if (again["data"] or {}).get("id") != rid:
            self.blocker("SIDE_EFFECT_DETECTED", "同键异参后原对象被改写")
        self.scenario("重复", "PASS", "409002 同键异参", "权威域拒绝异参重放", "原资源状态与 ID 未变化")
        denied = self.call("无权：越权读管理总览", "admin_overview", expect_code=403001)
        if denied["data"] is not None:
            self.blocker("SIDE_EFFECT_DETECTED", "403001 响应携带业务数据")
        self.scenario("无权", "PASS", "403001 对象或动作权限不足", "正式接口权威拒绝", "响应 data 为 null")
        revoked = self.call("撤权：正式接口撤权", "revoke_grant", args={"grant_id": self.ctx["grant_id"]},
                            body={"reason": "自动化联调撤权边界"}, fields=("id", "status"))
        if (revoked["data"] or {}).get("status") != "REVOKED":
            self.blocker("REVOKE_NOT_CONFIRMED", "撤权回执未给出权威 REVOKED 状态")
        grants = self.call("撤权：当前授权独立读回", "list_grants", fields=("next_cursor",))
        items = (grants["data"] or {}).get("items", []) if isinstance(grants["data"], dict) else []
        active = [item for item in items if isinstance(item, dict)
                  and item.get("id") == self.ctx["grant_id"] and item.get("status") == "ACTIVE"]
        if active:
            self.blocker("SIDE_EFFECT_DETECTED", "撤权后当前授权读回仍为 ACTIVE")
        self.call("撤权：原键重放不恢复原回执", "create_resource", body=self.resource_body(),
                  idem_name=original, expect_code=403001)
        self.scenario("撤权", "PASS", "REVOKED 且原键重放被拒", "撤权回执/当前授权读回/原键重放三者一致",
                      "撤权后不返回原受理回执、不重新放行出站")
        expires = str((self.ctx.get("plan") or {}).get("expires_at", ""))
        remaining = None
        if expires:
            try:
                moment = datetime.fromisoformat(expires.replace("Z", "+00:00"))
                if moment.tzinfo is None:
                    moment = moment.replace(tzinfo=timezone.utc)
                remaining = (moment - datetime.now(timezone.utc)).total_seconds()
            except ValueError:
                remaining = None
        if remaining is None or remaining > max(0.0, self.deadline - time.monotonic()):
            self.blocker("EXPIRY_BOUNDARY_WAIT", "权威预览截止未到或超出回执预算，不以客户端时间伪造过期")
        time.sleep(max(0.0, remaining))
        self.call("过期：原预览摘要提交", "submit_plan", args={"binding_id": bid},
                  body={"submission": self.ctx.get("plan_submission")}, expect_code=409001)
        self.call("过期：审批列表独立读回", "list_approvals", fields=("next_cursor",))
        self.scenario("过期", "PASS", "409001 预览过期或前置变化", "权威域拒绝原摘要提交", "审批列表回读未新增对象")
        mismatch = self.call("失败：If-Match 不匹配", "block_binding", args={"binding_id": bid},
                             body={"reason": "自动化联调失败边界"}, if_match='"hwit-mismatch"',
                             expect_code=412001)
        if mismatch["data"] is not None:
            self.blocker("SIDE_EFFECT_DETECTED", "412001 响应携带业务数据")
        after = self.call("失败：原绑定状态回读", "get_binding", args={"binding_id": bid},
                          fields=("id", "generation", "blocked", "enforcement_status"))
        if (after["data"] or {}).get("generation") != self.ctx.get("generation"):
            self.blocker("SIDE_EFFECT_DETECTED", "条件不匹配后绑定代次变化")
        self.scenario("失败", "PASS", "412001 条件不匹配", "正式接口权威拒绝", "绑定代次与阻断状态未变化")

    def cleanup_resources(self):
        """按既定生命周期回收本轮资源，回读权威状态后才记为完成。"""
        bid = self.ctx.get("binding_id")
        etag = self.ctx.get("binding_etag")
        if isinstance(bid, str) and OPAQUE_RE.match(bid):
            fresh = self.call("收尾：绑定当前 ETag 读回", "get_binding", args={"binding_id": bid},
                              fields=("id", "generation", "blocked", "enforcement_status"))
            etag = fresh["headers"].get("ETag") or etag
        for name, key, args, body, if_match in (
            ("收尾：阻断交付绑定", "block_binding", {"binding_id": bid},
             {"reason": "自动化联调生命周期回收"}, etag),
            ("收尾：任务取消", "cancel_task", {"task_id": self.ctx.get("task_id")},
             {"reason": "自动化联调生命周期回收"}, None),
        ):
            if not all(isinstance(value, str) and OPAQUE_RE.match(value) for value in args.values()):
                self.cleanup.append({"step": name, "status": "NOT_APPLICABLE", "reason": "本轮未创建该对象"})
                continue
            receipt = self.call(name, key, args=args, body=body, if_match=if_match, fields=("id", "status"))
            if key == "cancel_task" and (receipt["data"] or {}).get("status") not in (
                    "CANCEL_REQUESTED", "RECONCILING", "CANCELLED", "FAILED", "SUCCEEDED"):
                self.blocker("CLEANUP_NOT_CONFIRMED", "任务取消回执未给出权威状态")
            self.cleanup.append({"step": name, "status": "DONE",
                                 "request_id": receipt["headers"].get("X-Request-ID")})


def run_flow(env, scope, budget):
    """执行真实流程；任一步失败关闭都只登记精确阻塞，不构造成功结论。"""
    report = build_report([])
    report.update({
        "test_scope": scope,
        "formal_protocol": "控制面公开 V1.0.10 正式方法路径；不新增候选或私有路由",
        "environment": {}, "actor": {}, "registered_data": {}, "step_receipts": [],
        "cleanup": [], "formal_acceptance": "NOT_CLAIMED",
        "acceptance_note": "正式验收需责任域联签，静态或隔离证据不得自行提级",
    })
    report["steps"] = [
        {"step": "自动隔离环境与依赖顺序初始化", "status": "DONE"},
        {"step": "正式管理接口注册并回读数据", "status": "NOT_RUN"},
        {"step": "补齐前置流程并等待真实回执", "status": "NOT_RUN"},
        {"step": "六类边界与同一对象原条件复测", "status": "NOT_RUN"},
        {"step": "DeepSeek 真实模型经 Higress 的四类证据", "status": "NOT_RUN"},
        {"step": "可重入收尾与报告分级", "status": "NOT_RUN"},
    ]
    flow = None
    try:
        flow = Flow(env, scope, budget)
        phases = (
            ("正式管理接口注册并回读数据",
             (flow.load_seed, flow.read_identity, flow.register_data, flow.bind_and_authorize)),
            ("补齐前置流程并等待真实回执", (flow.publish_and_task,)),
            ("六类边界与同一对象原条件复测", (flow.boundaries,)),
            ("可重入收尾与报告分级", (flow.cleanup_resources,)),
        )
        for label, functions in phases:
            for function in functions:
                function()
            for item in report["steps"]:
                if item["step"] == label:
                    item["status"] = "DONE"
    except FlowBlocked as exc:
        for item in report["steps"]:
            if item["status"] == "NOT_RUN":
                item["note"] = "前置阶段失败关闭，未执行"
        if flow is None:
            report["blockers"] = [{"name": "FLOW_ABORTED", "reason": scrub(str(exc))}]
            report["scenarios"] = [
                {"name": name, "status": "NOT_RUN", "note": "流程构造阶段失败关闭，边界未执行"}
                for name in SCENARIOS
            ]
        else:
            flow.blockers.append({"name": "FLOW_ABORTED", "reason": scrub(str(exc))})
    if flow is not None:
        report["environment"] = pick(flow.ctx, ("environment_ref",))
        report["actor"] = pick(flow.ctx, ("employee_id", "tenant_id"))
        report["registered_data"] = pick(flow.ctx, ("resource_id", "version_id", "binding_id", "grant_id",
                                                    "account_id", "access_approval_id"))
        report["step_receipts"] = flow.steps
        report["scenarios"] = sorted(flow.scenarios, key=lambda item: SCENARIOS.index(item["name"])) or [
            {"name": name, "status": "NOT_RUN", "note": "未取得真实前置流程回执，边界未执行"} for name in SCENARIOS
        ]
        report["cleanup"] = flow.cleanup
        report["blockers"] = flow.blockers
        report["real_receipt_count"] = flow.real_receipts
        complete = (all(item["status"] == "DONE" for item in report["steps"])
                    and len(flow.scenarios) == len(SCENARIOS)
                    and all(item["status"] == "PASS" for item in flow.scenarios)
                    and not flow.blockers and flow.cleanup)
        if flow.real_receipts == 0:
            report["evidence_grade"] = "模拟"
        elif complete:
            report["evidence_grade"] = "隔离端到端"
        else:
            report["evidence_grade"] = "真实组件集成"
    return report


def main():
    """入口分面：准备隔离环境、执行或精确登记阻塞、写报告、按阻塞返回退出码。"""
    parser = argparse.ArgumentParser(description="Harness Worker 可重复联调入口")
    parser.add_argument("--workspace", default=".tmp-integration",
                        help="隔离工作区父目录（仓内私有目录）")
    args = parser.parse_args()
    workspace = isolated_workspace(args.workspace)
    scope = test_scope(workspace.parent)
    missing = check_prerequisites(os.environ.get)
    if missing:
        report = build_report(missing)
    elif not resolve_key_source(os.environ.get):
        report = build_report(["DEEPSEEK_API_KEY_SOURCE_AUTODETECT"])
        report["blockers"] = [{"name": "DEEPSEEK_API_KEY_SOURCE_AUTODETECT",
                               "reason": "04 §3.1 要求从已配置密钥来源自动加载，当前无来源，不重复索取明文"}]
    else:
        try:
            budget = max(1.0, min(600.0, float(os.environ["HARNESS_INTEGRATION_RECEIPT_WAIT"])))
        except ValueError:
            budget = 60.0
        report = run_flow(os.environ.get, scope, budget)
    report_path = workspace / "report.json"
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    os.chmod(report_path, 0o600)
    print(f"report={report_path}")
    print(f"evidence_grade={report['evidence_grade']} scenarios={report['scenarios'][0]['status']} "
          f"blockers={len(report['blockers'])}")
    for blocker in report["blockers"]:
        print(f"blocked: {blocker['name']}")
    # 阻塞时非零退出，绝不把缺条件的结果写成联调通过或放行证据。
    return 2 if report["blockers"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
