#!/usr/bin/env python3
"""联调入口的隔离 Case（模拟级）：只验证控制逻辑，不作真实联验或验收证据。

本地用注入的响应替身核对失败关闭、202 受理不等于成功、边界错误码与脱敏，
不启动服务、不读取密钥、不写正式文档；结果等级固定视为「模拟」。
"""

import importlib.util
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SPEC = importlib.util.spec_from_file_location("integration_entry", Path(__file__).with_name("integration-entry.py"))
entry = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(entry)

TOKEN = "test-only-token-never-in-report"
HEADERS = {"Cache-Control": "no-store", "X-Request-ID": "req-sim"}


def response(status=200, code=0, data=None, headers=None, violations=None):
    return {"http_status": status, "code": code, "message": "模拟响应", "data": data,
            "headers": dict(HEADERS, **(headers or {})), "violations": violations or []}


class FakeClient:
    """只在内存里回放响应，验证入口控制逻辑，不冒充权威回执。"""

    def __init__(self, responses, origin=None, token=None, timeout=None):
        self.responses = list(responses)
        self.calls = []

    def call(self, method, path, body=None, idem=None, if_match=None):
        self.calls.append({"method": method, "path": path, "idem": idem, "if_match": if_match})
        if not self.responses:
            return response(status=None, code=None, violations=["DEPENDENCY_UNAVAILABLE"])
        return self.responses.pop(0)


def make_flow(client, budget=2.0):
    env = {"HARNESS_INTEGRATION_COORDINATION_ORIGIN": "https://example.invalid",
           "HARNESS_INTEGRATION_REGISTRATION_TOKEN": TOKEN}
    flow = entry.Flow(env.get, "harness-it-test", budget)
    flow.client = client
    return flow


CHAIN_DIGEST = "sha256:" + "a" * 64
CHAIN_SEED = {"content_ref": {"id": "ref1", "version_id": "v1", "digest": CHAIN_DIGEST},
              "logical_model_id": "model_it", "quota_policy_ref": "quota_it", "lane_key": "lane_it",
              "unit": "TOKEN", "absolute_limit": "100", "expires_at": "2030-01-01T00:00:00Z",
              "period_start": "2026-01-01T00:00:00Z", "period_end": "2027-01-01T00:00:00Z",
              "runtime_config_ref": {"id": "cfg1", "version_id": "v1", "digest": CHAIN_DIGEST}}


class ChainFake:
    """整链模拟替身：只用于核对入口断言是否由响应支撑，不冒充权威事实。"""

    def __init__(self, origin=None, token=None, timeout=None):
        self.revoked = False
        self.submits = 0

    def call(self, method, path, body=None, idem=None, if_match=None):
        body = body or {}
        ok = lambda data=None, headers=None: response(200, 0, data, headers)
        made = lambda data, headers=None: response(201, 0, data, headers)
        if path == "/api/v2/environment":
            return ok({"environment_ref": "env_it", "issuer": "https://issuer.invalid"})
        if path == "/api/v2/me":
            return ok({"employee_id": "emp_it", "tenant_id": "tenant_it", "environment_ref": "env_it"})
        if path == "/api/v2/resources":
            if method == "GET":
                return ok({"items": []})
            if body.get("name") == "异参复测":
                return response(409, 409002)
            if self.revoked:
                return response(403, 403001)
            return made({"id": "res_001", "status": "REGISTERED"}, {"Location": "/api/v2/resources/res_001"})
        if path == "/api/v2/resources/res_001":
            return ok({"id": "res_001", "status": "REGISTERED"})
        if path == "/api/v2/resources/res_001/versions":
            return ok({"items": [{"id": "ver_001"}]})
        if path == "/api/v2/resources/res_001/versions/ver_001":
            return ok({"id": "ver_001", "state": "SEALED"}, {"ETag": '"etag_ver"'})
        if path == "/api/v2/delivery-bindings":
            return made({"id": "bind_001", "generation": 1})
        if path == "/api/v2/delivery-bindings/bind_001":
            return ok({"id": "bind_001", "generation": 1}, {"ETag": '"etag_bind"'})
        if path == "/api/v2/access-requests":
            return made({"id": "appr_acc_001", "status": "PENDING", "object_version": "v1",
                         "input_digest": CHAIN_DIGEST})
        if path.startswith("/api/v2/approvals/") and path.endswith("/decisions"):
            return ok({"id": path.split("/")[3], "status": "APPROVED"})
        if path.startswith("/api/v2/approvals/"):
            return ok({"id": path.split("/")[3], "status": "PENDING", "object_version": "v1",
                       "input_digest": CHAIN_DIGEST}, {"ETag": '"etag_appr"'})
        if path == "/api/v2/access-requests/appr_acc_001/fulfillments":
            return ok({"id": "grant_001", "approval_id": "appr_acc_001", "status": "ACTIVE"})
        if path == "/api/v2/grants":
            return ok({"items": []})
        if path == "/api/v2/approvals":
            return ok({"items": []})
        if path == "/api/v2/quota-accounts":
            return ok({"items": [{"id": "account_001"}]})
        if path == "/api/v2/quota-accounts/account_001/balance":
            return ok({"account_id": "account_001", "config_revision": "cfg1"})
        if path == "/api/v2/quota-change-requests":
            return made({"id": "appr_quota_001", "status": "PENDING", "input_digest": CHAIN_DIGEST})
        if path == "/api/v2/quota-change-requests/appr_quota_001/fulfillments":
            return ok({"account_id": "account_001", "config_revision": "cfg2"})
        if path.endswith("/plans/preview"):
            return ok({"input_digest": CHAIN_DIGEST, "expected_generation": 1,
                       "preview_digest": CHAIN_DIGEST, "expires_at": "2020-01-01T00:00:00Z"})
        if path.endswith("/submissions") and path.startswith("/api/v2/delivery-bindings/"):
            self.submits += 1
            if self.submits > 1:
                return response(409, 409001)
            return made({"id": "appr_plan_001", "status": "PENDING", "object_version": "v1",
                         "input_digest": CHAIN_DIGEST})
        if path.endswith("/operations") and path.startswith("/api/v2/delivery-bindings/"):
            return response(202, 0, {"operation_id": "op_pub_001", "status": "QUEUED"},
                            {"Location": "/api/v2/operations/op_pub_001"})
        if path == "/api/v2/operations/op_pub_001":
            return ok({"id": "op_pub_001", "status": "SUCCEEDED", "consumption_ref": "consume_001",
                       "verified_generation": 1, "receipts": [{"status": "APPLIED"}]})
        if path == "/api/v2/task-drafts/preview":
            return ok({"preview_digest": CHAIN_DIGEST, "input_digest": CHAIN_DIGEST})
        if path == "/api/v2/tasks":
            return response(202, 0, {"operation_id": "op_task_001", "task_id": "task_001", "status": "QUEUED"},
                            {"Location": "/api/v2/task-operations/op_task_001"})
        if path == "/api/v2/task-operations/op_task_001":
            return ok({"id": "op_task_001", "task_id": "task_001", "status": "SUCCEEDED"})
        if path == "/api/v2/tasks/task_001":
            return ok({"id": "task_001", "status": "SUCCEEDED"})
        if path == "/api/v2/admin/overview":
            return response(403, 403001)
        if path == "/api/v2/grants/grant_001/revocations":
            self.revoked = True
            return ok({"id": "grant_001", "status": "REVOKED"})
        if path.endswith("/blocks"):
            return response(412, 412001) if if_match == '"hwit-mismatch"' else ok({"id": "bind_001"})
        if path.endswith("/cancellations"):
            return ok({"id": "task_001", "status": "CANCEL_REQUESTED"})
        return response(404, 404001)


class EntryCase(unittest.TestCase):
    def test_missing_prerequisites_are_simulation(self):
        missing = [name for name, _ in entry.PREREQUISITES]
        report = entry.build_report(missing)
        self.assertEqual(report["evidence_grade"], "模拟")
        self.assertEqual(report["grade_order"], list(entry.GRADES))
        self.assertEqual([item["status"] for item in report["scenarios"]], ["NOT_RUN"] * 6)
        self.assertEqual([b["name"] for b in report["blockers"]], missing)
        self.assertNotIn(TOKEN, json.dumps(report, ensure_ascii=False))

    def test_scrub_and_path_guards(self):
        self.assertNotIn("sk-abcdefgh1234", entry.scrub("Bearer sk-abcdefgh1234 失败"))
        with self.assertRaises(entry.FlowBlocked):
            entry.build_path("get_resource", resource_id="../escape")

    def test_idempotency_key_is_stable_and_compliant(self):
        flow = make_flow(FakeClient([]))
        first, second = flow.idem("step"), flow.idem("step")
        self.assertEqual(first, second)
        self.assertTrue(entry.IDEMPOTENCY_RE.match(first))
        self.assertNotEqual(first, flow.idem("other"))
        client = FakeClient([response(), response()])
        flow.client = client
        flow.call("首次", "create_resource", body={"kind": "MODEL"})
        flow.call("复测", "create_resource", body={"kind": "MODEL"}, idem_name="首次")
        self.assertEqual(client.calls[0]["idem"], client.calls[1]["idem"])
        self.assertTrue(entry.IDEMPOTENCY_RE.match(client.calls[0]["idem"]))

    def test_protocol_violation_fails_closed(self):
        client = FakeClient([response(violations=["MISSING_NO_STORE"])])
        flow = make_flow(client)
        with self.assertRaises(entry.FlowBlocked):
            flow.call("环境与身份读回", "environment")
        self.assertEqual(flow.steps[-1]["status"], "BLOCKED")
        self.assertEqual(flow.blockers[0]["name"], "PROTOCOL_VIOLATION")

    def test_202_waits_for_authority_receipt(self):
        client = FakeClient([
            response(status=200, data={"status": "QUEUED", "id": "op_001"}),
            response(status=200, data={"status": "SUCCEEDED", "id": "op_001",
                                       "consumption_ref": "consume_001", "verified_generation": 1}),
        ])
        flow = make_flow(client)
        data = flow.wait_receipt("等待发布真实回执", "get_operation", "op_001",
                                 fields=("status", "consumption_ref"), require=("consumption_ref",))
        self.assertEqual(data["status"], "SUCCEEDED")
        self.assertEqual(len(client.calls), 2)

    def test_incomplete_or_pending_receipt_blocks(self):
        cases = (
            ([response(status=200, data={"status": "SUCCEEDED"})], "RECEIPT_INCOMPLETE"),
            ([response(status=200, data={"status": "UNKNOWN"})], "RECEIPT_UNKNOWN"),
            ([response(status=200, data={"status": "FAILED"})], "AUTHORITY_FAILED"),
        )
        for responses, name in cases:
            flow = make_flow(FakeClient(responses))
            with self.assertRaises(entry.FlowBlocked):
                flow.wait_receipt("等待真实回执", "get_operation", "op_001",
                                  fields=("status",), require=("consumption_ref",))
            self.assertEqual(flow.blockers[0]["name"], name)

    def test_boundary_codes_and_mismatch(self):
        for code in (409002, 403001, 412001, 409001, 503002):
            flow = make_flow(FakeClient([response(status=code // 1000, code=code, data=None)]))
            flow.call("边界", "admin_overview", expect_code=code)
            self.assertEqual(flow.steps[-1]["status"], "DONE")
        flow = make_flow(FakeClient([response(status=403, code=403001)]))
        with self.assertRaises(entry.FlowBlocked):
            flow.call("边界错配", "admin_overview", expect_code=409002)
        self.assertEqual(flow.blockers[0]["name"], "FORMAL_REJECTION")

    def test_run_flow_never_self_promotes(self):
        env = {name: "https://example.invalid" for name, _ in entry.PREREQUISITES}
        env.update({"DEEPSEEK_API_KEY": TOKEN, "HARNESS_INTEGRATION_RECEIPT_WAIT": "1",
                    "HARNESS_INTEGRATION_REGISTRATION_INPUT": "/nonexistent/seed.json"})
        with mock.patch.object(entry, "FormalClient",
                               lambda origin, token, timeout: FakeClient([response(status=None, code=None,
                                                                                  violations=["DEPENDENCY_UNAVAILABLE"])])):
            report = entry.run_flow(env.get, "harness-it-test", 1.0)
        self.assertEqual(report["evidence_grade"], "模拟")
        self.assertEqual(report["formal_acceptance"], "NOT_CLAIMED")
        self.assertTrue(report["blockers"])
        self.assertNotIn(TOKEN, json.dumps(report, ensure_ascii=False))
        self.assertEqual(report["grade_order"], list(entry.GRADES))


    def test_construction_abort_never_marks_scenarios_ready(self):
        def broken(origin, token, timeout):
            raise entry.FlowBlocked("正式源站必须是无内嵌凭据的 HTTPS 地址")

        env = {name: "http://insecure.invalid" for name, _ in entry.PREREQUISITES}
        with mock.patch.object(entry, "FormalClient", broken):
            report = entry.run_flow(env.get, "harness-it-abort", 1.0)
        self.assertEqual([s["status"] for s in report["scenarios"]], ["NOT_RUN"] * 6)
        self.assertEqual([b["name"] for b in report["blockers"]], ["FLOW_ABORTED"])
        self.assertEqual(report["evidence_grade"], "模拟")

    def test_key_source_is_detected_without_plaintext(self):
        self.assertIsNone(entry.resolve_key_source({}.get))
        self.assertTrue(entry.resolve_key_source({"DEEPSEEK_API_KEY": TOKEN}.get))
        with tempfile.TemporaryDirectory() as folder:
            private = Path(folder) / "key-source"
            private.write_text("# 已配置来源\n", encoding="utf-8")
            os.chmod(private, 0o600)
            self.assertTrue(entry.resolve_key_source({"HARNESS_INTEGRATION_MODEL_KEY_SOURCE": str(private)}.get))
            self.assertTrue(entry.resolve_key_source({"DEEPSEEK_API_KEY_FILE": str(private)}.get))
            os.chmod(private, 0o644)
            self.assertIsNone(entry.resolve_key_source({"DEEPSEEK_API_KEY_FILE": str(private)}.get))
        self.assertEqual(entry.resolve_key_source({"HARNESS_INTEGRATION_MODEL_KEY_SOURCE": "ALT_KEY",
                                                   "ALT_KEY": TOKEN}.get),
                         "已配置密钥来源：环境变量（按名读取）")

    def test_full_chain_cases_are_response_backed(self):
        env = {name: "https://example.invalid" for name, _ in entry.PREREQUISITES}
        env["HARNESS_INTEGRATION_RECEIPT_WAIT"] = "5"
        with mock.patch.object(entry, "FormalClient", ChainFake), \
                mock.patch.object(entry.Flow, "load_seed",
                                  lambda self: setattr(self, "seed", CHAIN_SEED)):
            report = entry.run_flow(env.get, "harness-it-chain", 5.0)
        self.assertEqual([s["name"] for s in report["scenarios"]], list(entry.SCENARIOS))
        self.assertTrue(all(s["status"] == "PASS" for s in report["scenarios"]))
        self.assertEqual(report["evidence_grade"], "真实组件集成")
        self.assertEqual(report["formal_acceptance"], "NOT_CLAIMED")
        self.assertEqual([b["name"] for b in report["blockers"]], ["SSE_04_GOVERNED_MODEL_PATH"])
        names = {item["step"] for item in report["step_receipts"]}
        for name in ("正常：同键同参原条件复测", "撤权：原键重放不恢复原回执", "过期：原预览摘要提交",
                     "过期：审批列表独立读回", "收尾：绑定当前 ETag 读回"):
            self.assertIn(name, names)
        self.assertTrue(all(item["status"] == "DONE" for item in report["cleanup"]))
        self.assertNotIn(TOKEN, json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    unittest.main(verbosity=2)
