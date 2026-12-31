package worker

// 本文件用表驱动 t.Run 核对 HWCD-05 的调用关联、成果绑定与计量边界。
// 覆盖缺响应头、不发送 gateway_receipt_ref、资源统计不产生计量或额度扣减。
// 同时核对结构化日志 request_id／trace_id／invocation_id 三项诊断字段职责。
// 测试只使用仓内窄端口与内存事实，不依赖外部 SDK、网络或真实联验回执。

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

func invocationTestHeader(values ...string) http.Header {
	h := http.Header{}
	for _, v := range values {
		h.Add(InvocationIDHeader, v)
	}
	return h
}

// TestInvocationIDOnlyFromTrustedHeader 核对 invocation_id 只取可信成功响应头。
func TestInvocationIDOnlyFromTrustedHeader(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fact    InvocationFact
		want    string
		wantErr bool
	}{
		{"可信唯一响应头", InvocationFact{Trusted: true,
			Header: invocationTestHeader("invocation-001")}, "invocation-001", false},
		{"缺响应头", InvocationFact{Trusted: true, Header: http.Header{}}, "", true},
		{"网关事实未确认", InvocationFact{Header: invocationTestHeader("invocation-001")}, "", true},
		{"响应头为空", InvocationFact{Trusted: true}, "", true},
		{"重复响应头", InvocationFact{Trusted: true,
			Header: invocationTestHeader("invocation-001", "invocation-002")}, "", true},
		{"非法标识", InvocationFact{Trusted: true,
			Header: invocationTestHeader("invocation 001")}, "", true},
		{"响应头过长", InvocationFact{Trusted: true,
			Header: invocationTestHeader(strings.Repeat("a", 129))}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := InvocationIDFromGateway(tc.fact)
			if got != tc.want {
				t.Fatalf("缺头或事实未确认仍构造了 invocation_id：%q", got)
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("调用关联判定不符：err=%v", err)
			}
			if err != nil {
				assertRegisteredCode(t, err, specconst.CodeMissingParameter)
				return
			}
			binding := ArtifactWriteBinding{InvocationID: got,
				ModelRef: Ref{ID: "model", Version: "v1", Digest: "sha256:" + strings.Repeat("a", 64)}}
			fields, err := binding.Fields()
			if err != nil || fields["invocation_id"] != tc.want {
				t.Fatalf("成果写入绑定未沿用可信关联：fields=%v err=%v", fields, err)
			}
		})
	}
}

// TestGatewayReceiptRefNeverSent 核对 Worker 不发送 gateway_receipt_ref、不宣称发送事实。
func TestGatewayReceiptRefNeverSent(t *testing.T) {
	fact := InvocationFact{Trusted: true, Header: invocationTestHeader("invocation-001")}
	missing := InvocationFact{Trusted: true, Header: http.Header{}}
	for _, tc := range []struct {
		name    string
		fact    InvocationFact
		wantErr bool
	}{
		{"有可信关联", fact, false},
		{"缺可信关联", missing, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value, err := InvocationIDFromGateway(tc.fact)
			binding := ArtifactWriteBinding{InvocationID: value,
				ModelRef: Ref{ID: "model", Version: "v1", Digest: "sha256:" + strings.Repeat("a", 64)}}
			fields, err := binding.Fields()
			if tc.wantErr {
				if err == nil || fields != nil {
					t.Fatal("缺调用关联仍构造了成果写入绑定")
				}
				assertRegisteredCode(t, err, specconst.CodeMissingParameter)
			} else if err != nil || len(fields) != 2 {
				t.Fatalf("成果写入绑定形状漂移：fields=%v err=%v", fields, err)
			}
			for key := range fields {
				if key == GatewayReceiptRefField || strings.Contains(key, "receipt") ||
					strings.Contains(key, "sent") || strings.Contains(key, "quota") {
					t.Fatalf("成果绑定出现越权字段：%s", key)
				}
			}
			// 诊断字段序列化同样不得出现网关回执或发送事实字段。
			diagnostics, err := NewDiagnosticFields("request-001", "trace-001", tc.fact)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(diagnostics)
			if err != nil {
				t.Fatal(err)
			}
			var decoded map[string]any
			if err := json.Unmarshal(raw, &decoded); err != nil || len(decoded) != 3 {
				t.Fatalf("诊断字段形状漂移：%s", raw)
			}
			for key := range decoded {
				if key == GatewayReceiptRefField || strings.Contains(key, "receipt") ||
					strings.Contains(key, "fact") {
					t.Fatalf("诊断字段出现发送事实声明：%s", key)
				}
			}
		})
	}
}

// usageSinkSpy 记录计量与额度调用次数，不产生任何外部上报。
type usageSinkSpy struct{ reports, deductions int }

func (s *usageSinkSpy) ReportMetering(CapacityEvidence) error {
	s.reports++
	return nil
}

func (s *usageSinkSpy) DeductQuota(CapacityEvidence) error {
	s.deductions++
	return nil
}

// TestResourceStatisticsNoMetering 核对 CPU／内存／执行位只作隔离与容量证据。
func TestResourceStatisticsNoMetering(t *testing.T) {
	spy := &usageSinkSpy{}
	for _, tc := range []struct {
		name    string
		usage   ResourceStatistics
		wantErr bool
	}{
		{"正常运行统计", ResourceStatistics{CPU: 100, Memory: 2048, ExecutionSlots: 1}, false},
		{"零值容量证据", ResourceStatistics{}, false},
		{"负值非法统计", ResourceStatistics{CPU: -1, Memory: 2048, ExecutionSlots: 1}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evidence, err := tc.usage.Isolate()
			if tc.wantErr {
				assertRegisteredCode(t, err, specconst.CodeInvalidParameter)
				return
			}
			want := CapacityEvidence{CPUNanos: tc.usage.CPU, MemoryBytes: tc.usage.Memory,
				ExecutionSlots: tc.usage.ExecutionSlots}
			if err != nil || evidence != want {
				t.Fatalf("容量证据投影不符：evidence=%+v err=%v", evidence, err)
			}
			// 容量证据的字段集合不含 Token、额度、账本或计量字段。
			typ := reflect.TypeOf(evidence)
			for i := 0; i < typ.NumField(); i++ {
				name := strings.ToLower(typ.Field(i).Name)
				if strings.Contains(name, "token") || strings.Contains(name, "quota") ||
					strings.Contains(name, "billing") || strings.Contains(name, "metering") {
					t.Fatalf("容量证据出现计量字段：%s", name)
				}
			}
			// 资源统计不被派发到计量或额度窄端口。
			err = DispatchUsage(tc.usage, spy)
			assertRegisteredCode(t, err, specconst.CodeForbidden)
			if spy.reports != 0 || spy.deductions != 0 {
				t.Fatalf("产生计量上报或额度扣减：reports=%d deductions=%d",
					spy.reports, spy.deductions)
			}
		})
	}
}

// TestDiagnosticFieldsResponsibilities 核对三项诊断字段各自独立。
func TestDiagnosticFieldsResponsibilities(t *testing.T) {
	fact := InvocationFact{Trusted: true, Header: invocationTestHeader("invocation-001")}
	for _, tc := range []struct {
		name, reqID, traceID, wantInvocation string
		fact                                 InvocationFact
		wantErr                              bool
	}{
		{"可信关联", "request-001", "trace-001", "invocation-001", fact, false},
		{"缺关联不改职责", "request-001", "trace-001", "",
			InvocationFact{Trusted: true, Header: http.Header{}}, false},
		{"空链路标识", "request-001", "", "invocation-001", fact, false},
		{"缺请求关联", "", "trace-001", "", fact, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields, err := NewDiagnosticFields(tc.reqID, tc.traceID, tc.fact)
			if tc.wantErr {
				assertRegisteredCode(t, err, specconst.CodeMissingParameter)
				return
			}
			if err != nil || fields.RequestID != tc.reqID || fields.TraceID != tc.traceID ||
				fields.InvocationID != tc.wantInvocation {
				t.Fatalf("诊断字段职责被改写：fields=%+v err=%v", fields, err)
			}
			if fields.InvocationID == fields.RequestID && fields.InvocationID != "" {
				t.Fatal("请求关联标识被冒充为调用关联")
			}
		})
	}
}
