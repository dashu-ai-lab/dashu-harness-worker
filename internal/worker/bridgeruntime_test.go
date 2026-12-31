package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

type fixtureMaterializer struct{}

func (fixtureMaterializer) Materialize(context.Context, Execution) (RunStartParams, error) {
	return RunStartParams{
		SystemInstruction: "platform",
		UserInstruction:   "review this document",
		Materials:         []json.RawMessage{},
		Skills:            []json.RawMessage{},
		MCPTools:          []json.RawMessage{},
		BuiltinToolKeys:   []string{},
		WorkspaceHandle:   "scratch",
		Provider:          "deepseek-official",
		Model:             "deepseek-v4-flash",
	}, nil
}

func fixtureBridgeProfile() BridgeProfile {
	return BridgeProfile{
		ContractProfile:   TargetContractProfile,
		RuntimeProfileRef: Ref{ID: "runtime", Version: "v1", Digest: "sha256:" + strings.Repeat("a", 64)},
		ProtocolVersion:   1,
		SDKVersion:        "0.3.0-rc.4",
		RuntimeVersion:    "0.3.0-rc.4",
		Capabilities:      append([]string(nil), bridgeRequiredCapabilities[:]...),
	}
}

func fixtureBridge(t *testing.T, mode string, envExtra map[string]string) *BridgeRuntime {
	t.Helper()
	env := map[string]string{
		"WORKER_TEST_BRIDGE_FIXTURE": "1",
		"WORKER_TEST_BRIDGE_MODE":    mode,
		"GORACE":                     "atexit_sleep_ms=0",
	}
	for k, v := range envExtra {
		env[k] = v
	}
	profile := fixtureBridgeProfile()
	raw, err := json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	env["WORKER_TEST_BRIDGE_PROFILE"] = string(raw)
	// 部署预检只读核验锁定入口文件；夹具子进程由测试二进制本身充当。
	script := filepath.Join(t.TempDir(), "bridge.mjs")
	if err := os.WriteFile(script, nil, 0600); err != nil {
		t.Fatal(err)
	}
	return &BridgeRuntime{
		NodeBin:      os.Args[0],
		BridgeScript: script,
		Profile:      profile,
		Env:          env,
		Materializer: fixtureMaterializer{},
	}
}

func fixtureExecution() Execution {
	claim := Claim{Task: "t", Attempt: "a", ID: "c", Epoch: 1, Delegation: "delegation", Expires: time.Now().Add(time.Minute).UTC()}
	configRef := Ref{ID: "config", Version: "v2"}
	modelRef := Ref{ID: "model", Version: "v1", Digest: "sha256:" + strings.Repeat("c", 64)}
	base := Ref{ID: "base", Version: "v1", Digest: "sha256:" + strings.Repeat("b", 64)}
	profile := fixtureBridgeProfile().RuntimeProfileRef
	prompt := Ref{ID: "prompt", Version: "v1", Digest: "sha256:" + strings.Repeat("d", 64)}
	e := Execution{
		Scope: Scope{Tenant: "tenant", Environment: "env", Lane: "lane", Worker: "worker"},
		Binding: ExecutionBinding{Claim: claim, Mode: "BACKGROUND", Worker: "worker", Config: configRef,
			Tenant: "tenant", Environment: "env", Lane: "lane", Employee: "employee"},
		Job: Pull{Claim: &claim, Config: &configRef, Input: &Input{Kind: "OPEN_TASK", Mode: "BACKGROUND", Base: base,
			Instruction: "review this document", Materials: []Ref{}, Resources: []Selection{}}},
		Config: ExecutionConfig{
			Ref: configRef, Base: base, Model: modelRef, LogicalModel: "deepseek-v4-flash", Engine: "HARNESS", Mode: "BACKGROUND",
			Environment: "env", Lane: "lane", BindingGeneration: "generation", PreviewExpires: claim.Expires,
			Resources: []Selection{}, Dependencies: []Ref{}, Fences: []BindingFence{{Resource: modelRef, Binding: "model-binding", Generation: 1}},
			HarnessPlan: &HarnessPlan{
				SchemaVersion: 1, RuntimeProfile: profile, PlatformPrompt: prompt,
				TemplateVars: map[string]any{}, BuiltinTools: []string{},
				ArtifactFences: []BindingFence{
					{Resource: profile, Binding: "profile-binding", Generation: 1},
					{Resource: prompt, Binding: "prompt-binding", Generation: 1},
				},
			},
		},
	}
	fixtureBridgeDigest(&e)
	return e
}

func fixtureBridgeDigest(e *Execution) {
	e.Config.Ref.Digest = ""
	raw, err := json.Marshal(struct {
		Domain  string
		Scope   [4]string
		Profile ExecutionConfig
	}{"harness-plan-config-v2", [4]string{e.Scope.Tenant, e.Scope.Environment, e.Binding.Employee, e.Scope.Lane}, e.Config})
	if err != nil {
		panic(err)
	}
	digest := sha256.Sum256(raw)
	e.Config.Ref.Digest = "sha256:" + hex.EncodeToString(digest[:])
	e.Binding.Config = e.Config.Ref
	*e.Job.Config = e.Config.Ref
}

func TestMain(m *testing.M) {
	if os.Getenv("WORKER_TEST_BRIDGE_FIXTURE") == "1" {
		runBridgeFixture()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// bridgeChildFixture 只是离线单向帧发生器，不实现任何请求/应答状态机。
type bridgeChildFixture struct {
	mode   string
	runKey map[string]any
}

func fixtureBridgeWrite(v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	if _, err := os.Stdout.Write(append(raw, '\n')); err != nil {
		panic(err)
	}
}

func fixtureBridgeMark(name, data string) {
	if dir := os.Getenv("WORKER_TEST_BRIDGE_MARKERS"); dir != "" {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			panic(err)
		}
	}
}

func (f *bridgeChildFixture) event(sequence int64, kind, summary string) map[string]any {
	return map[string]any{"schema_version": 1, "frame_type": "EVENT", "run_key": f.runKey,
		"sequence": sequence, "kind": kind, "summary": summary}
}

func (f *bridgeChildFixture) terminal(state string) map[string]any {
	ref := func(id string) Ref { return Ref{ID: id, Version: "v1", Digest: "sha256:" + strings.Repeat("a", 64)} }
	artifacts := []Ref{}
	if state == "COMPLETED" {
		artifacts = []Ref{ref("artifact")}
	}
	var reason any
	switch state {
	case "FAILED":
		reason = "RUNTIME_FAILED"
	case "STOPPED":
		reason = "STOP_REQUESTED"
	case "UNKNOWN":
		reason = "OUTCOME_UNKNOWN"
	}
	return map[string]any{"schema_version": 1, "frame_type": "RESULT", "run_key": f.runKey,
		"state": state, "artifact_refs": artifacts, "evidence_refs": []string{"evidence"}, "reason": reason}
}

func (f *bridgeChildFixture) otherRunKey() map[string]any {
	return map[string]any{"task_id": "t", "attempt_id": "old", "claim_id": "c", "epoch": 1}
}

// 一次性读取执行描述，输入关闭界定结束；随后只向外写 EVENT/RESULT 帧。
func runBridgeFixture() {
	f := bridgeChildFixture{mode: os.Getenv("WORKER_TEST_BRIDGE_MODE")}
	// 记录可信运行时发出的停止信号，用于断言违规帧触发统一停止。
	if dir := os.Getenv("WORKER_TEST_BRIDGE_MARKERS"); dir != "" {
		stops := make(chan os.Signal, 1)
		signal.Notify(stops, syscall.SIGTERM)
		go func() {
			<-stops
			if err := os.WriteFile(filepath.Join(dir, "stopped"), []byte("1"), 0600); err == nil {
				os.Exit(0)
			}
		}()
	}
	if f.mode == "write-blocked" {
		// 保持 stdin 打开但从不消费描述，使宿主侧写入受有界窗口约束。
		time.Sleep(30 * time.Second)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, bridgeMaxFrame+2))
	if err != nil {
		panic(err)
	}
	var desc map[string]any
	if err := json.Unmarshal(raw, &desc); err != nil {
		panic(err)
	}
	f.runKey = desc["run_key"].(map[string]any)
	fixtureBridgeMark("started", "1")
	f.output()
	fixtureBridgeMark("finished", "1")
}

// 违规帧之后保持进程存活，便于宿主证明自己确实执行了可信停止而非等待 EOF。
func (f *bridgeChildFixture) violations() {
	switch f.mode {
	case "violation-sequence-jump":
		fixtureBridgeWrite(f.event(3, "READY", "Execution prepared"))
	case "violation-sequence-back":
		fixtureBridgeWrite(f.event(1, "READY", "Execution prepared"))
		fixtureBridgeWrite(f.event(1, "PROGRESS", "Execution in progress"))
	case "violation-fence":
		ready := f.event(1, "READY", "Execution prepared")
		ready["run_key"] = f.otherRunKey()
		fixtureBridgeWrite(ready)
	case "violation-oversized":
		_, _ = os.Stdout.WriteString(strings.Repeat("x", bridgeMaxFrame+1) + "\n")
	case "violation-summary":
		fixtureBridgeWrite(f.event(1, "READY", strings.Repeat("x", bridgeMaxSummary+1)))
	case "violation-duplicate-result":
		fixtureBridgeWrite(f.event(1, "READY", "Execution prepared"))
		fixtureBridgeWrite(f.terminal("COMPLETED"))
		fixtureBridgeWrite(f.terminal("COMPLETED"))
	case "violation-version":
		ready := f.event(1, "READY", "Execution prepared")
		ready["schema_version"] = 2
		fixtureBridgeWrite(ready)
	}
	time.Sleep(30 * time.Second)
}

func (f *bridgeChildFixture) output() {
	ready := f.event(1, "READY", "Execution prepared")
	term := f.terminal("COMPLETED")
	frames := []any{ready, term}
	if strings.HasPrefix(f.mode, "violation-") {
		f.violations()
		return
	}
	switch f.mode {
	case "complete":
	case "slow":
		fixtureBridgeWrite(ready)
		time.Sleep(bridgeStopWindow + 200*time.Millisecond)
		fixtureBridgeWrite(term)
		return
	case "stop-slow":
		fixtureBridgeWrite(ready)
		time.Sleep(30 * time.Second)
		return
	case "failed":
		frames = []any{f.terminal("FAILED")}
	case "unknown", "unsolicited-stop":
		state := "UNKNOWN"
		if f.mode == "unsolicited-stop" {
			state = "STOPPED"
		}
		frames = []any{f.terminal(state)}
	case "no-ready":
		frames = []any{term}
	case "bad-event":
		ready["sequence"] = 3
	case "bad-summary":
		ready["summary"] = "raw runtime body"
	case "bad-event-key":
		ready["run_key"] = f.otherRunKey()
	case "bad-frame-type":
		ready["frame_type"] = "TRACE"
	case "bad-version":
		ready["schema_version"] = 2
	case "wrong-key", "duplicate-key", "fractional-epoch":
		frames = []any{term}
		term["run_key"] = f.otherRunKey()
	case "missing-key":
		frames = []any{term}
		delete(term, "run_key")
	case "missing-evidence":
		frames = []any{term}
		delete(term, "evidence_refs")
	case "empty-evidence":
		frames = []any{term}
		term["evidence_refs"] = []string{}
	case "bad-evidence":
		frames = []any{term}
		term["evidence_refs"] = []Ref{{ID: "evidence", Version: "v1", Digest: "bad"}}
	case "no-artifact", "unconfirmed", "mixed-frame", "wrong-frame-version", "duplicate-result":
		frames = []any{term}
		if f.mode == "no-artifact" {
			term["artifact_refs"] = []Ref{}
		}
		if f.mode == "unconfirmed" {
			term["reason"] = "OUTCOME_UNKNOWN"
		}
		if f.mode == "mixed-frame" {
			term["kind"] = "READY"
		}
		if f.mode == "wrong-frame-version" {
			term["schema_version"] = 2
		}
		if f.mode == "duplicate-result" {
			frames = append(frames, f.terminal("COMPLETED"))
		}
	case "failed-bad-refs":
		frames = []any{f.terminal("FAILED")}
		frames[0].(map[string]any)["artifact_refs"] = nil
	case "bad-frame":
		// 无换行超长帧：读取线程必须立即拒绝，不缓冲到 EOF。
		_, _ = os.Stdout.WriteString(strings.Repeat("x", bridgeMaxFrame+1))
		return
	case "truncated":
		raw, _ := json.Marshal(term)
		_, _ = os.Stdout.Write(raw)
		return
	case "rpc-frame":
		// 握手形状反例：不接受任何请求/应答帧，也不再出现请求方法。
		fixtureBridgeWrite(map[string]any{"jsonrpc": "2.0", "id": "hello", "result": map[string]any{}})
		return
	case "duplicate-key-in-frame":
		raw, _ := json.Marshal(term)
		_, _ = os.Stdout.WriteString(`{"schema_version":1,"frame_type":"RESULT","frame_type":"EVENT",` +
			strings.TrimPrefix(string(raw), "{") + "\n")
		return
	case "fractional-epoch-in-frame":
		raw, _ := json.Marshal(term)
		_, _ = os.Stdout.WriteString(strings.Replace(string(raw), `"epoch":1`, `"epoch":1.00000000000000001`, 1) + "\n")
		return
	case "stdout-close-hang":
		_ = os.Stdout.Close()
		time.Sleep(30 * time.Second)
		return
	}
	for _, frame := range frames {
		fixtureBridgeWrite(frame)
	}
}

type recordingEmitter struct {
	events []Event
}

func (e *recordingEmitter) Emit(_ context.Context, ev Event) error {
	e.events = append(e.events, ev)
	return nil
}

func TestBridgeRuntimeCheckAndProfile(t *testing.T) {
	rt := fixtureBridge(t, "complete", nil)
	if err := rt.Check(t.Context()); err != nil {
		t.Fatalf("deployment preflight refused locked profile: %v", err)
	}
	if !rt.SupportsHarnessPlan(fixtureBridgeProfile().RuntimeProfileRef, 1) {
		t.Fatal("SupportsHarnessPlan refused matching profile")
	}
	if rt.SupportsHarnessPlan(Ref{}, 2) {
		t.Fatal("SupportsHarnessPlan accepted wrong version")
	}
	for _, tc := range []struct {
		name   string
		mutate func(*BridgeRuntime)
	}{
		{"wrong sdk version", func(r *BridgeRuntime) { r.Profile.SDKVersion = "0.3.0-rc.5" }},
		{"wrong runtime version", func(r *BridgeRuntime) { r.Profile.RuntimeVersion = "0.3.0-rc.5" }},
		{"missing node", func(r *BridgeRuntime) { r.NodeBin = "/missing/node" }},
		{"missing entry", func(r *BridgeRuntime) { r.BridgeScript = "/missing/bridge.mjs" }},
		{"missing materializer", func(r *BridgeRuntime) { r.Materializer = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := fixtureBridge(t, "complete", nil)
			tc.mutate(bad)
			if err := bad.Check(t.Context()); err == nil {
				t.Fatal("deployment preflight accepted an unlocked entry")
			}
		})
	}
}

// 实际跨进程执行 Go → Node bridge → 锁版 SDK；只使用离线测试模型和模拟权威回执。
// SDK/Runtime 能力由入口的部署预检核验，宿主 Check 只读核对锁定装配。
func TestBridgeRuntimeRealSDKOffline(t *testing.T) {
	node, sdk := os.Getenv("HARNESS_PROBE_NODE"), os.Getenv("HARNESS_PROBE_SDK_ROOT")
	if node == "" || sdk == "" {
		t.Skip("set HARNESS_PROBE_NODE and HARNESS_PROBE_SDK_ROOT for the real SDK probe")
	}
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "attempts")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	bridgePath, err := filepath.Abs("../../bridge.mjs")
	if err != nil {
		t.Fatal(err)
	}
	capture := filepath.Join(dir, "model.jsonl")
	adapterConfig, err := json.Marshal(map[string]any{
		"sdkRoot": sdk, "capturePath": capture, "mode": "success", "sensitiveKeys": []string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	portsPath := filepath.Join(dir, "ports.mjs")
	ports := `const ref = id => ({id, version_id:'v1', digest:'sha256:'+'a'.repeat(64)});
export const ports = {
  check: async () => true,
  prepare: async () => ({ model: 'fake-model', adapterConfig: ` + string(adapterConfig) + ` }),
  closeAdmission: async () => true,
  finalize: async (_, x) => {
    if (x.state !== 'COMPLETED' || x.response !== 'offline probe complete') throw Error('unconfirmed');
    return {state: x.state, artifact_refs: [ref('artifact')], evidence_refs: [ref('evidence')], reason: null};
  }
};`
	if err := os.WriteFile(portsPath, []byte(ports), 0600); err != nil {
		t.Fatal(err)
	}
	profile := fixtureBridgeProfile()
	config, err := json.Marshal(struct {
		BridgeProfile
		SDKRoot     string `json:"sdk_root"`
		RuntimeRoot string `json:"runtime_root"`
		AdapterPath string `json:"adapter_path"`
		PortsModule string `json:"ports_module"`
	}{profile, sdk, root, filepath.Join(filepath.Dir(bridgePath), "sdk-probe-adapter.mjs"), portsPath})
	if err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "driver.json")
	if err := os.WriteFile(configPath, config, 0600); err != nil {
		t.Fatal(err)
	}
	rt := &BridgeRuntime{NodeBin: node, BridgeScript: bridgePath, Profile: profile, Workspace: root,
		Env: map[string]string{"HARNESS_WORKER_DRIVER_CONFIG": configPath}, Materializer: fixtureMaterializer{}}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	if err := rt.Check(ctx); err != nil {
		t.Fatalf("deployment assembly preflight: %v", err)
	}
	emit := &recordingEmitter{}
	result, err := rt.RunWithEvents(ctx, fixtureExecution(), emit)
	if err != nil || result.Outcome != "SUCCEEDED" || len(result.Artifacts) != 1 || len(emit.events) != 2 {
		t.Fatalf("offline bridge result=%+v events=%d error=%v", result, len(emit.events), err)
	}
	if data, err := os.ReadFile(capture); err != nil || !strings.Contains(string(data), "review this document") {
		t.Fatal("real SDK did not deliver the original user message to the offline adapter")
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatal("attempt workspace was not reclaimed")
	}
}

// 脱敏摘要只有领域登记一份；原文、追踪字段与截断文本都不能进入输出或结构化日志。
func TestSanctionedEventSummaries(t *testing.T) {
	sensitive := []string{
		"Trusted platform system instruction", "tool/result raw body", "internal reasoning chain",
		"DEEPSEEK_API_KEY=secret-value", "traceparent: 00-0123456789abcdef",
		"vendor raw response", "READY: Execution prepared…",
	}
	for kind, text := range eventSummaries {
		if !safeProgressSummary(kind + ": " + text) {
			t.Fatalf("登记摘要未通过统一判定: %s", kind)
		}
	}
	for _, text := range sensitive {
		if safeProgressSummary(text) {
			t.Fatalf("敏感原文被当作脱敏摘要: %s", text)
		}
		if _, ok := eventSummary(text); ok {
			t.Fatalf("未知类别生成了摘要: %s", text)
		}
	}
	keyValue := map[string]any{"task_id": "t", "attempt_id": "a", "claim_id": "c", "epoch": 1}
	want := map[string]any{"task_id": "t", "attempt_id": "a", "claim_id": "c", "epoch": int64(1)}
	for _, text := range sensitive {
		frame := map[string]any{"schema_version": 1, "frame_type": "EVENT", "run_key": keyValue,
			"sequence": 1, "kind": "READY", "summary": text}
		raw, err := json.Marshal(frame)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := bridgeDecode(raw)
		if err != nil {
			continue // 超限或形状不合法已在单帧解码阶段被拒绝。
		}
		sequence, ready := int64(0), false
		if _, err := validateBridgeEvent(decoded, want, &sequence, &ready); err == nil {
			t.Fatalf("敏感摘要被放行: %s", text)
		}
	}
}

// 单帧解码按输出 Schema 的 oneOf 两分支与 4 条 if/then 逐项核对。
func TestBridgeFrameOneOfAndStateReason(t *testing.T) {
	keyValue := map[string]any{"task_id": "t", "attempt_id": "a", "claim_id": "c", "epoch": 1}
	term := func(state string, reason any) map[string]any {
		return map[string]any{"schema_version": 1, "frame_type": "RESULT", "run_key": keyValue,
			"state": state, "artifact_refs": []any{}, "evidence_refs": []string{"evidence"}, "reason": reason}
	}
	for _, tc := range []struct {
		name  string
		frame map[string]any
		ok    bool
	}{
		{"completed with null", term("COMPLETED", nil), true},
		{"failed prepare", term("FAILED", "PREPARE_FAILED"), true},
		{"failed runtime", term("FAILED", "RUNTIME_FAILED"), true},
		{"stopped", term("STOPPED", "STOP_REQUESTED"), true},
		{"unknown", term("UNKNOWN", "OUTCOME_UNKNOWN"), true},
		{"unknown with failure reason", term("UNKNOWN", "PREPARE_FAILED"), false},
		{"completed with reason", term("COMPLETED", "RUNTIME_FAILED"), false},
		{"stopped with mismatched reason", term("STOPPED", "RUNTIME_FAILED"), false},
		{"failed with null", term("FAILED", nil), false},
		{"event with result fields", map[string]any{"schema_version": 1, "frame_type": "EVENT",
			"run_key": keyValue, "sequence": 1, "kind": "READY", "summary": "Execution prepared", "reason": nil}, false},
		{"rpc-shaped frame", map[string]any{"jsonrpc": "2.0", "id": "run", "result": term("COMPLETED", nil)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.frame)
			if err != nil {
				t.Fatal(err)
			}
			_, err = bridgeDecode(raw)
			if (err == nil) != tc.ok {
				t.Fatalf("frame decode err=%v wantOK=%v", err, tc.ok)
			}
		})
	}
}

func TestBridgeRuntimeRunAndEvents(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mode      string
		wantOK    bool
		wantEvent bool
	}{
		{"complete with events", "complete", true, true},
		{"explicit failed with evidence", "failed", true, false},
		{"unknown does not become terminal", "unknown", false, false},
		{"handshake-shaped frame refused", "rpc-frame", false, false},
		{"completed without READY", "no-ready", false, false},
		{"bad event sequence fails closed", "bad-event", false, false},
		{"raw event summary fails closed", "bad-summary", false, false},
		{"wrong event key", "bad-event-key", false, false},
		{"unknown frame type", "bad-frame-type", false, false},
		{"unknown frame version", "bad-version", false, false},
		{"oversized frame without newline", "bad-frame", false, false},
		{"truncated frame", "truncated", false, false},
		{"wrong terminal key", "wrong-key", false, false},
		{"missing terminal key", "missing-key", false, false},
		{"missing evidence", "missing-evidence", false, false},
		{"empty evidence", "empty-evidence", false, false},
		{"invalid evidence", "bad-evidence", false, false},
		{"success without artifact", "no-artifact", false, false},
		{"failed with invalid refs", "failed-bad-refs", false, false},
		{"state and reason mismatch", "unconfirmed", false, false},
		{"unsolicited stop", "unsolicited-stop", false, false},
		{"wrong frame version", "wrong-frame-version", false, false},
		{"duplicate result frame", "duplicate-result", false, false},
		{"mixed frame fields", "mixed-frame", false, false},
		{"duplicate JSON key", "duplicate-key-in-frame", false, false},
		{"fractional epoch rounding", "fractional-epoch-in-frame", false, false},
		{"stdout closed but process still running", "stdout-close-hang", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := fixtureBridge(t, tc.mode, nil)
			emitter := &recordingEmitter{}
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			result, err := rt.RunWithEvents(ctx, fixtureExecution(), emitter)
			if (err == nil) != tc.wantOK {
				t.Fatalf("Run err=%v wantOK=%v", err, tc.wantOK)
			}
			if tc.wantOK && !result.valid() {
				t.Fatalf("invalid terminal result: %+v", result)
			}
			// 按原因链选码：无额外上游原因的内部异常仍取登记码 500001，反例覆盖不变。
			if tc.mode == "failed" && (result.Epoch != 1 || result.Outcome != "FAILED" ||
				result.Failure == nil || *result.Failure != int64(BridgeFailureCode(nil))) {
				t.Fatalf("应分别上报首纪元及按原因链选取的平台失败码，实际 %+v", result)
			}
			if tc.mode == "stdout-close-hang" || tc.mode == "bad-frame" {
				if ctx.Err() != nil {
					t.Fatal("IO failure only returned when outer deadline elapsed")
				}
			}
			if (len(emitter.events) > 0) != tc.wantEvent {
				t.Fatalf("events=%d wantEvent=%v", len(emitter.events), tc.wantEvent)
			}
			if tc.wantEvent {
				if emitter.events[0].Sequence != 2 || emitter.events[0].Type != "PROGRESS" ||
					emitter.events[0].Epoch != 1 || emitter.events[0].ID == "" {
					t.Fatalf("unexpected progress event: %+v", emitter.events[0])
				}
			}
		})
	}
}

// 违规帧必须阻断新出站并统一停止：表驱动断言返回状态、事件副作用与停止信号。
func TestBridgeRuntimeFrameViolationsStopOutbound(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, mode string
		wantEvents int
	}{
		{"序号跳变", "violation-sequence-jump", 0},
		{"序号回退", "violation-sequence-back", 1},
		{"围栏不一致", "violation-fence", 0},
		{"单帧超过 256 KiB", "violation-oversized", 0},
		{"摘要超过 512 字符", "violation-summary", 0},
		{"重复最终结果", "violation-duplicate-result", 1},
		{"异常版本", "violation-version", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			rt := fixtureBridge(t, tc.mode, map[string]string{"WORKER_TEST_BRIDGE_MARKERS": dir})
			emitter := &recordingEmitter{}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			started := time.Now()
			result, err := rt.RunWithEvents(ctx, fixtureExecution(), emitter)
			if err == nil || result.Outcome != "" {
				t.Fatalf("违规帧被当作终态: result=%+v err=%v", result, err)
			}
			if len(emitter.events) != tc.wantEvents {
				t.Fatalf("违规后仍有新出站: events=%d want=%d", len(emitter.events), tc.wantEvents)
			}
			for _, ev := range emitter.events {
				if !safeProgressSummary(ev.Summary) || len([]rune(ev.Summary)) > bridgeMaxSummary {
					t.Fatalf("出现截断或降级摘要: %+v", ev)
				}
			}
			if elapsed := time.Since(started); elapsed > bridgeIOWindow {
				t.Fatalf("违规未及时触发统一停止: %v", elapsed)
			}
			if _, err := os.Stat(filepath.Join(dir, "stopped")); err != nil {
				t.Fatalf("可信运行时未发出停止信号: %v", err)
			}
			if _, err := os.Stat(filepath.Join(dir, "finished")); !os.IsNotExist(err) {
				t.Fatal("入口不应自报完成或停止")
			}
			if ctx.Err() != nil {
				t.Fatal("拒绝只能来自帧校验，不得依赖外层超时")
			}
		})
	}
}

func TestBridgeRuntimeNormalRunExceedsStopWindow(t *testing.T) {
	t.Parallel()
	rt := fixtureBridge(t, "slow", nil)
	ctx, stop := context.WithTimeout(t.Context(), bridgeStopWindow+5*time.Second)
	defer stop()
	started := time.Now()
	result, err := rt.Run(ctx, fixtureExecution())
	if err != nil || result.Outcome != "SUCCEEDED" || time.Since(started) <= bridgeStopWindow {
		t.Fatalf("normal run was truncated: result=%+v err=%v elapsed=%v", result, err, time.Since(started))
	}
}

// 停止由宿主上下文触发的可信运行时 Stop/Reclaim 完成，不发取消请求、不等入口自报。
func TestBridgeRuntimeStopIsRuntimeReclaim(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"worker shutdown", context.Canceled},
		{"user stop", errStopRequested},
		{"lease lost", ErrHeld},
		{"deadline", context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			rt := fixtureBridge(t, "stop-slow", map[string]string{"WORKER_TEST_BRIDGE_MARKERS": dir})
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			done := make(chan struct {
				result Result
				err    error
			}, 1)
			go func() {
				res, err := rt.Run(ctx, fixtureExecution())
				done <- struct {
					result Result
					err    error
				}{res, err}
			}()
			// 以子进程消费一次性描述作为同步点，而不是固定等待。
			tick := time.NewTicker(5 * time.Millisecond)
			defer tick.Stop()
			startDeadline := time.NewTimer(5 * time.Second)
			defer startDeadline.Stop()
			for {
				if _, err := os.Stat(filepath.Join(dir, "started")); err == nil {
					break
				}
				select {
				case out := <-done:
					t.Fatalf("run returned before start: %+v", out)
				case <-startDeadline.C:
					t.Fatal("child did not consume the description")
				case <-tick.C:
				}
			}
			started := time.Now()
			cancel(tc.cause)
			select {
			case out := <-done:
				if out.err == nil || out.result.Outcome != "" {
					t.Fatalf("unknown stop became terminal: %+v err=%v", out.result, out.err)
				}
				if time.Since(started) > bridgeIOWindow {
					t.Fatal("stop waited for an entry self-report instead of runtime reclaim")
				}
			case <-time.After(bridgeIOWindow + 2*time.Second):
				t.Fatal("stop or process cleanup was not bounded")
			}
			if _, err := os.Stat(filepath.Join(dir, "cancelled")); !os.IsNotExist(err) {
				t.Fatal("host must not send a cancel request to the entry")
			}
		})
	}
}

type largeBridgeMaterializer struct{ fixtureMaterializer }

func (m largeBridgeMaterializer) Materialize(ctx context.Context, e Execution) (RunStartParams, error) {
	p, err := m.fixtureMaterializer.Materialize(ctx, e)
	p.SystemInstruction = strings.Repeat("\x01", 32*1024) // JSON escaping exceeds the OS pipe capacity.
	return p, err
}

func TestBridgeRuntimeBlockedWriteIsBounded(t *testing.T) {
	t.Parallel()
	rt := fixtureBridge(t, "write-blocked", nil)
	rt.Materializer = largeBridgeMaterializer{}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	started := time.Now()
	result, err := rt.Run(ctx, fixtureExecution())
	if err == nil || result.Outcome != "" || time.Since(started) < bridgeIOWindow-100*time.Millisecond || time.Since(started) > bridgeIOWindow+2*time.Second {
		t.Fatalf("blocked description write was not bounded: result=%+v err=%v elapsed=%v", result, err, time.Since(started))
	}
}

// 版本漂移、旧契约档与浮动标签都在启动前失败关闭，不回落旧兼容形状。
func TestBridgeRuntimeRejectsVersionDrift(t *testing.T) {
	for _, tc := range []struct {
		name        string
		wantCheckOK bool
		mutate      func(*BridgeRuntime, *Execution)
	}{
		{"old config version", true, func(_ *BridgeRuntime, e *Execution) {
			e.Config.Ref.Version = "v1"
			fixtureBridgeDigest(e)
		}},
		{"plan schema drift", true, func(_ *BridgeRuntime, e *Execution) {
			e.Config.HarnessPlan.SchemaVersion = 2
			fixtureBridgeDigest(e)
		}},
		{"legacy contract profile", false, func(r *BridgeRuntime, _ *Execution) { r.Profile.ContractProfile = "PILOT" }},
		{"floating sdk version", false, func(r *BridgeRuntime, _ *Execution) { r.Profile.SDKVersion = "latest" }},
		{"drifted runtime version", false, func(r *BridgeRuntime, _ *Execution) { r.Profile.RuntimeVersion = "0.3.0-rc.5" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			rt := fixtureBridge(t, "complete", map[string]string{"WORKER_TEST_BRIDGE_MARKERS": dir})
			e := fixtureExecution()
			tc.mutate(rt, &e)
			if (rt.Check(t.Context()) == nil) != tc.wantCheckOK {
				t.Fatal("frozen-version preflight did not match the drift location")
			}
			result, err := rt.Run(t.Context(), e)
			if err == nil || result.Outcome != "" {
				t.Fatalf("drifted run was not refused: %+v err=%v", result, err)
			}
			if _, err := os.Stat(filepath.Join(dir, "started")); !os.IsNotExist(err) {
				t.Fatal("drifted run started a sandbox entry")
			}
		})
	}
}

func TestBridgeRuntimeRejectsInvalidV2BeforeStart(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*Execution)
	}{
		{"nil plan", func(e *Execution) { e.Config.HarnessPlan = nil }},
		{"tampered digest", func(e *Execution) { e.Config.LogicalModel = "other" }},
		{"invalid fence", func(e *Execution) { e.Config.Fences = nil; fixtureBridgeDigest(e) }},
		{"model overlap", func(e *Execution) {
			e.Config.Model = e.Config.HarnessPlan.RuntimeProfile
			e.Config.Fences[0].Resource = e.Config.Model
			fixtureBridgeDigest(e)
		}},
		{"wrong claim", func(e *Execution) { e.Binding.Claim.Epoch++ }},
		{"unimplemented authorized material", func(e *Execution) { e.Job.Input.Materials = []Ref{e.Config.Base} }},
		{"unimplemented authorized skill", func(e *Execution) {
			skill := Selection{Kind: "SKILL", Ref: e.Config.Base, Tools: []string{}}
			e.Job.Input.Resources = []Selection{skill}
			e.Config.Resources = []Selection{skill}
			e.Config.Fences = append(e.Config.Fences, BindingFence{Resource: skill.Ref, Binding: "skill-binding", Generation: 1})
			fixtureBridgeDigest(e)
		}},
		{"unimplemented authorized dependency", func(e *Execution) {
			e.Config.Dependencies = []Ref{e.Config.Base}
			e.Config.Fences = append(e.Config.Fences, BindingFence{Resource: e.Config.Base, Binding: "dep-binding", Generation: 1})
			fixtureBridgeDigest(e)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := fixtureExecution()
			tc.mutate(&e)
			rt := fixtureBridge(t, "complete", nil)
			if _, err := rt.Run(t.Context(), e); !errors.Is(err, ErrInvalid) {
				t.Fatalf("invalid v2 configuration accepted: %v", err)
			}
		})
	}
}

type modifiedBridgeMaterializer struct{ mutate func(*RunStartParams) }

func (m modifiedBridgeMaterializer) Materialize(ctx context.Context, e Execution) (RunStartParams, error) {
	p, err := (fixtureMaterializer{}).Materialize(ctx, e)
	m.mutate(&p)
	return p, err
}

func TestBridgeRuntimeRejectsMaterializerInjection(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*RunStartParams)
	}{
		{"user instruction", func(p *RunStartParams) { p.UserInstruction = "other instruction" }},
		{"model", func(p *RunStartParams) { p.Model = "another-model" }},
		{"material", func(p *RunStartParams) { p.Materials = []json.RawMessage{json.RawMessage(`{}`)} }},
		{"skill", func(p *RunStartParams) { p.Skills = []json.RawMessage{json.RawMessage(`{}`)} }},
		{"MCP", func(p *RunStartParams) { p.MCPTools = []json.RawMessage{json.RawMessage(`{}`)} }},
		{"builtin", func(p *RunStartParams) { p.BuiltinToolKeys = []string{"shell"} }},
		{"role", func(p *RunStartParams) { role := json.RawMessage(`{}`); p.AgentRole = &role }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := fixtureBridge(t, "complete", nil)
			rt.Materializer = modifiedBridgeMaterializer{tc.mutate}
			if _, err := rt.Run(t.Context(), fixtureExecution()); !errors.Is(err, ErrInvalid) {
				t.Fatalf("injected start parameters accepted: %v", err)
			}
		})
	}
}

func TestBridgeRuntimeEnterpriseRoleBinding(t *testing.T) {
	e := fixtureExecution()
	template := e.Config.Base
	plan := e.Config.HarnessPlan
	plan.EnterpriseTemplate = &template
	plan.ArtifactFences = append(plan.ArtifactFences, BindingFence{Resource: template, Binding: "role-binding", Generation: 1})
	fixtureBridgeDigest(&e)
	for _, tc := range []struct {
		name string
		ref  *Ref
		ok   bool
	}{
		{"matching role", &template, true},
		{"wrong role", &e.Config.Model, false},
		{"missing role", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := fixtureBridge(t, "complete", nil)
			rt.Materializer = modifiedBridgeMaterializer{func(p *RunStartParams) {
				if tc.ref != nil {
					raw, err := json.Marshal(map[string]any{"template_ref": *tc.ref, "rendered_instruction": "enterprise role"})
					if err != nil {
						t.Fatal(err)
					}
					role := json.RawMessage(raw)
					p.AgentRole = &role
				}
			}}
			result, err := rt.Run(t.Context(), e)
			if (err == nil) != tc.ok || (tc.ok && result.Outcome != "SUCCEEDED") {
				t.Fatalf("role binding result=%+v err=%v wantOK=%v", result, err, tc.ok)
			}
		})
	}
}

// 桥接失败不再固定 500001：按帧原因与上游诊断组成的原因链选已登记码。
func TestBridgeResultFailureCodeFollowsCauseChain(t *testing.T) {
	frameKey := map[string]any{"task_id": "t", "attempt_id": "a", "claim_id": "c",
		"epoch": json.Number("1")}
	key := map[string]any{"task_id": "t", "attempt_id": "a", "claim_id": "c", "epoch": int64(1)}
	frame := func() map[string]any {
		return map[string]any{"run_key": frameKey, "state": "FAILED", "reason": "RUNTIME_FAILED",
			"artifact_refs": []any{}, "evidence_refs": []any{"evidence"}}
	}
	for _, tc := range []struct {
		name  string
		cause error
		want  int64
	}{
		{"明确内部异常", nil, specconst.CodeInternalError},
		{"确认授权依赖不可用", specconst.Fail(specconst.CodeAuthorizationDown, "",
			context.Canceled), specconst.CodeAuthorizationDown},
		{"确定权限拒绝", specconst.Fail(specconst.CodeForbidden, "",
			context.Canceled), specconst.CodeForbidden},
		{"超时未决不扩写 504001", specconst.Fail(specconst.CodeUpstreamTimeout, "",
			context.DeadlineExceeded), specconst.CodeInternalError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := bridgeResult(frame(), key, true, tc.cause)
			if err != nil || !result.valid() || result.Outcome != "FAILED" ||
				result.Failure == nil || *result.Failure != tc.want {
				t.Fatalf("failure code did not follow cause chain: %+v err=%v", result, err)
			}
			code, message, ok := specconst.CodeOf(BridgeFault(tc.cause))
			if !ok || int64(code) != tc.want || message == "" ||
				!errors.Is(BridgeFault(tc.cause), tc.cause) && tc.cause != nil {
				t.Fatalf("桥接错误缺少描述或原因链：code=%d message=%q", code, message)
			}
		})
	}
}
