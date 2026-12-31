package worker

// 本文件用表驱动 t.Run 核对 HWCD-06 的冻结版本与受管装配校验。
// 覆盖三个 SDK manifest 名称／版本漂移、非空或非私有 runtimeDir、patch 插件启用，
// 以及 SSE-04 与非流式网关适配器不得写成 P0-BG 放行组件。
// 候选默认关闭只通过 CandidateEnabled／CandidateRoutes 读取，不改写 gates.go 台账。
// 测试只使用仓内结构事实，不依赖外部 SDK、网络或真实联验回执。

import (
	"strings"
	"testing"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

func managedTestPatch() []ManagedPatchEntry {
	entries := make([]ManagedPatchEntry, 0, len(patchDefaultsDisabled)+1)
	for _, name := range patchDefaultsDisabled {
		entries = append(entries, ManagedPatchEntry{ID: name, Disabled: true})
	}
	return append(entries, ManagedPatchEntry{ID: patchToolRegistry})
}

func managedTestAssembly() ManagedAssembly {
	return ManagedAssembly{
		Manifests: [3]SDKManifest{
			{Name: frozenSDKManifestNames[0], Version: FrozenSDKVersion},
			{Name: frozenSDKManifestNames[1], Version: FrozenSDKVersion},
			{Name: frozenSDKManifestNames[2], Version: FrozenSDKVersion},
		},
		RuntimeDir: "/private/runtime", RuntimePrivate: true, RuntimeEmpty: true,
		Patch: managedTestPatch(),
	}
}

// assertStartupRejected 核对入口拒绝启动且带 500002 登记码与安全描述。
func assertStartupRejected(t *testing.T, err error) {
	t.Helper()
	assertRegisteredCode(t, err, specconst.CodeManagedConfigError)
	if specconst.StatusOf(specconst.CodeManagedConfigError) != 500 {
		t.Fatal("托管配置错误的状态等式不成立")
	}
}

// TestManagedAssemblyStartupChecks 核对版本／名称、runtimeDir 与 patch 的反例。
func TestManagedAssemblyStartupChecks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*ManagedAssembly)
		wantErr bool
	}{
		{"冻结装配", func(*ManagedAssembly) {}, false},
		{"client版本漂移", func(a *ManagedAssembly) { a.Manifests[0].Version = "0.3.0" }, true},
		{"dsh版本漂移", func(a *ManagedAssembly) { a.Manifests[1].Version = "latest" }, true},
		{"minimal版本漂移", func(a *ManagedAssembly) { a.Manifests[2].Version = "0.3.0-rc.5" }, true},
		{"client名称漂移", func(a *ManagedAssembly) { a.Manifests[0].Name = "@deepseek-ai/other" }, true},
		{"dsh名称漂移", func(a *ManagedAssembly) { a.Manifests[1].Name = "@deepseek-ai/other" }, true},
		{"minimal名称漂移", func(a *ManagedAssembly) { a.Manifests[2].Name = "@deepseek-ai/other" }, true},
		{"runtimeDir非空", func(a *ManagedAssembly) { a.RuntimeEmpty = false }, true},
		{"runtimeDir非私有", func(a *ManagedAssembly) { a.RuntimePrivate = false }, true},
		{"runtimeDir相对", func(a *ManagedAssembly) { a.RuntimeDir = "runtime" }, true},
		{"runtimeDir非规范", func(a *ManagedAssembly) { a.RuntimeDir = "/private/runtime/.." }, true},
		{"默认模型插件启用", func(a *ManagedAssembly) { a.Patch[0].Disabled = false }, true},
		{"认证插件启用", func(a *ManagedAssembly) { a.Patch[2].Disabled = false }, true},
		{"工具插件启用", func(a *ManagedAssembly) { a.Patch[5].Disabled = false }, true},
		{"重试插件启用", func(a *ManagedAssembly) { a.Patch[len(a.Patch)-2].Disabled = false }, true},
		{"禁用清单缺项", func(a *ManagedAssembly) { a.Patch = a.Patch[1:] }, true},
		{"插件重复", func(a *ManagedAssembly) {
			a.Patch = append(a.Patch, a.Patch[0])
		}, true},
		{"工具选集非空", func(a *ManagedAssembly) {
			a.Patch[len(a.Patch)-1].Allow = []string{"read"}
		}, true},
		{"工具选集禁用形状", func(a *ManagedAssembly) {
			a.Patch[len(a.Patch)-1].Disabled = true
		}, true},
		{"未登记插件", func(a *ManagedAssembly) {
			a.Patch = append(a.Patch, ManagedPatchEntry{ID: "unknown", Disabled: true})
		}, true},
		{"patch为空", func(a *ManagedAssembly) { a.Patch = nil }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assembly := managedTestAssembly()
			tc.mutate(&assembly)
			err := CheckManagedAssembly(assembly)
			if tc.wantErr {
				assertStartupRejected(t, err)
				return
			}
			if err != nil {
				t.Fatalf("冻结装配被拒绝：%v", err)
			}
		})
	}
}

// TestParseSDKManifestsStrict 核对三份 manifest 只接受 name／version 精确形状。
func TestParseSDKManifestsStrict(t *testing.T) {
	valid := func() [3][]byte {
		return [3][]byte{
			[]byte(`{"name":"` + frozenSDKManifestNames[0] + `","version":"` + FrozenSDKVersion + `"}`),
			[]byte(`{"name":"` + frozenSDKManifestNames[1] + `","version":"` + FrozenSDKVersion + `"}`),
			[]byte(`{"name":"` + frozenSDKManifestNames[2] + `","version":"` + FrozenSDKVersion + `"}`),
		}
	}
	for _, tc := range []struct {
		name    string
		mutate  func(*[3][]byte)
		wantErr bool
	}{
		{"三份冻结manifest", func(*[3][]byte) {}, false},
		{"额外字段", func(v *[3][]byte) { v[0] = []byte(`{"name":"a","version":"b","extra":1}`) }, true},
		{"重复键", func(v *[3][]byte) { v[1] = []byte(`{"name":"a","name":"b"}`) }, true},
		{"尾随数据", func(v *[3][]byte) { v[2] = []byte(`{"name":"a"} {"name":"b"}`) }, true},
		{"非JSON", func(v *[3][]byte) { v[0] = []byte(`not-json`) }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raws := valid()
			tc.mutate(&raws)
			manifests, err := ParseSDKManifests(raws)
			if tc.wantErr {
				assertStartupRejected(t, err)
				return
			}
			if err != nil || manifests[0].Version != FrozenSDKVersion ||
				manifests[2].Name != frozenSDKManifestNames[2] {
				t.Fatalf("冻结 manifest 解析不符：%v err=%v", manifests, err)
			}
			assembly := managedTestAssembly()
			assembly.Manifests = manifests
			if err := CheckManagedAssembly(assembly); err != nil {
				t.Fatalf("解析结果未通过启动校验：%v", err)
			}
		})
	}
}

// TestCandidateReleaseComponentsGated 核对候选默认关闭且试点不写成放行组件。
func TestCandidateReleaseComponentsGated(t *testing.T) {
	if CandidateEnabled(CandidateSSE04, true) || len(CandidateRoutes()) != 0 {
		t.Fatal("候选被提级或注册了候选路由")
	}
	for _, c := range Candidates() {
		if c.ID == CandidateSSE04 && (c.Status != GatePendingStatus || c.Enabled) {
			t.Fatal("SSE-04 台账状态被提级")
		}
	}
	for _, tc := range []struct {
		name       string
		components []string
		wantCode   int
	}{
		{"固定目标档", []string{TargetContractProfile}, 0},
		{"空放行清单", nil, 0},
		{"SSE六项协议", []string{"SSE_04"}, specconst.CodeForbidden},
		{"非流式适配器", []string{"model-gateway-adapter"}, specconst.CodeForbidden},
		{"两项混列", []string{"SSE_04", "model-gateway-adapter"}, specconst.CodeForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateReleaseComponents(tc.components)
			if tc.wantCode == 0 {
				if err != nil {
					t.Fatalf("固定目标档被拒绝：%v", err)
				}
				return
			}
			assertRegisteredCode(t, err, tc.wantCode)
			if strings.Contains(err.Error(), "latest") {
				t.Fatal("错误文本含浮动版本标签")
			}
		})
	}
}

// TestFrozenSDKVersionNoFloatingTags 核对冻结版本不接受 latest 或旧兼容形状。
func TestFrozenSDKVersionNoFloatingTags(t *testing.T) {
	if FrozenSDKVersion != "0.3.0-rc.4" {
		t.Fatalf("冻结版本漂移：%s", FrozenSDKVersion)
	}
	for _, version := range []string{"latest", "0.3.0", "0.3.0-rc.5", ""} {
		t.Run(version, func(t *testing.T) {
			assembly := managedTestAssembly()
			assembly.Manifests[1].Version = version
			assertStartupRejected(t, CheckManagedAssembly(assembly))
		})
	}
}
