package worker

// 输入 Schema V1 的 13 个权威夹具表驱动验证，兼查重复键、尾随对象与字节上界。
// 夹具只用于结构校验，摘要为占位值，不用于实际运行。

import (
	"bytes"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
)

const inputFixturePath = "../../../dashu-document/03-接口协议/02-服务 API 分册/harness-worker-input-v1.fixtures.json"

type inputPatch struct {
	Op    string          `json:"op"`
	Path  string          `json:"path"`
	Value json.RawMessage `json:"value"`
}

type inputFixtureCase struct {
	Name    string       `json:"name"`
	Profile string       `json:"profile"`
	Valid   bool         `json:"valid"`
	Patch   []inputPatch `json:"patch"`
}

type inputFixtures struct {
	Base  map[string]any     `json:"base"`
	Cases []inputFixtureCase `json:"cases"`
}

func loadInputFixtures(t *testing.T) inputFixtures {
	t.Helper()
	raw, err := os.ReadFile(inputFixturePath)
	if err != nil {
		t.Fatal(err)
	}
	var v inputFixtures
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.Cases) != 13 {
		t.Fatalf("夹具数量变化：%d", len(v.Cases))
	}
	return v
}

// applyInputPatch 实现夹具使用的 RFC 6902 add/replace/remove 与 JSON Pointer 子集。
func applyInputPatch(v any, segs []string, op string, value any) (any, error) {
	if len(segs) == 0 {
		return value, nil
	}
	switch cur := v.(type) {
	case map[string]any:
		if len(segs) == 1 {
			if op == "remove" {
				delete(cur, segs[0])
			} else {
				cur[segs[0]] = value
			}
			return cur, nil
		}
		child, ok := cur[segs[0]]
		if !ok {
			return nil, ErrInvalid
		}
		next, err := applyInputPatch(child, segs[1:], op, value)
		if err == nil {
			cur[segs[0]] = next
		}
		return cur, err
	case []any:
		idx, err := strconv.Atoi(segs[0])
		if err != nil || idx < 0 || idx > len(cur) {
			return nil, ErrInvalid
		}
		if len(segs) == 1 {
			if op == "remove" && idx < len(cur) {
				return append(cur[:idx], cur[idx+1:]...), nil
			}
			if op == "add" && idx <= len(cur) {
				return append(cur[:idx], append([]any{value}, cur[idx:]...)...), nil
			}
			if op == "replace" && idx < len(cur) {
				cur[idx] = value
				return cur, nil
			}
			return nil, ErrInvalid
		}
		if idx == len(cur) {
			return nil, ErrInvalid
		}
		next, err := applyInputPatch(cur[idx], segs[1:], op, value)
		if err == nil {
			cur[idx] = next
		}
		return cur, err
	}
	return nil, ErrInvalid
}

func patchedDescription(t *testing.T, base map[string]any, patch []inputPatch) []byte {
	t.Helper()
	cloned, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	var v any
	if err := json.Unmarshal(cloned, &v); err != nil {
		t.Fatal(err)
	}
	for _, op := range patch {
		var value any
		if len(op.Value) > 0 {
			d := json.NewDecoder(bytes.NewReader(op.Value))
			d.UseNumber()
			if err := d.Decode(&value); err != nil {
				t.Fatal(err)
			}
		}
		segs := strings.Split(strings.TrimPrefix(op.Path, "/"), "/")
		v, err = applyInputPatch(v, segs, op.Op, value)
		if err != nil {
			t.Fatalf("夹具 patch 应用失败：%s %s", op.Op, op.Path)
		}
	}
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestInputSchemaFixtures(t *testing.T) {
	fixtures := loadInputFixtures(t)
	valid, invalid := 0, 0
	for _, tc := range fixtures.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			raw := patchedDescription(t, fixtures.Base, tc.Patch)
			err := validateInputDescription(raw, tc.Profile == "P0")
			if tc.Valid != (err == nil) {
				t.Fatalf("夹具 %s（%s）判定为 %v，期望 valid=%t", tc.Name, tc.Profile, err, tc.Valid)
			}
		})
		if tc.Valid {
			valid++
		} else {
			invalid++
		}
	}
	if valid != 3 || invalid != 10 {
		t.Fatalf("夹具构成变化：正例 %d 反例 %d", valid, invalid)
	}
}

// 严格解码还须拒绝重复键、尾随第二对象、非整数纪元与超限字节。
func TestInputDescriptionStrictness(t *testing.T) {
	base := patchedDescription(t, loadInputFixtures(t).Base, nil)
	text := string(base)
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"重复键", []byte(strings.Replace(text, `"schema_version":1`,
			`"schema_version":1,"schema_version":1`, 1))},
		{"尾随第二对象", []byte(text + " " + text)},
		{"非整数纪元", []byte(strings.Replace(text, `"epoch":1`, `"epoch":1.5`, 1))},
		{"超限字节", bytes.Repeat([]byte("x"), maxInputDescriptionBytes+1)},
		{"未知字段", []byte(strings.Replace(text, "{", `{"token":"dummy",`, 1))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateInputDescription(tc.raw, false); err != ErrInvalid {
				t.Fatalf("严格校验未拒绝 %s：%v", tc.name, err)
			}
		})
	}
}

// 宿主构造的启动描述必须正好是 13 字段的 P0 描述，越权字段与纪元漂移被拒绝。
func TestHostStartDescriptionMatchesSchema(t *testing.T) {
	e := fixtureExecution()
	fixtureBridgeDigest(&e)
	params, err := fixtureMaterializer{}.Materialize(t.Context(), e)
	if err != nil {
		t.Fatal(err)
	}
	start := buildStartParams(e, params)
	raw, err := json.Marshal(start)
	if err != nil || validateInputDescription(raw, true) != nil {
		t.Fatalf("宿主描述未按输入 Schema 构造：%v", err)
	}
	for _, tc := range []struct {
		name   string
		change func(map[string]any)
	}{
		{"缺 schema_version", func(v map[string]any) { delete(v, "schema_version") }},
		{"明文凭据字段", func(v map[string]any) { v["token"] = "dummy" }},
		{"纪元越界", func(v map[string]any) {
			v["run_key"].(map[string]any)["epoch"] = maxEpoch + 1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var v map[string]any
			if err := json.Unmarshal(raw, &v); err != nil {
				t.Fatal(err)
			}
			tc.change(v)
			changed, err := json.Marshal(v)
			if err != nil || validateInputDescription(changed, true) != ErrInvalid {
				t.Fatalf("宿主发送前校验未拒绝 %s", tc.name)
			}
		})
	}
}
