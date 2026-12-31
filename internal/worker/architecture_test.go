package worker

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst"
)

// 分层分组按 04 §2「或等价结构」以文件职责登记，见 docs/layering.md。
// 入口/领域模型不得依赖运行循环、适配层或组合根，避免反向依赖。
var domainFiles = map[string]bool{
	"model.go": true, "fault.go": true, "gates.go": true,
}

// 禁用依赖用于识别数据库驱动、上层包与演示适配器。
var bannedImports = []string{
	"database/sql", "github.com/lib/pq", "github.com/go-sql-driver/mysql",
	"github.com/dashu-ai-lab/dashu-harness-worker/cmd", "gomonkey",
}

// 演示适配器标识只允许出现在 _test.go，生产装配不得引用。
var bannedFixtureIdentifiers = []string{
	"fixtureMaterializer", "fixtureIssuer", "preflightRuntime", "commandModel",
}

// scanSource 对单份源码返回架构红线违规描述，供真实文件与反例共用。
func scanSource(name, src string) ([]string, error) {
	file, err := parser.ParseFile(token.NewFileSet(), name, src, parser.ImportsOnly|parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var problems []string
	for _, imp := range file.Imports {
		path := strings.Trim(imp.Path.Value, `"`)
		for _, banned := range bannedImports {
			if strings.HasPrefix(path, banned) {
				problems = append(problems, name+": banned import "+path)
			}
		}
		// 静态登记码包属于平台常量层，领域可引用；运行循环、适配层与组合根不可反向依赖。
		if domainFiles[filepath.Base(name)] && (strings.HasPrefix(path, "net/http") ||
			strings.HasPrefix(path, "os/exec") ||
			strings.HasPrefix(path, "github.com/dashu-ai-lab/dashu-harness-worker/cmd")) {
			problems = append(problems, name+": reverse dependency "+path)
		}
	}
	return problems, nil
}

// scanIdentifiers 检查生产源码是否引用演示适配器标识。
func scanIdentifiers(name, src string) ([]string, error) {
	file, err := parser.ParseFile(token.NewFileSet(), name, src, 0)
	if err != nil {
		return nil, err
	}
	var problems []string
	ast.Inspect(file, func(node ast.Node) bool {
		ident, ok := node.(*ast.Ident)
		if !ok {
			return true
		}
		for _, banned := range bannedFixtureIdentifiers {
			if ident.Name == banned {
				problems = append(problems, name+": fixture adapter "+banned)
			}
		}
		return true
	})
	return problems, nil
}

// productionGoFiles 收集内部包与组合根的手写生产 Go 源码。
func productionGoFiles(t *testing.T) []string {
	t.Helper()
	var files []string
	for _, dir := range []string{".", "../../cmd/harness-worker"} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") ||
				strings.HasSuffix(entry.Name(), "_test.go") {
				continue
			}
			files = append(files, filepath.Join(dir, entry.Name()))
		}
	}
	return files
}

// scanBareErrors 找出不带登记码的裸错误构造，含裸哨兵声明与裸错误返回。
func scanBareErrors(name, src string) []string {
	var problems []string
	for number, line := range strings.Split(src, "\n") {
		if strings.Contains(line, "fmt.Errorf(") || strings.Contains(line, "errors.New(") {
			problems = append(problems, name+":"+strconv.Itoa(number+1)+" 裸错误构造")
		}
	}
	return problems
}

// TestLayerErrorsCarryRegisteredCodes 断言生产代码内部返回均由登记码包承载。
func TestLayerErrorsCarryRegisteredCodes(t *testing.T) {
	for _, path := range productionGoFiles(t) {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if problems := scanBareErrors(filepath.Base(path), string(src)); len(problems) != 0 {
			t.Errorf("层间裸错误：%s", strings.Join(problems, "; "))
		}
	}
}

// TestLayerErrorCounterexamples 证明裸错误断言会触发，而非恒真断言。
func TestLayerErrorCounterexamples(t *testing.T) {
	for _, tc := range []struct {
		name, src string
		want      int
	}{
		{"裸文本错误", "package main\nfunc f() error { return errors.New(\"bad\") }\n", 1},
		{"裸格式化错误", "package main\nfunc f() error { return fmt.Errorf(\"bad\") }\n", 1},
		{"登记码返回", "package main\nfunc f() error { return specconst.Fail(500001, \"\", nil) }\n", 0},
		{"裸哨兵声明", "package worker\nvar ErrHeld = errors.New(\"held\")\n", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := len(scanBareErrors("fake.go", tc.src)); got != tc.want {
				t.Fatalf("反例未按预期触发断言：problems=%d want=%d", got, tc.want)
			}
		})
	}
}

// TestArchitectureRedLines 核对真实生产代码没有反向依赖、DB 驱动与演示适配器。
func TestArchitectureRedLines(t *testing.T) {
	for _, path := range productionGoFiles(t) {
		t.Run(filepath.Base(path), func(t *testing.T) {
			src, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			imports, err := scanSource(filepath.Base(path), string(src))
			if err != nil {
				t.Fatal(err)
			}
			fixtures, err := scanIdentifiers(filepath.Base(path), string(src))
			if err != nil {
				t.Fatal(err)
			}
			if problems := append(imports, fixtures...); len(problems) != 0 {
				t.Fatalf("架构红线断言失败：%s", strings.Join(problems, "; "))
			}
		})
	}
}

// journal 落盘字段白名单：只保留围栏、原命令键、调用键与待核对引用。
var journalAllowedTags = []string{
	"version", "scope", "origin", "phase", "claim_fence", "poll", "start",
	"event", "renew", "report", "result", "invocation", "execution_refs",
}

// 任务终态、账本事实与成果内容由外部权威保存，不得登记为 journal 字段。
var journalBannedTags = []string{
	"task", "task_status", "ledger", "billing", "metering", "artifact_content", "content", "body",
}

// journalStateTags 解析源码中 State 的 json 标签，供真实文件与注入反例共用。
func journalStateTags(name, src string) ([]string, error) {
	file, err := parser.ParseFile(token.NewFileSet(), name, src, 0)
	if err != nil {
		return nil, err
	}
	var tags []string
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, spec := range gen.Specs {
			typ, ok := spec.(*ast.TypeSpec)
			if !ok || typ.Name.Name != "State" {
				continue
			}
			st, ok := typ.Type.(*ast.StructType)
			if !ok {
				return nil, strconv.ErrSyntax
			}
			for _, field := range st.Fields.List {
				if field.Tag == nil {
					continue
				}
				raw, err := strconv.Unquote(field.Tag.Value)
				if err != nil {
					return nil, err
				}
				tag := strings.Split(reflect.StructTag(raw).Get("json"), ",")[0]
				if tag != "" && tag != "-" {
					tags = append(tags, tag)
				}
			}
		}
	}
	slices.Sort(tags)
	return tags, nil
}

// scanJournalTags 汇总越权或未登记的落盘字段描述。
func scanJournalTags(name string, tags []string) []string {
	var problems []string
	for _, tag := range tags {
		if !slices.Contains(journalAllowedTags, tag) || slices.Contains(journalBannedTags, tag) {
			problems = append(problems, name+": forbidden journal field "+tag)
		}
	}
	return problems
}

// TestJournalRecoveryFieldRedLines 断言真实 State 只保留恢复必要关联。
func TestJournalRecoveryFieldRedLines(t *testing.T) {
	src, err := os.ReadFile("journal.go")
	if err != nil {
		t.Fatal(err)
	}
	tags, err := journalStateTags("journal.go", string(src))
	if err != nil {
		t.Fatal(err)
	}
	problems := scanJournalTags("journal.go", tags)
	if len(tags) != len(journalAllowedTags) || len(problems) != 0 {
		t.Fatalf("journal 落盘字段越界：tags=%v problems=%v", tags, problems)
	}
}

// TestJournalRecoveryFieldCounterexamples 证明越权字段断言会阻断，而非恒真断言。
func TestJournalRecoveryFieldCounterexamples(t *testing.T) {
	const clean = "package worker\ntype State struct {\n\tPhase string `json:\"phase\"`\n}\n"
	for _, tc := range []struct {
		name, tag string
		want      int
	}{
		{"干净源码", "", 0},
		{"任务终态", "task_status", 1},
		{"账本事实", "ledger", 1},
		{"成果内容", "artifact_content", 1},
		{"未登记字段", "notes", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := clean
			if tc.tag != "" {
				src = strings.Replace(clean, "}\n",
					"\tExtra string `json:\""+tc.tag+"\"`\n}\n", 1)
			}
			tags, err := journalStateTags("fake.go", src)
			if err != nil {
				t.Fatal(err)
			}
			if got := len(scanJournalTags("fake.go", tags)); got != tc.want {
				t.Fatalf("反例未按预期触发断言：problems=%d want=%d", got, tc.want)
			}
		})
	}
}

// TestArchitectureRedLineCounterexamples 用注入反例证明确实会阻断，而非恒真断言。
func TestArchitectureRedLineCounterexamples(t *testing.T) {
	for _, tc := range []struct {
		name, file, src string
		wantImports     int
		wantFixtures    int
	}{
		{"DB 驱动", "model.go", "package worker\nimport \"database/sql\"\n", 1, 0},
		{"领域反向依赖", "model.go", "package worker\nimport \"net/http\"\n", 1, 0},
		{"组合根反向依赖", "gates.go",
			"package worker\nimport " +
				"\"github.com/dashu-ai-lab/dashu-harness-worker/cmd/harness-worker\"\n", 2, 0},
		{"演示适配器", "root.go", "package main\nvar _ = fixtureMaterializer{}\n", 0, 1},
		{"登记码包", "fault.go",
			"package worker\nimport " +
				"\"github.com/dashu-ai-lab/dashu-harness-worker/internal/platform/specconst\"\n", 0, 0},
		{"干净源码", "fault.go", "package worker\nimport \"errors\"\n", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			imports, err := scanSource(tc.file, tc.src)
			if err != nil {
				t.Fatal(err)
			}
			fixtures, err := scanIdentifiers(tc.file, tc.src)
			if err != nil {
				t.Fatal(err)
			}
			if len(imports) != tc.wantImports || len(fixtures) != tc.wantFixtures {
				t.Fatalf("反例未按预期触发断言：imports=%v fixtures=%v", imports, fixtures)
			}
		})
	}
}

// TestLayerSentinelsCarryRegisteredCodes 断言层间哨兵由登记码包承载且原因链可用。
func TestLayerSentinelsCarryRegisteredCodes(t *testing.T) {
	for name, sentinel := range map[string]error{
		"ErrInvalid": ErrInvalid, "ErrHeld": ErrHeld,
		"ErrUnavailable": ErrUnavailable, "errStopRequested": errStopRequested,
	} {
		t.Run(name, func(t *testing.T) {
			code, message, ok := specconst.CodeOf(sentinel)
			if !ok || message == "" || !strings.Contains(sentinel.Error(), strconv.Itoa(code)) {
				t.Fatalf("哨兵缺少登记码或描述：%v", sentinel)
			}
			if _, registered := specconst.RegisteredCodes()[code]; !registered {
				t.Fatalf("哨兵使用未登记编号：%d", code)
			}
			// 挂上底层原因后，errors.Is 仍须同时识别哨兵与原因链。
			wrapped := withCause(sentinel, context.Canceled)
			if !errors.Is(wrapped, sentinel) || !errors.Is(wrapped, context.Canceled) {
				t.Fatal("登记码包装丢失原因链")
			}
			if got, _, ok := specconst.CodeOf(wrapped); !ok || got != code {
				t.Fatal("登记码包装改变了原选码结论")
			}
		})
	}
}

// TestRemoteFaultKeepsCodeAndRetryable 断言远端错误带码后重试判定与原因链不变。
func TestRemoteFaultKeepsCodeAndRetryable(t *testing.T) {
	fault := RemoteFault{503, 503002}
	err := specconst.Wrap(specconst.CodeAuthorizationDown, fault)
	var got RemoteFault
	if !errors.As(err, &got) || got != fault || !retryable(err) {
		t.Fatalf("远端错误原因链或重试判定丢失：%v", err)
	}
	code, message, ok := specconst.CodeOf(err)
	if !ok || code != specconst.CodeAuthorizationDown || message == "" {
		t.Fatalf("远端错误未携带登记码与描述：%v", err)
	}
	if specconst.StatusOf(code) != 503 {
		t.Fatal("同步错误状态等式不成立")
	}
}

// TestAuthorityUnavailableCode 核对必需授权依赖不可用按 503002 收敛，不误用 403001。
func TestAuthorityUnavailableCode(t *testing.T) {
	for name, err := range map[string]error{
		"本地哨兵": ErrUnavailable,
		"收敛入口": AsFault(ErrUnavailable),
		"远端错误": specconst.Wrap(specconst.CodeAuthorizationDown, RemoteFault{503, 503002}),
	} {
		t.Run(name, func(t *testing.T) {
			code, message, ok := specconst.CodeOf(err)
			if !ok || code != specconst.CodeAuthorizationDown || message == "" ||
				code == specconst.CodeForbidden || specconst.StatusOf(code) != 503 {
				t.Fatalf("授权依赖不可用未按 503002 选码：%v", err)
			}
		})
	}
}
