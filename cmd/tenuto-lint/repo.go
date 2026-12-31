package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const modulePath = "github.com/donutnomad/tenuto"

// repo 是一次检查看到的仓库：根目录与 git 跟踪的文件（相对路径，斜杠分隔）。
type repo struct {
	root  string
	files []string
}

// repoRules 检查单个包之外的约定，每条返回违反的位置与改法。
var repoRules = []struct {
	name string
	run  func(repo) ([]string, error)
}{
	{"gofmt", checkGofmt},
	{"go:generate 只在统一入口", checkGenerateDirectives},
	{"建表的排序规则", checkCollation},
	{"console/wasm 依赖的包不引入 Server", checkWasmTestImports},
	{"文档里的 SDK 标识符存在", checkDocIdentifiers},
	{"Console 读取 JSON 保留大整数", checkConsoleJSON},
	{"Schedule 的测试用固定时钟", checkScheduleTestClock},
}

func (r repo) read(name string) (string, error) {
	data, err := os.ReadFile(filepath.Join(r.root, name))
	return string(data), err
}

// eachLine 对匹配 match 的每个文件逐行调用 visit，返回的非空文字连同位置收集起来。
func (r repo) eachLine(match func(name string) bool, visit func(name, line string) string) ([]string, error) {
	var found []string
	for _, name := range r.files {
		if !match(name) {
			continue
		}
		text, err := r.read(name)
		if err != nil {
			return nil, err
		}
		for i, line := range strings.Split(text, "\n") {
			if message := visit(name, line); message != "" {
				found = append(found, fmt.Sprintf("%s:%d: %s", name, i+1, message))
			}
		}
	}
	return found, nil
}

func checkGofmt(r repo) ([]string, error) {
	var found []string
	for _, name := range r.files {
		if !strings.HasSuffix(name, ".go") {
			continue
		}
		text, err := r.read(name)
		if err != nil {
			return nil, err
		}
		if formatted, err := format.Source([]byte(text)); err != nil {
			found = append(found, fmt.Sprintf("%s: %v", name, err))
		} else if !bytes.Equal(formatted, []byte(text)) {
			found = append(found, name+": 没有格式化；运行 gofmt -w "+name)
		}
	}
	return found, nil
}

// examples/shop 是独立模块，有自己的指令。
func checkGenerateDirectives(r repo) ([]string, error) {
	return r.eachLine(func(name string) bool {
		return strings.HasSuffix(name, ".go") && name != "server/cmd/tenuto-server/main.go" && !strings.HasPrefix(name, "examples/shop/")
	}, func(_, line string) string {
		if strings.HasPrefix(line, "//go:generate ") {
			return "go:generate 指令只放在 server/cmd/tenuto-server/main.go"
		}
		return ""
	})
}

// checkScheduleTestClock 拒绝 Schedule 用例的测试读真实时间：到期点与现在之间隔着零点或整分时会多触发一次。
func checkScheduleTestClock(r repo) ([]string, error) {
	return r.eachLine(func(name string) bool {
		return strings.HasPrefix(name, "server/biz/usecase/schedules/") && strings.HasSuffix(name, "_test.go")
	}, func(_, line string) string {
		if strings.Contains(line, "time.Now()") || strings.Contains(line, "systemclock.") {
			return "Schedule 的测试用固定时钟 testNow 与 clocktest.NewFake：真实时间跨过 cron 的到期点时测试失败"
		}
		return ""
	})
}

var createTable = regexp.MustCompile(`(?is)CREATE TABLE[^;]*;`)

func checkCollation(r repo) ([]string, error) {
	var found []string
	for _, name := range r.files {
		if !strings.HasPrefix(name, "server/infra/sql/") || !strings.HasSuffix(name, ".sql") {
			continue
		}
		text, err := r.read(name)
		if err != nil {
			return nil, err
		}
		for _, at := range createTable.FindAllStringIndex(text, -1) {
			if !strings.Contains(strings.ToLower(text[at[0]:at[1]]), "collate=utf8mb4_0900_bin") {
				line := 1 + strings.Count(text[:at[0]], "\n")
				found = append(found, fmt.Sprintf("%s:%d: 建表语句要写 COLLATE=utf8mb4_0900_bin：标识符按字节比较，区分大小写与尾部空格", name, line))
			}
		}
	}
	return found, nil
}

// checkWasmTestImports：console/wasm 与用户编译 replay.wasm 的模块，go mod tidy 把依赖的包（含 sdk/replaywasm）的测试也算进去。这些测试引入 Server，
// console/wasm 的 go.sum 就要多出数据库等上百行，tidy-check 失败而看不出原因。
func checkWasmTestImports(r repo) ([]string, error) {
	out, err := command(filepath.Join(r.root, "console/wasm"), []string{"GOOS=js", "GOARCH=wasm"}, "go", "list", "-deps", "-test", "-json=ImportPath,TestImports,XTestImports", ".")
	if err != nil {
		return nil, err
	}
	var found []string
	for decoder := json.NewDecoder(strings.NewReader(out)); decoder.More(); {
		var pkg struct {
			ImportPath                string
			TestImports, XTestImports []string
		}
		if err := decoder.Decode(&pkg); err != nil {
			return nil, err
		}
		for _, imported := range slices.Concat(pkg.TestImports, pkg.XTestImports) {
			if strings.HasPrefix(imported, modulePath+"/server/") && strings.HasPrefix(pkg.ImportPath, modulePath) {
				found = append(found, fmt.Sprintf("%s 的测试引入了 %s；要用 Server 与真实 Worker 的测试放在 sdk/worker", pkg.ImportPath, imported))
			}
		}
	}
	slices.Sort(found)
	return slices.Compact(found), nil
}

var sdkIdentifier = regexp.MustCompile(`(^|[^\w./-])(client|workflow|activity|worker|registration|apperror|replaywasm|workflowtype|tenutotest)\.([A-Z]\w*)(\*?)`)

// checkDocIdentifiers：文档与 skill 写的 client.X、workflow.X 等在对应的 SDK 包里存在（类型、函数、方法、常量或字段）。
// 名字后面紧跟 * 时按前缀匹配。
func checkDocIdentifiers(r repo) ([]string, error) {
	exported := map[string]map[string]bool{}
	for _, name := range []string{"client", "workflow", "activity", "worker", "registration", "apperror", "replaywasm", "workflowtype", "tenutotest"} {
		names, err := exportedNames(filepath.Join(r.root, "sdk", name))
		if err != nil {
			return nil, err
		}
		exported[name] = names
	}
	return r.eachLine(func(name string) bool {
		return strings.HasSuffix(name, ".md") && (strings.HasPrefix(name, "docs/") || name == "README.md") && !strings.HasPrefix(name, "docs/reviews/")
	}, func(_, line string) string {
		for _, match := range sdkIdentifier.FindAllStringSubmatch(line, -1) {
			pkg, name := match[2], match[3]
			known := exported[pkg][name]
			if match[4] == "*" {
				for candidate := range maps.Keys(exported[pkg]) {
					known = known || strings.HasPrefix(candidate, name)
				}
			}
			if !known {
				return fmt.Sprintf("sdk/%s 里没有 %s", pkg, name)
			}
		}
		return ""
	})
}

func exportedNames(dir string) (map[string]bool, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		return nil, err
	}
	names := map[string]bool{}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		ast.Inspect(parsed, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncDecl:
				names[x.Name.Name] = true
				return false
			case *ast.TypeSpec:
				names[x.Name.Name] = true
			case *ast.ValueSpec:
				for _, name := range x.Names {
					names[name.Name] = true
				}
			case *ast.Field:
				for _, name := range x.Names {
					names[name.Name] = true
				}
			}
			return true
		})
	}
	return names, nil
}

var (
	responseJSON = regexp.MustCompile(`\.json\(\)`)
	parsedJSON   = regexp.MustCompile(`(=|return|=>|\(|:|\?)\s*JSON\.parse\(`)
)

// checkConsoleJSON：只有 lib/json.ts 解析会用到的 JSON；别处单独一句 JSON.parse(text) 只检查格式，可以保留。
func checkConsoleJSON(r repo) ([]string, error) {
	return r.eachLine(func(name string) bool {
		ext := path.Ext(name)
		return strings.HasPrefix(name, "console/src/") && (ext == ".ts" || ext == ".tsx") && !strings.Contains(name, ".test.") && name != "console/src/lib/json.ts"
	}, func(_, line string) string {
		if (responseJSON.MatchString(line) || parsedJSON.MatchString(line)) && !allows(line, "consolejson") {
			return "JavaScript 的 number 放不下超过 2^53 的整数；用 lib/json.ts 解析"
		}
		return ""
	})
}

var (
	fixSubject     = regexp.MustCompile(`^fix(\(.*\))?!?:`)
	featureSubject = regexp.MustCompile(`^feat(\(.*\))?!?:`)
	skipTrailer    = regexp.MustCompile(`(?m)^Lint-Skip: (\S+) +\S`)
)

// checkCommit 检查一个提交：说明用英文，修复带测试，新功能带用户文档与 skill。确有理由时在提交说明末尾写
// Lint-Skip: <规则名> <理由>，规则名是 english、fix-test、feat-docs。
func checkCommit(message string, files []string) []string {
	subject, _, _ := strings.Cut(message, "\n")
	skipped := map[string]bool{}
	for _, match := range skipTrailer.FindAllStringSubmatch(message, -1) {
		skipped[match[1]] = true
	}
	var code, test, guide, skill bool
	for _, name := range files {
		switch isTest := strings.HasSuffix(name, "_test.go") || strings.Contains(name, ".test.") || strings.Contains(name, "/testdata/"); {
		case isTest:
			test = true
		case strings.HasPrefix(name, "docs/skills/tenuto/"):
			skill = true
		case strings.HasPrefix(name, "docs/") && strings.HasSuffix(name, ".md"):
			guide = true
		case slices.Contains([]string{".go", ".ts", ".tsx"}, path.Ext(name)) && !strings.HasPrefix(name, "docs/") && path.Base(name) != "wl_gen.go":
			code = true
		}
	}
	var found []string
	add := func(rule, text string) {
		if !skipped[rule] {
			found = append(found, text)
		}
	}
	if strings.ContainsFunc(subject, func(r rune) bool { return r > 0x2E7F }) {
		add("english", "提交说明用英文")
	}
	if fixSubject.MatchString(subject) && code && !test {
		add("fix-test", "修复没有带回归测试；补一个修复前失败的测试")
	}
	if featureSubject.MatchString(subject) && code && !(guide && skill) {
		add("feat-docs", "新功能要在同一次提交里更新 docs/ 与 docs/skills/tenuto/")
	}
	return found
}

// checkCommits 检查 revisions（git 的范围写法，例如 origin/main..HEAD）里的提交，合并提交除外。
func checkCommits(r repo, revisions string) ([]string, error) {
	hashes, err := command(r.root, nil, "git", "rev-list", "--no-merges", revisions, "--")
	if err != nil {
		return nil, err
	}
	var found []string
	for _, hash := range strings.Fields(hashes) {
		message, err := command(r.root, nil, "git", "log", "-1", "--format=%B", hash)
		if err != nil {
			return nil, err
		}
		files, err := command(r.root, nil, "git", "diff-tree", "--root", "--no-commit-id", "--name-only", "-r", hash)
		if err != nil {
			return nil, err
		}
		subject, _, _ := strings.Cut(message, "\n")
		for _, problem := range checkCommit(message, strings.Fields(files)) {
			found = append(found, fmt.Sprintf("%.8s %s: %s", hash, subject, problem))
		}
	}
	return found, nil
}
