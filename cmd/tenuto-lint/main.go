// tenuto-lint 是推送前与 CI 共用的检查：格式、三个模块的依赖、vet、生成产物、文档链接，以及针对反复出现过的错误的
// 规则（analyzers.go、repo.go）。测试由 go test 与 CI 另外运行。
//
//	make lint                                    # 工作区，加上 origin/main 之后的提交
//	go run ./cmd/tenuto-lint -commits A..B       # 指定要检查的提交范围
package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/tools/go/analysis/unitchecker"
)

// step 是一项检查，返回要给人看的问题；没有问题时为空。
type step struct {
	name string
	run  func() (string, error)
}

func main() {
	// go vet -vettool 用这几种参数调用本程序自己。
	if args := os.Args[1:]; len(args) > 0 && (args[0] == "-V=full" || args[0] == "-flags" || strings.HasSuffix(args[len(args)-1], ".cfg")) {
		unitchecker.Main(analyzers...)
	}
	commits := flag.String("commits", "origin/main..HEAD", "检查提交说明与随附测试、文档的提交范围；空串跳过")
	flag.Parse()
	failed, err := lint(*commits)
	if err != nil {
		fmt.Fprintln(os.Stderr, "tenuto-lint:", err)
		os.Exit(2)
	}
	if failed {
		os.Exit(1)
	}
}

func lint(commits string) (failed bool, err error) {
	root, err := command("", nil, "git", "rev-parse", "--show-toplevel")
	if err != nil {
		return false, err
	}
	r := repo{root: strings.TrimSpace(root)}
	tracked, err := command(r.root, nil, "git", "ls-files", "-z")
	if err != nil {
		return false, err
	}
	for _, name := range strings.Split(strings.TrimRight(tracked, "\x00"), "\x00") {
		// 已经删除、还没有提交的文件不检查。
		if _, err := os.Stat(filepath.Join(r.root, name)); err == nil {
			r.files = append(r.files, name)
		}
	}
	self, err := os.Executable()
	if err != nil {
		return false, err
	}

	run := func(dir string, env []string, args ...string) func() (string, error) {
		return func() (string, error) { return failure(command(filepath.Join(r.root, dir), env, args...)) }
	}
	steps := []step{
		{"go vet", run("", nil, "go", "vet", "./...")},
		{"tenuto 规则（类型）", run("", nil, "go", "vet", "-vettool="+self, "./...")},
		{"go vet examples/shop", run("examples/shop", nil, "go", "vet", "./...")},
		{"go vet console/wasm", run("console/wasm", []string{"GOOS=js", "GOARCH=wasm"}, "go", "vet", ".")},
		// Main 的浏览器实现只在 js/wasm 下编译，上面两项 vet 不到它的测试。
		{"go vet sdk/replaywasm (js/wasm)", run("", []string{"GOOS=js", "GOARCH=wasm"}, "go", "vet", "./sdk/replaywasm")},
		{"文档页面与链接", run("docs", nil, "node", "scripts/check-docs.mjs")},
	}
	for _, module := range []string{".", "console/wasm", "examples/shop"} {
		steps = append(steps, step{"go mod tidy " + module, run(module, nil, "go", "mod", "tidy", "-diff")})
	}
	for _, rule := range repoRules {
		steps = append(steps, step{rule.name, func() (string, error) { return problems(rule.run(r)) }})
	}
	if commits != "" {
		steps = append(steps, step{"提交 " + commits, func() (string, error) { return problems(checkCommits(r, commits)) }})
	}
	failed = runSteps(steps)
	// 生成会改写文件，等读文件的检查都结束后再跑。
	return runSteps([]step{{"生成产物是最新的", func() (string, error) { return checkGenerated(r) }}}) || failed, nil
}

// checkGenerated 重新生成，列出内容变了的文件。工作区里原有的改动不算。
func checkGenerated(r repo) (string, error) {
	before, err := changedFiles(r.root)
	if err != nil {
		return "", err
	}
	for _, dir := range []string{".", "examples/shop"} {
		if out, err := command(filepath.Join(r.root, dir), nil, "go", "generate", "./..."); err != nil {
			return failure(out, err)
		}
	}
	after, err := changedFiles(r.root)
	if err != nil {
		return "", err
	}
	var stale []string
	for _, name := range slices.Sorted(maps.Keys(after)) {
		// 同时运行的测试在 testdata/tmp-* 里建临时的包，用完删除。
		if before[name] != after[name] && !strings.Contains(name, "/testdata/tmp-") {
			stale = append(stale, name+": 已重新生成，把它一起提交")
		}
	}
	return problems(stale, nil)
}

// changedFiles 返回与 HEAD 不同的文件（含未跟踪的）与内容摘要。
func changedFiles(root string) (map[string][sha256.Size]byte, error) {
	out, err := command(root, nil, "git", "status", "--porcelain", "-z", "--untracked-files=all", "--no-renames")
	if err != nil {
		return nil, err
	}
	sums := map[string][sha256.Size]byte{}
	for _, entry := range strings.Split(strings.TrimRight(out, "\x00"), "\x00") {
		if len(entry) < 4 {
			continue
		}
		data, err := os.ReadFile(filepath.Join(root, entry[3:]))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		sums[entry[3:]] = sha256.Sum256(data)
	}
	return sums, nil
}

// runSteps 同时运行各项，按给出的顺序打印结果。
func runSteps(steps []step) (failed bool) {
	type outcome struct {
		text string
		err  error
		took time.Duration
	}
	outcomes := make([]outcome, len(steps))
	var running sync.WaitGroup
	for i, step := range steps {
		running.Go(func() {
			started := time.Now()
			text, err := step.run()
			outcomes[i] = outcome{text, err, time.Since(started)}
		})
	}
	running.Wait()
	for i, result := range outcomes {
		mark := "ok  "
		if result.err != nil || result.text != "" {
			mark, failed = "FAIL", true
		}
		fmt.Printf("%s %s (%.1fs)\n", mark, steps[i].name, result.took.Seconds())
		if result.err != nil {
			fmt.Printf("     %v\n", result.err)
		}
		for _, line := range strings.Split(result.text, "\n") {
			if line != "" {
				fmt.Println("     " + line)
			}
		}
	}
	return failed
}

func problems(found []string, err error) (string, error) { return strings.Join(found, "\n"), err }

// failure 把命令的失败退出当作检查结果；命令没能运行时返回错误。
func failure(out string, err error) (string, error) {
	var exit *exec.ExitError
	switch {
	case err == nil:
		return "", nil
	case errors.As(err, &exit) && strings.TrimSpace(out) != "":
		return out, nil
	}
	return out, err
}

// command 在 dir 里运行命令，返回标准输出；失败时连同标准错误一起返回。
func command(dir string, env []string, args ...string) (string, error) {
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Dir = dir
	cmd.Env = append(append(os.Environ(), "GOWORK=off"), env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String() + stderr.String(), fmt.Errorf("%s: %w", strings.Join(args, " "), err)
	}
	return stdout.String(), nil
}
