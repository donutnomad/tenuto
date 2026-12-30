package replaywasm_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/donutnomad/tenuto/compiler/sdkgen"
)

// replayInNode 在 Node 里载入编译出来的 WASM，按 Console 的方式重放一份录制（bizprobe 的 testdata/replay）。
const replayInNode = `
const fs = require("fs")
require(process.argv[2])
const recorded = JSON.parse(fs.readFileSync(process.argv[4], "utf8"))
const go = new Go()
WebAssembly.instantiate(fs.readFileSync(process.argv[3]), go.importObject).then(({ instance }) => {
	go.run(instance)
	const trace = JSON.parse(traceReplay(JSON.stringify(recorded.workflow.program), JSON.stringify(recorded.events)))
	process.stdout.write([wasmVersion(), trace.run_kind, trace.total_steps > 0, trace.error || ""].join("|"))
	process.exit(0)
}).catch((err) => { console.error(err); process.exit(1) })
`

// 仓库外的模块只靠公开包就能编出可用的 replay.wasm：internal 包的可见性与缺失的依赖只有在别的模块里构建才看得出来。
func TestExternalModuleBuildsReplayWASM(t *testing.T) {
	t.Parallel()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("没有 node，跳过编译出的 replay.wasm 的执行")
	}
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	read := func(name string) string {
		data, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	write := func(name, content string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	goMod := read("go.mod")
	// replace 不随依赖传递，根模块的 replace 要照抄。
	write("go.mod", "module example.com/server\n\n"+
		regexp.MustCompile(`(?m)^go .+$`).FindString(goMod)+"\n\n"+
		"require github.com/donutnomad/tenuto v0.0.0\n\n"+
		"replace github.com/donutnomad/tenuto => "+root+"\n"+
		strings.Join(regexp.MustCompile(`(?m)^replace .+$`).FindAllString(goMod, -1), "\n")+"\n")
	write("go.sum", read("go.sum"))
	write("main.go", `package main

import (
	"github.com/donutnomad/tenuto/sdk/replaywasm"
	"github.com/donutnomad/tenuto/sdk/worker/testdata/typeflow/types"
)

func main() { replaywasm.Main(types.Types()...) }
`)
	write("typed.json", typedRecording(t, filepath.Join(root, "sdk", "worker", "testdata", "typeflow")))
	write("replay.js", replayInNode)

	run := func(env []string, name string, args ...string) string {
		cmd := exec.Command(name, args...)
		cmd.Dir = dir
		cmd.Env = append(append(os.Environ(), "GOWORK=off", "GOFLAGS="), env...)
		var stderr strings.Builder
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("%s %s: %v\n%s%s", name, strings.Join(args, " "), err, out, stderr.String())
		}
		return string(out)
	}
	run(nil, "go", "mod", "tidy")
	run(nil, "go", "vet", "./...")
	// 本机运行只应打印构建方法后以状态 1 退出。
	native := exec.Command("go", "run", ".")
	native.Dir, native.Env = dir, append(os.Environ(), "GOWORK=off", "GOFLAGS=")
	if out, err := native.CombinedOutput(); err == nil || !strings.Contains(string(out), "GOOS=js GOARCH=wasm") {
		t.Fatalf("go run: %v\n%s", err, out)
	}
	run([]string{"GOOS=js", "GOARCH=wasm"}, "go", "build", "-trimpath", "-o", "replay.wasm", ".")

	wasmExec := filepath.Join(strings.TrimSpace(run(nil, "go", "env", "GOROOT")), "lib", "wasm", "wasm_exec.js")
	for _, recording := range []string{
		filepath.Join(root, "internal", "bizprobe", "testdata", "replay", "approvals-signals.json"),
		"typed.json",
	} {
		got := run(nil, node, "replay.js", wasmExec, "replay.wasm", recording)
		if want := "dev|completed|true|"; got != want {
			t.Fatalf("%s: version|run_kind|有步骤|error = %q, want %q", recording, got, want)
		}
	}
}

// typedRecording 是调用声明类型方法的 Run：Program 现场生成，它只有一个 Workflow Task。
func typedRecording(t *testing.T, dir string) string {
	t.Helper()
	declared, err := sdkgen.LoadTypes([]string{filepath.Join(dir, "types")})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := sdkgen.Scan(filepath.Join(dir, "flows"))
	if err != nil {
		t.Fatal(err)
	}
	plan.Types = declared
	result, err := sdkgen.Generate(plan)
	if err != nil {
		t.Fatal(err)
	}
	for _, workflow := range result.Workflows {
		if workflow.Type != "types.double" {
			continue
		}
		data, err := json.Marshal(map[string]any{
			"workflow": workflow,
			"events":   json.RawMessage(`[{"id":1,"workflowStarted":{"input":{"Amount":"c5"}}},{"id":2,"workflowCompleted":{"output":{"Amount":"c10"}}}]`),
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	t.Fatal("types.double was not generated")
	return ""
}
