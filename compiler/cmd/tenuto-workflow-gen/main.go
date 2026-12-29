// Command tenuto-workflow-gen 把带 @Workflow/@Activity 注解的 Go 包生成为可注册的
// workflow.json 等产物，并按需登记或发布到 runtime HTTP API。
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/donutnomad/tenuto/compiler/artifact"
	"github.com/donutnomad/tenuto/compiler/sdkgen"
	programpkg "github.com/donutnomad/tenuto/program"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

const usage = `usage: tenuto-workflow-gen generate [flags] <pkgdir>...

从 <pkgdir> 里的 @Workflow/@Activity 注解生成 workflow.json（包里多条 @Workflow 时每条一个
workflow.<函数名>.json），并写出 zz_<pkg>_contract_gen.go：调用桥、登记函数与 Workflow 定义。

flags:
  -lang <level>   程序的语义级别：wflang/v1（默认，输出与既有产物逐字节相同）或 wflang/v2
                  （解释器实现完整的 Go 值语义；v2 Program 只有声明 v2 能力的 Worker 能领取）
  -gzip           产物写成 workflow.json.gz（紧凑 JSON 经 gzip 压缩），二进制里 embed 压缩产物
  -watch          监听依赖源码的内容哈希，保存后重新生成；失败保留上次成功产物
  -url <base>     生成成功后提交到该服务端（默认不联网）
  -namespace <ns> 提交使用的 namespace（默认 default）
  -publish        -url 时调用 POST /runtime/workflow/register（注册并激活 latest）；
                  不带 -publish 只调用 POST /runtime/workflow/artifacts（仅登记）

environment:
  TENUTO_AUTH_TOKEN  -url 的 Server 开启 Bearer 鉴权（WORKFLOW_HTTP_AUTH_TOKEN）时随请求发送的 token
`

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "generate" {
		fmt.Fprint(stderr, usage)
		return 2
	}
	flags := flag.NewFlagSet("generate", flag.ContinueOnError)
	flags.SetOutput(stderr)
	lang := flags.String("lang", programpkg.WLangLanguageV1, "程序的语义级别：v1 或 v2（也接受 wflang/v1、wflang/v2）")
	gzipArtifacts := flags.Bool("gzip", false, "产物写成 gzip 压缩的紧凑 JSON")
	watch := flags.Bool("watch", false, "监听依赖源码内容哈希并重新生成")
	url := flags.String("url", "", "服务端 URL；留空表示不联网")
	namespace := flags.String("namespace", "default", "提交使用的 namespace")
	publish := flags.Bool("publish", false, "调用 register 入口（注册并激活 latest）")
	if err := flags.Parse(args[1:]); err != nil {
		return 2
	}
	dirs := flags.Args()
	if len(dirs) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	options := generateOptions{
		url:       strings.TrimSpace(*url),
		namespace: *namespace,
		publish:   *publish,
		authToken: strings.TrimSpace(os.Getenv("TENUTO_AUTH_TOKEN")),
		stdout:    stdout,
		stderr:    stderr,
		lang:      *lang,
		gzip:      *gzipArtifacts,
	}
	// 短写法 v1、v2 规范化成 Program 里的 wflang/v1、wflang/v2。
	switch options.lang {
	case "v1", programpkg.WLangLanguageV1:
		options.lang = programpkg.WLangLanguageV1
	case "v2", programpkg.WLangLanguageV2:
		options.lang = programpkg.WLangLanguageV2
	default:
		fmt.Fprintf(stderr, "-lang 只接受 v1 或 v2（也接受 %s、%s），得到 %q\n", programpkg.WLangLanguageV1, programpkg.WLangLanguageV2, options.lang)
		return 2
	}
	if options.url != "" && options.namespace == "" {
		fmt.Fprintln(stderr, "namespace 不能为空")
		return 2
	}
	ctx := context.Background()
	exitCode := 0
	results := make([]sdkgen.PackageResult, 0, len(dirs))
	// 先对所有目录生成一次：-watch 不能把后续目录永远挡在第一个目录的监听循环之后。
	for _, dir := range dirs {
		result, err := generatePackage(ctx, dir, options)
		if err != nil {
			fmt.Fprintf(stderr, "generation failed: %v\n", err)
			exitCode = 1
		}
		if result.Dir != "" {
			results = append(results, result)
		}
	}
	if *watch {
		if err := watchAllDirs(ctx, dirs, results, options, stderr, watchInterval); err != nil {
			fmt.Fprintf(stderr, "watch stopped: %v\n", err)
			return 1
		}
	}
	return exitCode
}

// generateOptions 是 generate 子命令的运行参数。
type generateOptions struct {
	url       string
	namespace string
	publish   bool
	// authToken 来自环境变量 TENUTO_AUTH_TOKEN，不走命令行参数（参数会出现在进程列表里）。
	authToken string
	stdout    io.Writer
	// stderr 收 Plan.Warnings；为 nil 时不输出。
	stderr io.Writer
	// lang 是程序的语义级别；空串等价 wflang/v1。
	lang string
	// gzip 为 true 时产物写成 .json.gz。
	gzip bool
}

// generatePackage 完成一次「扫描 → 写桥 → 翻译 → 写 JSON → 提交」。扫描成功之后的失败也返回读过的源码（Dir、Bridges、
// WatchFiles），-watch 靠它监听报错所在的包。
func generatePackage(ctx context.Context, dir string, options generateOptions) (sdkgen.PackageResult, error) {
	plan, err := sdkgen.Scan(dir)
	if err != nil {
		return sdkgen.PackageResult{}, err
	}
	plan.Lang = options.lang
	plan.Gzip = options.gzip
	scanned := sdkgen.PackageResult{Dir: plan.Dir, Bridges: plan.Bridges, WatchFiles: plan.WatchFiles}
	if options.stderr != nil {
		for _, warning := range plan.Warnings {
			fmt.Fprintf(options.stderr, "warning: %s\n", warning)
		}
	}
	for _, bridge := range plan.Bridges {
		if err := writeGenerated(bridge, options.stdout); err != nil {
			return scanned, err
		}
	}
	if len(plan.Specs) == 0 {
		return scanned, nil
	}
	result, err := sdkgen.Generate(plan)
	if err != nil {
		return scanned, err
	}
	if err := writeArtifacts(result, options.stdout); err != nil {
		return scanned, err
	}
	for _, workflow := range result.Workflows {
		artifacts, err := artifact.LoadFile(filepath.Join(result.Dir, workflow.File))
		if err != nil {
			return scanned, err
		}
		// 只有一条时输出包目录，多条时输出各自的文件。
		output := result.Dir
		if len(result.Workflows) > 1 {
			output = filepath.Join(result.Dir, workflow.File)
		}
		fmt.Fprintf(options.stdout, "output: %s (content version %s)\n", output, artifacts.ContentVersion)
		if options.url == "" {
			continue
		}
		client := artifact.Client{BaseURL: options.url, Namespace: options.namespace, AuthToken: options.authToken}
		path, verb := artifact.RegisterPath, "registered"
		if options.publish {
			path, verb = artifact.PublishPath, "published"
		}
		body, err := client.Submit(ctx, path, artifacts)
		if err != nil {
			return scanned, err
		}
		fmt.Fprintf(options.stdout, "%s: %s\n", verb, strings.TrimSpace(string(body)))
	}
	return result, nil
}

// writeArtifacts 写出各产物与 embed 它们的生成文件，并删除过期的产物；内容相同时不重写。
func writeArtifacts(result sdkgen.PackageResult, stdout io.Writer) error {
	contents := make([][]byte, len(result.Workflows))
	current := map[string]bool{}
	for i, workflow := range result.Workflows {
		marshal := marshalJSON
		if strings.HasSuffix(workflow.File, ".gz") {
			// 压缩产物不供直接阅读，用紧凑 JSON。
			marshal = json.Marshal
		}
		data, err := marshal(workflow.Workflow)
		if err != nil {
			return fmt.Errorf("%s: %w", workflow.File, err)
		}
		contents[i] = data
		current[workflow.File] = true
	}
	// 要在生成文件的 embed 列表更新之前读它。先删后写：不区分大小写的文件系统上，只改函数名大小写时新旧文件名指向同一个文件。
	if err := removeStaleArtifacts(result, current, stdout); err != nil {
		return err
	}
	for i, workflow := range result.Workflows {
		write := writeIfChanged
		if strings.HasSuffix(workflow.File, ".gz") {
			write = writeGzipIfChanged
		}
		if err := write(filepath.Join(result.Dir, workflow.File), contents[i], stdout); err != nil {
			return err
		}
	}
	// 写桥时已经带上同样的 embed 列表就不用再写。
	for _, bridge := range result.Bridges {
		if bridge.Path == result.Embedded.Path && bytes.Equal(bridge.Content, result.Embedded.Content) {
			return nil
		}
	}
	return writeGenerated(result.Embedded, stdout)
}
