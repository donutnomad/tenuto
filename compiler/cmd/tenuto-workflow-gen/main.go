// Command tenuto-workflow-gen 把带 @Workflow/@Activity 注解的 Go 包生成为可注册的
// 产物，并按需登记或发布到 runtime HTTP API。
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
	"slices"
	"strings"

	"github.com/donutnomad/tenuto/compiler/artifact"
	"github.com/donutnomad/tenuto/compiler/sdkgen"
	programpkg "github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/sdk/registration"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

const usage = `usage: tenuto-workflow-gen generate [flags] <pkgdir>...

从 <pkgdir> 里的 @Workflow/@Activity 注解写出两个文件：
  wl_gen.go   调用桥、登记函数与 Workflow 定义
  wl.gz      包里全部 @Workflow 的定义，gzip 压缩的 JSON 数组（gzip -dc 查看），embed 进二进制
只有 @WorkflowType 标注的声明包只写 wl_gen.go，里面是 Types()。

flags:
  -lang <level>   程序的语义级别：wflang/v1（默认，输出与既有产物逐字节相同）或 wflang/v2
                  （解释器实现完整的 Go 值语义；v2 Program 只有声明 v2 能力的 Worker 能领取）
  -gzip           没有作用：产物总是压缩的。保留它让已有的生成命令继续可用
  -types <dir>    Workflow 代码可以调用方法的类型所在的声明包（@WorkflowType），可以重复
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
	flags.Bool("gzip", true, "没有作用：产物总是压缩的")
	watch := flags.Bool("watch", false, "监听依赖源码内容哈希并重新生成")
	url := flags.String("url", "", "服务端 URL；留空表示不联网")
	namespace := flags.String("namespace", "default", "提交使用的 namespace")
	publish := flags.Bool("publish", false, "调用 register 入口（注册并激活 latest）")
	var typeDirs []string
	flags.Func("types", "声明包目录，可以重复", func(dir string) error {
		typeDirs = append(typeDirs, dir)
		return nil
	})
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
		typeDirs:  typeDirs,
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
	if err := options.loadTypes(); err != nil {
		fmt.Fprintf(stderr, "generation failed: %v\n", err)
		if !*watch {
			return 1
		}
		exitCode = 1
	}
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
	lang     string
	typeDirs []string
	// types 是 loadTypes 读到的声明类型；typesErr 非空时各包都不生成。
	types    *sdkgen.DeclaredTypes
	typesErr error
}

// loadTypes 每一轮生成读一次声明包。读不到时保留错误：缺了声明去生成，报出来的是一串不相干的错误。
func (o *generateOptions) loadTypes() error {
	if len(o.typeDirs) == 0 {
		return nil
	}
	o.types, o.typesErr = sdkgen.LoadTypes(o.typeDirs)
	return o.typesErr
}

// generatePackage 完成一次「扫描 → 写桥 → 翻译 → 写产物 → 提交」。扫描成功之后的失败也返回读过的源码（Dir、Bridges、
// WatchFiles），-watch 靠它监听报错所在的包。
func generatePackage(ctx context.Context, dir string, options generateOptions) (sdkgen.PackageResult, error) {
	plan, err := sdkgen.Scan(dir)
	if err != nil {
		return sdkgen.PackageResult{}, err
	}
	plan.Lang, plan.Types = options.lang, options.types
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
	if options.typesErr != nil {
		return scanned, fmt.Errorf("%s: 声明包没有读成功", dir)
	}
	result, err := sdkgen.Generate(plan)
	scanned.WatchFiles = result.WatchFiles
	if err != nil {
		return scanned, err
	}
	if err := writeArtifacts(result, options.stdout); err != nil {
		return scanned, err
	}
	workflows, err := artifact.LoadFile(filepath.Join(result.Dir, registration.PackageArtifactFile))
	if err != nil {
		return scanned, err
	}
	for _, artifacts := range workflows {
		// 多条时再写出 Workflow Type。
		output := result.Dir
		if len(workflows) > 1 {
			output += " " + artifacts.Workflow.Type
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

// writeArtifacts 写出产物与 embed 它的生成文件，再删除上次生成记录过、本次不再产出的产物；内容相同时不重写。
// 每一步之后包都能编译：旧产物在 embed 列表更新之后才删除。
func writeArtifacts(result sdkgen.PackageResult, stdout io.Writer) error {
	data, err := json.Marshal(result.Workflows)
	if err != nil {
		return fmt.Errorf("%s: %w", registration.PackageArtifactFile, err)
	}
	previous := sdkgen.EmbeddedArtifacts(result.Dir, result.PackageName)
	if err := writeGzipIfChanged(filepath.Join(result.Dir, registration.PackageArtifactFile), data, stdout); err != nil {
		return err
	}
	// 写桥时已经带上同样的 embed 列表就不用再写。
	if !slices.ContainsFunc(result.Bridges, func(bridge sdkgen.GeneratedFile) bool {
		return bridge.Path == result.Embedded.Path && bytes.Equal(bridge.Content, result.Embedded.Content)
	}) {
		if err := writeGenerated(result.Embedded, stdout); err != nil {
			return err
		}
	}
	for _, name := range previous {
		if name == registration.PackageArtifactFile {
			continue
		}
		if err := removeFile(filepath.Join(result.Dir, name), stdout); err != nil {
			return err
		}
	}
	return nil
}
