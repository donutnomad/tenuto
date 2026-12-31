// Command tenuto-replay 在发布新的 Workflow 代码或新版 Tenuto 之前，用本次构建的解释器重放 Server 上每个运行中的
// Run，列出发布后会停住、结束或暂停的 Run。只读 Server。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

const usage = `usage: tenuto-replay -url <base> [flags] [<pkgdir>|<pkgdir>/...]...

用本次构建的解释器重放 Server 上每个运行中的 Run。<pkgdir> 是要部署的 Workflow 包（读它的 wl.gz），
<pkgdir>/... 读它和下级目录里全部 wl.gz；不给目录时按 Server 上已有的 Program 检查（只换 Tenuto 版本）。

flags:
  -url <base>        服务端 URL（必填）
  -namespace <ns>    检查的 namespace（默认 default）
  -type <name>       只检查这个 Workflow Type
  -publish           发布时会用 tenuto-workflow-gen generate -url ... -publish 把定义设为 latest
  -concurrency <n>   同时检查的 Run 数（默认 8）
  -json              输出 JSON

environment:
  TENUTO_AUTH_TOKEN  Server 开启 Bearer 鉴权（WORKFLOW_HTTP_AUTH_TOKEN）时随请求发送的 token

退出码：0 全部 ok；1 有 blocked、ended、paused 或 unchecked；2 参数、读取目录或连接 Server 出错。
`

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("tenuto-replay", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() { fmt.Fprint(stderr, usage) }
	url := flags.String("url", "", "服务端 URL")
	namespace := flags.String("namespace", "default", "检查的 namespace")
	var options worker.CheckRunningOptions
	flags.StringVar(&options.WorkflowType, "type", "", "只检查这个 Workflow Type")
	flags.BoolVar(&options.Publish, "publish", false, "发布时显式把定义设为 latest")
	flags.IntVar(&options.Concurrency, "concurrency", 8, "同时检查的 Run 数")
	asJSON := flags.Bool("json", false, "输出 JSON")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if strings.TrimSpace(*url) == "" {
		fmt.Fprint(stderr, usage)
		return 2
	}
	report, err := check(ctx, strings.TrimSpace(*url), *namespace, flags.Args(), options)
	if err != nil {
		fmt.Fprintf(stderr, "tenuto-replay: %v\n", err)
		return 2
	}
	if *asJSON {
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(report); err != nil {
			fmt.Fprintf(stderr, "tenuto-replay: %v\n", err)
			return 2
		}
	} else {
		fmt.Fprint(stdout, report)
	}
	if !report.OK() {
		return 1
	}
	return 0
}

func check(ctx context.Context, url, namespace string, dirs []string, options worker.CheckRunningOptions) (*worker.ReplayReport, error) {
	definitions, err := loadDefinitions(dirs)
	if err != nil {
		return nil, err
	}
	replayer, err := worker.NewReplayer(worker.ReplayerOptions{Workflows: definitions})
	if err != nil {
		return nil, err
	}
	c, err := client.Dial(client.Options{HostPort: url, Namespace: namespace, AuthToken: strings.TrimSpace(os.Getenv("TENUTO_AUTH_TOKEN")),
		// 地址写错或 Server 不在时尽快以 2 退出。
		Retry: client.RetryOptions{MaximumElapsedTime: 10 * time.Second}})
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return replayer.CheckRunning(ctx, c, options)
}

// loadDefinitions 读取每个目录的产物。以 /... 结尾的目录按 go 的规则跳过 testdata、vendor 与 . 或 _ 开头的下级目录：
// 那里的产物不随二进制发布。
func loadDefinitions(dirs []string) ([]registration.Definition, error) {
	var definitions []registration.Definition
	for _, dir := range dirs {
		root, recursive := strings.CutSuffix(filepath.ToSlash(dir), "/...")
		if dir == "..." {
			root, recursive = ".", true
		}
		packages := []string{root}
		if recursive {
			packages = nil
			err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				name := entry.Name()
				if entry.IsDir() && path != root && (name == "testdata" || name == "vendor" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")) {
					return filepath.SkipDir
				}
				if !entry.IsDir() && name == registration.PackageArtifactFile {
					packages = append(packages, filepath.Dir(path))
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
			if len(packages) == 0 {
				return nil, fmt.Errorf("%s: no %s found", dir, registration.PackageArtifactFile)
			}
		}
		for _, path := range packages {
			loaded, err := loadPackage(path)
			if err != nil {
				return nil, err
			}
			definitions = append(definitions, loaded...)
		}
	}
	return definitions, nil
}

func loadPackage(dir string) ([]registration.Definition, error) {
	file := filepath.Join(dir, registration.PackageArtifactFile)
	data, err := os.ReadFile(file)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%s does not exist; generate the package first (tenuto-workflow-gen generate %s)", file, dir)
	}
	if err != nil {
		return nil, err
	}
	workflows, err := registration.DecodeArtifacts(registration.PackageArtifactFile, data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	var definitions []registration.Definition
	for _, workflow := range workflows {
		var header struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(workflow, &header); err != nil {
			return nil, fmt.Errorf("%s: %w", file, err)
		}
		definitions = append(definitions, registration.Definition{FS: os.DirFS(dir), File: registration.PackageArtifactFile, Type: header.Type})
	}
	return definitions, nil
}
