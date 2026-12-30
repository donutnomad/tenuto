---
title: Tenuto Console
description: Namespace、Run、Worker、Schedule 与调试入口
status: Preview
---

# Tenuto Console

<FeatureStatus status="Preview" />

Tenuto Console 是 Workflow 运维、可见性和源码调试界面。默认开发地址为 `http://localhost:7401`。

## 页面结构

| 页面 | 用途 |
| --- | --- |
| Namespaces | 查看租户与 Run、Workflow、Worker、Schedule 数量 |
| Runs | 查询运行实例、状态、等待点与 Search Attributes |
| Definitions | 查看已注册 Workflow Type 和版本 |
| Workers | 查看 Identity、Build ID、Task Queue 和 heartbeat |
| Schedules | 管理 Cron、Timezone、Overlap Policy 与暂停状态 |
| Queues | 查看逻辑 Task Queue 与路由信息 |
| Batch | 跟踪批量 Cancel、Terminate 和 Reset |

侧边栏在宽度 768px 及以上常驻；更窄的屏幕上收起，点页头左侧的菜单按钮打开，点链接、遮罩或按 Esc 关闭。390px 宽的手机屏幕上页面不横向滚动，宽表格与 Run Detail 的页签栏在自身区域内横向滚动。

## Run Detail

Run Detail 提供：

- Summary：Workflow ID、Type、Run ID、Namespace、版本和时间；失败的 Run 显示终态失败，Blocked 的 Run 显示 Workflow Task 失败原因。
- Pending：未结束 Activity 的当前尝试、Worker、心跳、最近失败与下一次重试时间。
- Relationships：Parent、Child、Continue-As-New 与 Reset Chain。
- Event History：分页事件、分类过滤和结构化详情。
- Timeline：按时间查看 Workflow Task、Activity、Timer 和 Child。
- Queries：调用已注册 Query Handler。
- 操作：Cancel、Terminate、Reset、Signal 与 Activity Reset。

## Trace 入口

Run Detail 的 Trace Tab 展示毛玻璃预览和独立调试台入口。完整 Trace 使用独立页面，占满可用空间，保留 URL 调试状态。

## API 连接

浏览器调用 Console 自己的 `/runtime/workflow/*`，Console 的服务端（`src/app/runtime/workflow/[...path]/route.server.ts`）把 POST 转发到固定的 `TENUTO_SERVER_URL`（缺省 `http://localhost:${NEXT_PUBLIC_API_PORT}`），应答以流返回，长轮询照常挂起。[静态导出](#静态导出)没有 Console 服务端，这一步由托管它的反向代理完成，本节的 `TENUTO_SERVER_*` 变量只用于服务端模式。Server 开启认证时：

| 变量 | 作用 |
| --- | --- |
| `TENUTO_SERVER_AUTH_TOKEN` | 转发时加上 `Authorization: Bearer <token>`，取 Server `WORKFLOW_HTTP_AUTH_TOKEN` 中的一个；只在 Console 服务端读取，不进入浏览器 |
| `TENUTO_SERVER_TLS_CA_FILE` | 校验 Server 证书的 CA（PEM），`TENUTO_SERVER_URL` 需为 https |
| `TENUTO_SERVER_TLS_CERT_FILE`、`TENUTO_SERVER_TLS_KEY_FILE` | Server 开启 mTLS 时出示的客户端证书与私钥 |

代理不转发浏览器的 Cookie 与 Authorization 头，路径只能落在 `/runtime/workflow/` 之下。这些变量与证书在第一次请求时读取，修改后重启 Console。Console 没有用户登录，持有 token 后能打开它的人就拥有 Runtime API 的权限：对外开放时放在你自己的 SSO 或鉴权代理之后（见[安全部署](/deploy/security#console-权限)）。`NEXT_PUBLIC_API_URL` 让浏览器直连 Server，只用于没有开启认证的开发环境。

Server 连不上时（Console 代理连接失败、网关返回非 Server 写出的 5xx，或直连时网络失败），页面显示 `Cannot connect to Tenuto Server at <地址>.` 与 Retry 按钮，地址只含协议、主机与端口：代理连不上时是代理运行时的目标（`TENUTO_SERVER_URL`），直连时是浏览器请求的 `NEXT_PUBLIC_API_URL`；请求没有到达 Console 代理时提示里不带地址。Server 应答 401（开启了 `WORKFLOW_HTTP_AUTH_TOKEN`，Console 没有配置 `TENUTO_SERVER_AUTH_TOKEN` 或 token 不对）时，页面显示 `Tenuto Server rejected the Console's credentials (HTTP 401).` 并提示设置 `TENUTO_SERVER_AUTH_TOKEN` 后重启 Console；`NEXT_PUBLIC_API_URL` 直连时提示去掉它、改用代理。静态导出时，反向代理返回的 5xx 提示不带地址；401 时页面显示 `Tenuto Server rejected the request (HTTP 401).` 并要求配置反向代理的 Authorization。Server 自己返回的其他错误（包括 500 `internal server error`）显示为 `Failed to load <资源>: <Server 返回的文本>`，同样带 Retry。

```bash
NEXT_PUBLIC_API_PORT=7400 pnpm --dir console dev -- -p 7401
```

## 构建与部署

`pnpm --dir console build` 与 `pnpm --dir console dev` 先执行根目录的 `make wasm`，再执行 `next build` / `next dev`，构建机需要 Go 与 make。直接运行 `next build` 会跳过 WASM 构建。WASM 与页面按内容哈希输出到 `_next/static/`，一次构建的全部文件整体部署（见 [WASM 重放边界](/console/trace#wasm-重放边界)）。`make wasm` 带 `-trimpath`：同一提交的干净检出用相同的 Go 版本与 `WASM_VERSION` 构建，在不同目录、不同机器上得到内容相同的 `replay.wasm`，多副本分别构建时文件名一致。

| 构建变量 | 默认值 | 作用 |
| --- | --- | --- |
| `TENUTO_CONSOLE_BASE_PATH` | 空（根路径） | 路径前缀，以 `/` 开头、末尾不带 `/`，如 `/tenuto`；页面、静态资源、WASM 与 API（`<前缀>/runtime/workflow/*`）都带前缀 |
| `TENUTO_CONSOLE_OUTPUT` | 空（Node.js 服务端） | `export` 导出静态文件到 `console/out` |

两个变量在构建时写入页面，修改后重新构建。静态导出只在构建时需要它们；服务端模式的 `TENUTO_CONSOLE_BASE_PATH` 在启动时也要设置。

### 自己编译 replay WASM

Workflow 用到 Server 项目[声明的类型](/develop/go-subset#调用自己类型的方法)时，Trace 页需要一个认识这些类型的 `replay.wasm`。重放逻辑在公开包 `sdk/replaywasm`，在 Server 项目里加一个只有一行 `main` 的命令：

```go
package main

import (
	"example.com/server/workflowtypes"
	"github.com/donutnomad/tenuto/sdk/replaywasm"
)

func main() { replaywasm.Main(workflowtypes.Types()...) }
```

用标准工具链编译，`wasm_exec.js` 从编译它的 Go 安装里复制：

```bash
GOOS=js GOARCH=wasm go build -trimpath -o replay/replay.wasm ./replaywasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" replay/
```

把这个目录和下面的 `replay.json` 放到 Console 站点的根下（有路径前缀时是前缀之下），替换文件后刷新页面即生效，Console 不用重新构建：

```json
{"directory": "replay/"}
```

| 部署方式 | `replay.json` 与 `replay/` 放在 |
| --- | --- |
| 静态导出 | `console/out/`（或挂载到同一路径） |
| `next start` | `console/public/`。`next start` 只在启动时列一次 `public/`，新增文件后重启进程；不用重新构建 |

- `replay.wasm` 与 `wasm_exec.js` 来自同一次构建；`go.mod` 里的 Tenuto 版本与部署的 Console 相同，升级 Console 时一起重新编译。
- `directory` 相对 `replay.json` 的地址解析，只能与 Console 同源。
- `replay.json` 应答 4xx 或内容类型不是 JSON 时用 Console 自带的 WASM。内容不对、应答 5xx 或目录里的文件加载失败时，Trace 页显示错误。
- Trace 右上角的 `wasm: <版本>` 是编译时 `go.mod` 里的 Tenuto 版本；`replace` 到本地目录时显示 `dev`。
- WASM 会下载到浏览器，声明包与它引入的包里不能放密钥。

### 服务端模式

`next start` 启动时再读一次 `next.config.ts`，构建与启动的 `TENUTO_CONSOLE_BASE_PATH` 设为同一个值；启动时漏设，带前缀的地址全部返回 404。

```bash
TENUTO_CONSOLE_BASE_PATH=/tenuto pnpm --dir console build
TENUTO_CONSOLE_BASE_PATH=/tenuto TENUTO_SERVER_URL=http://tenuto.internal:7400 \
  pnpm --dir console start -p 7401
```

### 静态导出

```bash
TENUTO_CONSOLE_OUTPUT=export TENUTO_CONSOLE_BASE_PATH=/tenuto pnpm --dir console build
```

静态导出没有 API 代理，`TENUTO_SERVER_URL`、`TENUTO_SERVER_AUTH_TOKEN` 与 `TENUTO_SERVER_TLS_*` 不生效。托管它的反向代理把 `POST <前缀>/runtime/workflow/*` 转发到 Server 的 `/runtime/workflow/*`，并加上 `Authorization: Bearer <token>`；token 只放在反向代理里。Console 没有用户登录，放在 SSO 或鉴权代理之后。

### 路径映射

动态路由 `[namespace]`、`[runID]` 用占位参数 `_` 导出（如 `out/_/runs/_.html`），页面从浏览器地址读取真实值。静态服务器按下表映射去掉前缀后的路径：

| 请求路径 | 文件路径 |
| --- | --- |
| `/` | `index.html` |
| `/_next/**` | 原样 |
| `/<ns>/<页面>` | `_/<页面>` |
| `/<ns>/runs/<runID>[/...]` | `_/runs/_[/...]` |
| `/<ns>/runs/start` | `_/runs/start` |
| `/<ns>/runs/__next.*` | `_/runs/__next.*`（Runs 列表页的数据，`__next.` 开头的段不是 runID） |

- 请求路径本身是存在的文件时直接返回（如 `replay.json`、`replay/replay.wasm`），其余才按表映射。
- 映射后的路径先按原名找文件，找不到再加 `.html`。
- 站内跳转还请求同名的 `.txt`（如 `/demo/runs/<runID>.txt`、`/demo/runs/<runID>/__next._tree.txt`），映射规则相同；取不到 `.txt` 时浏览器退回整页加载。
- `.wasm` 的 `Content-Type` 是 `application/wasm`。
- `_next/static/` 设 `Cache-Control: immutable`，其余设 `no-cache`。

### nginx

前缀 `/tenuto`，`/var/www/tenuto/` 是 `console/out` 的内容。`http` 块里 `include mime.types;`，其中需有 `application/wasm wasm;`。

```nginx
server {
  listen 80;
  root /var/www;

  location = /tenuto { return 302 $scheme://$http_host/tenuto/; }
  location = /tenuto/ { try_files /tenuto/index.html =404; }

  location /tenuto/runtime/workflow/ {
    proxy_pass http://tenuto.internal:7400/runtime/workflow/;
    proxy_set_header Authorization "Bearer <token>";
    proxy_read_timeout 90s;
  }

  location /tenuto/_next/static/ {
    add_header Cache-Control "public, max-age=31536000, immutable";
  }

  location /tenuto/ {
    try_files $uri @tenuto_pages;
    add_header Cache-Control "no-cache";
  }

  location @tenuto_pages {
    rewrite ^/tenuto/[^/]+/runs/start((?:\.txt|/.*)?)$ /tenuto/_/runs/start$1 break;
    rewrite ^/tenuto/[^/]+/runs/(?!__next\.)[^/]+?((?:\.txt|/.*)?)$ /tenuto/_/runs/_$1 break;
    rewrite ^/tenuto/[^/]+/(.+)$ /tenuto/_/$1 break;
    try_files $uri $uri.html =404;
    add_header Cache-Control "no-cache";
  }
}
```

根路径部署时删掉 `location = /tenuto`，其余各处去掉 `/tenuto`。

### Go

`consoleHandler` 提供静态文件，目录由命令行参数给出：

```go
package main

import (
	"io/fs"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
)

// consoleHandler 提供 console/out 的静态文件，挂载时去掉路径前缀。
func consoleHandler(dist fs.FS) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.Trim(r.URL.Path, "/")
		name := exportedFile(path)
		// 先按原路径找：replay/replay.wasm 这类实际存在的文件不是 namespace 页面。
		for _, candidate := range []string{path, name, name + ".html"} {
			if info, err := fs.Stat(dist, candidate); err == nil && !info.IsDir() {
				if strings.HasPrefix(candidate, "_next/static/") {
					w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
				} else {
					w.Header().Set("Cache-Control", "no-cache")
				}
				http.ServeFileFS(w, r, dist, candidate)
				return
			}
		}
		http.NotFound(w, r)
	})
}

// exportedFile 把 URL 路径里的 namespace 与 runID 换成导出时的占位参数 _。
// runs/ 下 __next. 开头的文件是 Runs 列表页的数据，保持原名。
func exportedFile(path string) string {
	segments := strings.Split(path, "/")
	if path == "" {
		return "index"
	}
	if len(segments) == 1 || segments[0] == "_next" {
		return path
	}
	segments[0] = "_"
	if len(segments) > 2 && segments[1] == "runs" && !strings.HasPrefix(segments[2], "__next.") {
		if id, isPayload := strings.CutSuffix(segments[2], ".txt"); id != "start" {
			segments[2] = "_"
			if isPayload && len(segments) == 3 {
				segments[2] = "_.txt"
			}
		}
	}
	return strings.Join(segments, "/")
}

func main() {
	target, _ := url.Parse("http://tenuto.internal:7400")
	proxy := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		r.SetURL(target)
		r.Out.Header.Set("Authorization", "Bearer <token>")
	}}
	mux := http.NewServeMux()
	mux.Handle("POST /tenuto/runtime/workflow/", http.StripPrefix("/tenuto", proxy))
	mux.Handle("GET /tenuto/", http.StripPrefix("/tenuto", consoleHandler(os.DirFS(os.Args[1]))))
	log.Fatal(http.ListenAndServe(":7401", mux))
}
```

用 `embed` 把 `out` 打进二进制时写 `//go:embed all:out`，再以 `fs.Sub(files, "out")` 传给 `consoleHandler`。缺少 `all:` 前缀时，以 `_` 开头的目录会被忽略。
