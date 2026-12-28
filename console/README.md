# Tenuto Console

Tenuto Console 是 Tenuto 的 Workflow 运维与调试界面，包含 Namespace、Run、Workflow 定义、Worker、Schedule、Queue、批量操作、Event History、Debugger 和 Trace 页面。Trace 重放由 `console/wasm` 构建的浏览器 WASM 模块提供。

## 环境要求

| 工具 | 版本 | 用途 |
| --- | --- | --- |
| Node.js | 20.9+ | Next.js 16 |
| pnpm | 10+ | 依赖安装（锁文件为 `pnpm-lock.yaml`） |
| Go | 仓库根目录 `go.mod` 声明的版本 | 构建 `wasm/dist/replay.wasm` |
| make | 系统自带版本 | `pnpm dev` 与 `pnpm build` 调用 `make wasm` |

## 安装

在仓库根目录执行：

```bash
pnpm --dir console install
```

## 启动

完整开发环境（Tenuto Server、Demo Worker/Seeder 与 Console）：

```bash
make dev
```

只启动 Console，连接已经运行的 Tenuto Server：

```bash
make dev-console APP_PORT=7400 UI_PORT=7401
```

`pnpm dev` 与 `pnpm build`（`make dev` 与 `make dev-console` 经由 `pnpm dev`）先执行根目录的 `make wasm`，生成 `wasm/dist/replay.wasm` 并从 Go 安装目录复制 `wasm/dist/wasm_exec.js`。直接运行 `next build` 会跳过这一步。两个文件是构建产物，不进版本库；打包器按内容哈希把它们输出到 `_next/static/media/`，页面只加载同一次构建的 WASM。`make wasm` 带 `-trimpath`：同一提交的干净检出用相同的 Go 版本与 `WASM_VERSION` 构建，在不同目录、不同机器上得到内容相同的 `replay.wasm`，多副本分别构建时文件名一致。`public/` 下遗留的 `replay.wasm` 与 `wasm_exec.js` 可以删除。

## 构建与部署

```bash
pnpm build && pnpm start   # Node.js 服务端
TENUTO_CONSOLE_OUTPUT=export TENUTO_CONSOLE_BASE_PATH=/tenuto pnpm build   # 静态文件，输出到 out/
```

静态导出由任意静态服务器托管，API 转发、token、动态路由的路径映射与 nginx、Go 示例见 [Console 构建与部署](../docs/console/index.md#构建与部署)。

## 环境变量

| 变量 | 默认值 | 作用 |
| --- | --- | --- |
| `TENUTO_SERVER_URL` | 空 | `/runtime/workflow/*` 请求转发到的 Tenuto Server 地址，例如 `http://tenuto.internal:7400`；为空时使用 `http://localhost:${NEXT_PUBLIC_API_PORT}` |
| `TENUTO_SERVER_AUTH_TOKEN` | 空 | Server 开启 `WORKFLOW_HTTP_AUTH_TOKEN` 时，转发请求带上的 Bearer token；只在服务端读取，不要用 `NEXT_PUBLIC_` 前缀 |
| `TENUTO_SERVER_TLS_CA_FILE` | 空 | 校验 Server 证书的 CA 文件（PEM） |
| `TENUTO_SERVER_TLS_CERT_FILE`、`TENUTO_SERVER_TLS_KEY_FILE` | 空 | Server 开启 mTLS 时的客户端证书与私钥 |
| `NEXT_PUBLIC_API_PORT` | `7400` | 本机 Tenuto Server 端口，`TENUTO_SERVER_URL` 为空时生效；`make` 目标按 `APP_PORT` 设置 |
| `NEXT_PUBLIC_API_URL` | 空 | 浏览器直接请求的 API 前缀，只用于没有开启认证的开发环境；为空时浏览器请求同源 `/runtime/workflow/*`，由 Console 服务端（静态导出时由反向代理）转发 |
| `TENUTO_CONSOLE_BASE_PATH` | 空 | 路径前缀，以 `/` 开头、末尾不带 `/`，如 `/tenuto`；构建时写入页面。服务端模式下 `pnpm start`（`next start`）再读一次 `next.config.ts`，要设为同一个值，漏设时带前缀的地址全部返回 404；静态导出只在构建时需要 |
| `TENUTO_CONSOLE_OUTPUT` | 空 | `export` 导出静态文件到 `out/`；为空时构建 Node.js 服务端 |
| `TENUTO_CONSOLE_DEV_ORIGINS` | 空 | 允许从其他主机访问 dev server 的来源，逗号分隔的主机名或通配模式，例如 `10.1.1.*,my-laptop.local` |

转发由 `src/app/runtime/workflow/[...path]/route.server.ts`（逻辑在 `src/lib/server-proxy.ts`）完成：只转发 POST，路径固定在 `/runtime/workflow/` 下，不转发浏览器的 Cookie 与 Authorization 头。`TENUTO_SERVER_URL`、`TENUTO_SERVER_AUTH_TOKEN` 与 `TENUTO_SERVER_TLS_*` 在第一次请求时读取，`TENUTO_CONSOLE_DEV_ORIGINS` 在 Next.js 启动时读取；`NEXT_PUBLIC_*` 与 `TENUTO_CONSOLE_BASE_PATH`、`TENUTO_CONSOLE_OUTPUT` 在构建时写入前端代码。静态导出没有这层转发，`TENUTO_SERVER_*` 不生效，token 放在反向代理里。Console 没有用户登录，配置了 token 后对外开放时放在你自己的 SSO 或鉴权代理之后。

## 验证

```bash
pnpm test                  # vitest 单元测试
pnpm exec tsc --noEmit     # 类型检查
pnpm build                 # WASM 与生产构建
```
