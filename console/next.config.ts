import type { NextConfig } from "next";

// 允许从其他主机访问 dev server 时，用逗号分隔的主机名或通配模式（如 `10.1.1.*`）。
const devOrigins = (process.env.TENUTO_CONSOLE_DEV_ORIGINS || '')
  .split(',')
  .map((origin) => origin.trim())
  .filter(Boolean);

// 路径前缀（如 `/tenuto`），构建时写入页面。
const basePath = process.env.TENUTO_CONSOLE_BASE_PATH || '';
// `export` 导出静态文件到 out/，由任意静态服务器托管；为空时构建 Node.js 服务端。
const output = process.env.TENUTO_CONSOLE_OUTPUT === 'export' ? 'export' : undefined;

const nextConfig: NextConfig = {
  allowedDevOrigins: devOrigins,
  basePath,
  output,
  // *.server.ts 是需要服务端的路由（API 代理），静态导出时排除。
  pageExtensions: output === 'export' ? ['tsx', 'ts'] : ['server.ts', 'tsx', 'ts'],
  // 浏览器代码里可以读取的构建配置。
  env: {
    TENUTO_CONSOLE_BASE_PATH: basePath,
    TENUTO_CONSOLE_OUTPUT: output ?? '',
  },
};

export default nextConfig;
