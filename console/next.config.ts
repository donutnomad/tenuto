import type { NextConfig } from "next";

// 允许从其他主机访问 dev server 时，用逗号分隔的主机名或通配模式（如 `10.1.1.*`）。
const devOrigins = (process.env.TENUTO_CONSOLE_DEV_ORIGINS || '')
  .split(',')
  .map((origin) => origin.trim())
  .filter(Boolean);

const nextConfig: NextConfig = {
  allowedDevOrigins: devOrigins,
  async headers() {
    return [
      {
        source: '/:path*.wasm',
        headers: [
          { key: 'Cache-Control', value: 'no-store, must-revalidate' },
        ],
      },
      {
        source: '/wasm_exec.js',
        headers: [
          { key: 'Cache-Control', value: 'no-store, must-revalidate' },
        ],
      },
    ]
  },
};

export default nextConfig;
