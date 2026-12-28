import { NamespaceShell } from "@/components/dashboard/namespace-shell"

// 静态导出时每个动态段用占位参数 `_` 生成一份页面，真实值由 useRouteParams 从地址读取。
export const generateStaticParams =
  process.env.TENUTO_CONSOLE_OUTPUT === "export" ? () => [{ namespace: "_" }] : undefined

export default function NamespaceLayout({ children }: { children: React.ReactNode }) {
  return <NamespaceShell>{children}</NamespaceShell>
}
