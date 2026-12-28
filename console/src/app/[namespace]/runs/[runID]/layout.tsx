// 静态导出的占位参数，见 [namespace]/layout.tsx。
export const generateStaticParams =
  process.env.TENUTO_CONSOLE_OUTPUT === "export" ? () => [{ runID: "_" }] : undefined

export default function RunLayout({ children }: { children: React.ReactNode }) {
  return children
}
