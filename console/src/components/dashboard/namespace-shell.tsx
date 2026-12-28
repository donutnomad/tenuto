"use client"

import { Fragment, useCallback, useState, useSyncExternalStore } from "react"
import { usePathname } from "next/navigation"
import { useRouteParams } from "@/lib/route-params"
import { Sidebar } from "@/components/dashboard/sidebar"
import { Header } from "@/components/dashboard/header"

const subscribeNever = () => () => {}

// useAddressReady 在静态导出的页面水合完成之前返回 false：导出的 HTML 按占位参数生成，水合之后才能按真实地址渲染。
function useAddressReady(): boolean {
  return useSyncExternalStore(subscribeNever, () => true, () => process.env.TENUTO_CONSOLE_OUTPUT !== "export")
}

export function NamespaceShell({
  children,
}: {
  children: React.ReactNode
}) {
  const pathname = usePathname()
  const isTraceConsole = /\/runs\/[^/]+\/trace\/?$/.test(pathname ?? "")
  const [navOpen, setNavOpen] = useState(false)
  const closeNav = useCallback(() => setNavOpen(false), [])
  const addressReady = useAddressReady()
  const { namespace, runID } = useRouteParams()

  if (!addressReady) return null

  // 静态导出的所有 Run 共用占位段 `_`，Next.js 在 Run 之间跳转时不重新挂载页面。按地址里的 Run 重新挂载，
  // 前一个 Run 的操作提示、弹窗与已加载的历史不会留到下一个 Run。
  const page = <Fragment key={`${namespace}/${runID}`}>{children}</Fragment>

  if (isTraceConsole) {
    return <div className="h-dvh overflow-hidden bg-[#1e1f22]">{page}</div>
  }

  return (
    <div className="flex h-full">
      <Sidebar open={navOpen} onClose={closeNav} />
      <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
        <Header navOpen={navOpen} onOpenNav={() => setNavOpen(true)} />
        <main className="min-w-0 flex-1 overflow-auto p-4 md:p-6">{page}</main>
      </div>
    </div>
  )
}
