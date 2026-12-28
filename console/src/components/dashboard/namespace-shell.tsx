"use client"

import { useCallback, useState, useSyncExternalStore } from "react"
import { usePathname } from "next/navigation"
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

  if (!addressReady) return null

  if (isTraceConsole) {
    return <div className="h-dvh overflow-hidden bg-[#1e1f22]">{children}</div>
  }

  return (
    <div className="flex h-full">
      <Sidebar open={navOpen} onClose={closeNav} />
      <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
        <Header navOpen={navOpen} onOpenNav={() => setNavOpen(true)} />
        <main className="min-w-0 flex-1 overflow-auto p-4 md:p-6">{children}</main>
      </div>
    </div>
  )
}
