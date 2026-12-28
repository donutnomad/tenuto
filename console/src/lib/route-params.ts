import { usePathname } from "next/navigation"

// routeParams 从 /<namespace>/... 与 /<namespace>/runs/<runID>/... 读取路由参数，pathname 不含路径前缀。
// 静态导出的页面里 Next.js 的 useParams 返回占位参数，地址才是真实值。
export function routeParams(pathname: string): { namespace: string; runID: string } {
  const [namespace = "", section = "", id = ""] = pathname.split("/").filter(Boolean)
  return { namespace, runID: section === "runs" && id !== "start" ? id : "" }
}

export function useRouteParams() {
  return routeParams(usePathname())
}
