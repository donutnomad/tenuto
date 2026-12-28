import { parseJSON } from "./json"

export interface ReplayState {
  pseudocode: string
  currentLine: number
  variables: Record<string, unknown>
  activities: Array<{
    activityID: string
    type: string
    status: "scheduled" | "started" | "completed" | "failed"
    input?: Record<string, unknown>
    output?: Record<string, unknown>
    error?: string
    attempt?: number
    workerIdentity?: string
    childRunID?: string
  }>
  timers?: Array<{ timerID: string; status: string }>
  signals?: Record<string, unknown[]>
  condResults?: Array<{ line: number; result: boolean; expr: string }>
  totalEvents: number
  error?: string
}

// ── Trace Debugger 类型 ──
// 字段命名对齐 wasm 的 Go 结构体 JSON 标签：Trace 顶层/lane/step 用 snake_case
// （lane_id、pending_frontier、run_kind 等），activities 复用 ReplayState["activities"]
// （camelCase，wasm 的 activityState 标签即 camelCase，与现有类型一致）。

export interface TraceStep {
  seq: number
  lane_id: string
  lane_seq: number
  line: number
  path: string
  vars: Record<string, unknown>
  frames: TraceFrame[]
  effects?: TraceEffect[]
}

export interface TraceEffect {
  kind: "activity" | "child-workflow" | "timer" | "signal" | "update"
  phase: "scheduled" | "awaited" | "resolved"
  invocation_id: string
  activity_id: string
  status: string
  activity_type?: string
  child_id?: string
  child_run_id?: string
  child_workflow_type?: string
  scheduled_event_id?: number
  call_seq?: number
  wait_seq?: number
  resume_seq?: number
}

export interface TraceFrame {
  name: string
  line: number
  path: string
  vars: Record<string, unknown>
}

export interface WaitingActivity {
  activity_id: string
  type: string
  kind: string // activity | timer | signal | child | external | channel | selector | await | wait-group | workflow-task
}

export interface LaneInfo {
  lane_id: string
  lane_kind: string // main | routine
  end_kind: string // completed | pending-frontier | error
  pending_frontier: boolean
  waiting_activity?: WaitingActivity
  error_msg?: string
  start_line: number
  end_line: number
  step_count: number
}

export interface Trace {
  pseudocode: string
  lanes: LaneInfo[]
  steps: TraceStep[]
  activities: ReplayState["activities"]
  run_kind: string // completed | running
  total_steps: number
  error?: string
}

let wasmReady: Promise<void> | null = null

// 部署的页面与 WASM 来自不同的构建时，文件名里的哈希不同，加载得到 404。
const MISMATCHED_BUILD = "Reload the page; if it still fails, deploy all files of one Console build together."

// wasm/dist 由 `make wasm` 生成。打包器把两个文件按内容哈希输出到 _next/static/media，地址自动带路径前缀，
// 页面只会加载同一次构建的 WASM。
export function loadWasm(): Promise<void> {
  if (wasmReady) return wasmReady

  wasmReady = new Promise<void>((resolve, reject) => {
    const script = document.createElement("script")
    script.src = new URL("../../wasm/dist/wasm_exec.js", import.meta.url).href
    script.onload = async () => {
      try {
        const go = new (window as any).Go()
        const response = await fetch(new URL("../../wasm/dist/replay.wasm", import.meta.url))
        if (!response.ok) throw new Error(`Failed to load replay.wasm (HTTP ${response.status}). ${MISMATCHED_BUILD}`)
        const result = await WebAssembly.instantiateStreaming(response, go.importObject)
        go.run(result.instance)
        resolve()
      } catch (err) {
        reject(err)
      }
    }
    script.onerror = () => reject(new Error(`Failed to load wasm_exec.js. ${MISMATCHED_BUILD}`))
    document.head.appendChild(script)
  })

  return wasmReady
}

// WASM 的应答是 JSON 文本，和 Server 应答一样解析，超过 2^53 的整数保持原值。
function callWasm<T>(name: "initReplay" | "stepTo" | "traceReplay", ...args: unknown[]): T {
  const wasm = window as unknown as Record<string, (...args: unknown[]) => string>
  return parseJSON(wasm[name](...args)) as T
}

export function initReplay(programJSON: string, eventsJSON: string): number {
  const result = callWasm<{ error?: string; handle: number }>("initReplay", programJSON, eventsJSON)
  if (result?.error) throw new Error(result.error)
  return result.handle
}

export function stepTo(handle: number, eventIndex: number): ReplayState {
  const result = callWasm<ReplayState>("stepTo", handle, eventIndex)
  if (!result?.pseudocode && result?.error) throw new Error(result.error)
  return result
}

export function getPseudocode(programJSON: string): string {
  return (window as any).getPseudocode(programJSON)
}

// traceReplay 一次性拿到全量 Trace：wasm 内部对整个事件日志跑一遍，记录每一步。
// 前端在返回的轨迹上做所有交互（step/back/continue/切 lane），不再回 wasm。
export function traceReplay(programJSON: string, eventsJSON: string): Trace {
  const result = callWasm<Trace & { error?: string; pseudocode?: string }>("traceReplay", programJSON, eventsJSON)
  // wasm 出错时（编译失败等）只返回 { error }，此时无 pseudocode 才抛。
  // 运行中的 running run 会带 error 但同时有完整 trace（前沿信息），不应抛。
  if (result?.error && !result?.pseudocode) throw new Error(result.error)
  return result
}

export function getWasmVersion(): string {
  try {
    return (window as any).wasmVersion?.() ?? "unknown"
  } catch {
    return "unknown"
  }
}
