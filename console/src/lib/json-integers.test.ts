import { afterEach, describe, expect, it, vi } from "vitest"
import { api, encodeBody } from "./api"
import { parseJSON, stringifyJSON } from "./json"
import { getWlangProgram } from "./wlang-program"
import { mergeHistoryPages, runHistoryEvents } from "./history-pagination"
import { loadQueryHistory, saveQueryHistory, validateQueryInput, queryOutcome } from "./query-panel"
import { activityInvocationSummary, buildActivityInvocationIndex, selectActivityInvocations } from "./activity-invocations"
import { decodePayloads, eventSearchText } from "@/components/dashboard/event-history-table-logic"
import { formatCatchupWindow } from "./schedule-catchup"
import type { Event, WorkflowConfig } from "./types"

afterEach(() => vi.unstubAllGlobals())

const BIG = "9007199254740993"
const NEGATIVE = "-9223372036854775807"
const UINT = "18446744073709551615"

// respond 让下一次请求收到 body 原文。
function respond(body: string) {
  vi.stubGlobal("fetch", vi.fn().mockImplementation(async () => new Response(body, { status: 200 })))
}

const history = `[{"id":1,"timestamp":"2026-01-01T00:00:00Z","workflowStarted":{"input":{"order_id":${BIG},"low":${NEGATIVE},"max":${UINT}}}},` +
  `{"id":2,"timestamp":"2026-01-01T00:00:00Z","activityScheduled":{"activityId":"a1","activityType":"Echo","input":{"order_id":${BIG}}}}]`

describe("integers beyond 2^53 in Server responses", () => {
  it("keeps run input and output as written", async () => {
    respond(`{"run":{"id":"r","status":"completed","input":{"order_id":${BIG}},"output":{"total":${UINT}}},"blocked":{"blocked":false}}`)
    const run = await api.getRun("default", "r")
    expect(String(run.input?.order_id)).toBe(BIG)
    expect(stringifyJSON(run.output, 2)).toBe(`{\n  "total": ${UINT}\n}`)
  })

  it("keeps safe numbers as numbers", async () => {
    respond(history)
    const events = await api.getHistory("default", "r")
    expect(events.map((event) => event.id)).toEqual([1, 2])
    expect(parseJSON(`{"at":9007199254740991,"ratio":1.2345678901234567,"e":1e21,"id":"${BIG}"}`)).toEqual(
      { at: 9007199254740991, ratio: 1.2345678901234567, e: 1e21, id: BIG },
    )
  })

  it("writes history back byte for byte for export and for the replay WASM", async () => {
    respond(history)
    const events = await api.getHistory("default", "r")
    expect(stringifyJSON(events)).toBe(history)
    expect(stringifyJSON(events, 2)).toContain(`"order_id": ${BIG},`)
  })

  it("finds and summarizes them in the event and activity search", async () => {
    respond(history)
    const events: Event[] = await api.getHistory("default", "r")
    expect(eventSearchText(events[0])).toContain(NEGATIVE)
    const invocations = [...buildActivityInvocationIndex(events).values()]
    expect(activityInvocationSummary(invocations[0])).toBe(`order_id=${BIG}`)
    expect(selectActivityInvocations(invocations, new Map(), 0, BIG, "all", "sequence")).toHaveLength(1)
  })

  it("keeps them in decoded payloads", () => {
    const payload = { encoding: "json/plain-v1", data: btoa(`{"id":${BIG}}`) }
    expect(stringifyJSON(decodePayloads({ args: payload }))).toBe(`{"args":{"id":${BIG}}}`)
  })

  it("keeps them in program constants", async () => {
    const program = `{"program":[{"literal":{"type":"int64","value":${BIG}}}]}`
    respond(`{"program":${program}}`)
    expect(getWlangProgram(await api.getConfig("default", "r") as WorkflowConfig)).toBe(program)
  })

  it("keeps Query results, also in the stored query history", async () => {
    respond(`{"query_result":{"id":${BIG}}}`)
    const outcome = queryOutcome(await api.queryWorkflow("default", "r", "status", {}))
    const input = validateQueryInput(`{"id":${BIG}}`)
    expect(input.ok && stringifyJSON(input.value)).toBe(`{"id":${BIG}}`)
    const store = new Map<string, string>()
    const storage = { getItem: (key: string) => store.get(key) ?? null, setItem: (key: string, value: string) => void store.set(key, value) }
    saveQueryHistory(storage, "r", [{
      id: "1", name: "status", inputText: "", input: input.ok ? input.value : {}, status: "success",
      executedAt: "2026-01-01T00:00:00Z", ...outcome,
    }])
    expect(stringifyJSON(loadQueryHistory(storage, "r")[0].result)).toBe(`{"id":${BIG}}`)
  })

  it("sends a parsed value back with the same digits", () => {
    expect(encodeBody({ input: parseJSON(`{"id":${BIG}}`) })).toBe(`{"input":{"id":${BIG}}}`)
  })

  // Schedule 的 catchup_window 是纳秒整数，缺省值 365 天已经超过 2^53。
  it("formats a catch-up window beyond 2^53 nanoseconds", async () => {
    respond(`{"items":[{"catchup_window":31536000000000000},{"catchup_window":31536000000000001}],"total":2}`)
    const { items } = await api.listSchedules({})
    expect(items.map((schedule) => formatCatchupWindow(schedule.catchup_window))).toEqual(["365d", "31536000.000000001s"])
  })
})

// 回放 WASM 必须看到 Server 看到的值：JS number 写回后文本改变的数都保留原文。
describe("numbers a JavaScript number cannot write back", () => {
  const amounts = `"long":0.12345678901234567890123,"cents":1.10,"huge":1e400,"zero":-0,"exp":1E3,"list":[2.50,7,1.5]`
  const events = `[{"id":1,"activityCompleted":{"result":{${amounts}}}}]`

  it("reaches the replay WASM as written, from the full history and from pages", async () => {
    respond(events)
    expect(stringifyJSON(await api.getHistory("default", "r"))).toBe(events)

    respond(`{"events":${events},"next_page_token":""}`)
    const page = await api.getHistoryPage("default", "r")
    expect(stringifyJSON(runHistoryEvents(null, mergeHistoryPages([page])))).toBe(events)
  })

  it("stays as written in the program", async () => {
    const program = `{"program":[{"literal":{"type":"float64","value":1.10}}]}`
    respond(`{"program":${program}}`)
    expect(getWlangProgram(await api.getConfig("default", "r") as WorkflowConfig)).toBe(program)
  })

  it("is still a number for the page, and a changed value is written as it is now", () => {
    const parsed = parseJSON(`{"cents":1.10,"list":[2.50]}`) as { cents: number; list: number[] }
    expect(parsed).toEqual({ cents: 1.1, list: [2.5] })
    parsed.cents = 3
    expect(stringifyJSON(parsed)).toBe(`{"cents":3,"list":[2.50]}`)
  })

  it("leaves strings alone and still rejects invalid JSON", () => {
    expect(parseJSON(`{"version":"1.10"}`)).toEqual({ version: "1.10" })
    expect(() => parseJSON(`{1.10:2}`)).toThrow(SyntaxError)
  })
})
