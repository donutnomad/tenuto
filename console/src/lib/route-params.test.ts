import { describe, expect, it } from "vitest"
import { routeParams } from "./route-params"

describe("routeParams", () => {
  it.each([
    ["/", "", ""],
    ["/demo/runs", "demo", ""],
    ["/demo/runs/start", "demo", ""],
    ["/demo/runs/run-1", "demo", "run-1"],
    ["/demo/runs/run-1/trace", "demo", "run-1"],
    ["/demo/runs/run-1/events/", "demo", "run-1"],
    ["/demo/task-queues", "demo", ""],
    ["/runs/runs/run-1", "runs", "run-1"],
  ])("%s", (pathname, namespace, runID) => {
    expect(routeParams(pathname)).toEqual({ namespace, runID })
  })
})
