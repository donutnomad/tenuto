import { describe, expect, it } from "vitest"
import { customReplayDirectory } from "./wasm-loader"

const CONFIG = "https://console.example.com/tenuto/replay.json"

function answer(body: string, status = 200, type = "application/json"): typeof fetch {
  return async (_, init) => {
    expect(init?.cache).toBe("no-cache")
    return new Response(body, { status, headers: { "content-type": type } })
  }
}

describe("customReplayDirectory", () => {
  it("uses the bundled build when there is no replay.json", async () => {
    for (const status of [404, 403]) {
      await expect(customReplayDirectory(CONFIG, answer("", status, "text/html"))).resolves.toBeNull()
    }
  })

  it("treats the index.html of a static host as no replay.json", async () => {
    await expect(customReplayDirectory(CONFIG, answer("<!doctype html>", 200, "text/html; charset=utf-8"))).resolves.toBeNull()
  })

  it("resolves the directory against replay.json", async () => {
    for (const [directory, want] of [
      ["replay/", "https://console.example.com/tenuto/replay/"],
      ["replay", "https://console.example.com/tenuto/replay/"],
      ["/wasm/", "https://console.example.com/wasm/"],
    ]) {
      const got = await customReplayDirectory(CONFIG, answer(JSON.stringify({ directory })))
      expect(got?.href).toBe(want)
    }
  })

  it("refuses another origin", async () => {
    for (const directory of ["https://cdn.example.com/replay/", "//cdn.example.com/replay/"]) {
      await expect(customReplayDirectory(CONFIG, answer(JSON.stringify({ directory })))).rejects.toThrow("not the origin")
    }
  })

  it("reports wrong content and other statuses", async () => {
    for (const body of ["{", "null", "[]", "{}", '{"directory":""}', '{"directory":1}']) {
      await expect(customReplayDirectory(CONFIG, answer(body))).rejects.toThrow("Invalid https://console.example.com")
    }
    await expect(customReplayDirectory(CONFIG, answer("", 500, "text/html"))).rejects.toThrow("HTTP 500")
  })
})
