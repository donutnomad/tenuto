// Server 应答里超过 2^53 的整数解析成 bigint，写回时原样输出数字：页面显示、复制、导出、搜索与传给 WASM 的值
// 和原文逐字相同。安全范围内的数仍是 number。应答与载荷一律用本文件解析和序列化，JSON.stringify 遇到 bigint 会抛错。

// MARKER 在解析与序列化之间代替大整数：随机后缀使载荷里的字符串不会与它相同。
const MARKER = `\uE000int:${Math.random().toString(36).slice(2)}:`
const MARKED = new RegExp(`"${MARKER}(-?\\d+)"`, "g")
// 一次匹配一个字符串或一个数，字符串整段跳过。
const TOKEN = /"[^"\\]*(?:\\.[^"\\]*)*"|-?(?:0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?/g

export function parseJSON(text: string): unknown {
  // 不安全整数至少有 16 位。
  if (!/\d{16}/.test(text)) return JSON.parse(text)
  const marked = text.replace(TOKEN, (token, fraction, exponent) =>
    token[0] === '"' || fraction || exponent || Number.isSafeInteger(Number(token)) ? token : `"${MARKER}${token}"`,
  )
  return JSON.parse(marked, (_key, value) =>
    typeof value === "string" && value.startsWith(MARKER) ? BigInt(value.slice(MARKER.length)) : value,
  )
}

export function stringifyJSON(value: unknown, indent?: number): string {
  const text = JSON.stringify(value, (_key, item) => (typeof item === "bigint" ? MARKER + item : item), indent)
  return text?.replace(MARKED, "$1")
}
