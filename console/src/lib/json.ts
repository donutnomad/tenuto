// Server 应答里的数原样保留：页面显示、复制、导出、搜索与传给回放 WASM 的值和原文逐字相同。超过 2^53 的整数解析成
// bigint；其他写回后文本会变的数（1.10、1e400、超出精度的小数）仍是 number，原文按所在对象记下。应答与载荷一律用
// 本文件解析和序列化，JSON.stringify 遇到 bigint 会抛错。把对象展开成副本会丢掉记下的原文。

// MARKER 在解析与序列化之间代替这样的数：随机后缀使载荷里的字符串不会与它相同。
const MARKER = `\uE000num:${Math.random().toString(36).slice(2)}:`
const MARKED = new RegExp(`"${MARKER}([-+.\\deE]+)"`, "g")
// 一次匹配一个字符串或一个数，字符串整段跳过。
const TOKEN = /"[^"\\]*(?:\\.[^"\\]*)*"|-?(?:0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?/g

const sources = new WeakMap<object, Map<string, { value: number; text: string }>>()

export function parseJSON(text: string): unknown {
  // 先校验原文：标记会把放错位置的数变成合法的字符串。
  const plain: unknown = JSON.parse(text)
  let changed = false
  const marked = text.replace(TOKEN, (token) => {
    if (token[0] === '"' || String(Number(token)) === token) return token
    changed = true
    return `"${MARKER}${token}"`
  })
  if (!changed) return plain
  return JSON.parse(marked, function (this: object, key, value) {
    if (typeof value !== "string" || !value.startsWith(MARKER)) return value
    const source = value.slice(MARKER.length)
    const number = Number(source)
    if (/^-?\d+$/.test(source) && !Number.isSafeInteger(number)) return BigInt(source)
    let keys = sources.get(this)
    if (!keys) sources.set(this, (keys = new Map()))
    keys.set(key, { value: number, text: source })
    return number
  })
}

export function stringifyJSON(value: unknown, indent?: number): string {
  const text = JSON.stringify(
    value,
    function (this: object, key, item) {
      if (typeof item === "bigint") return MARKER + item
      const source = sources.get(this)?.get(key)
      // 解析后改过的值按现在的值写出。
      return source && Object.is(source.value, item) ? MARKER + source.text : item
    },
    indent,
  )
  return text?.replace(MARKED, "$1")
}
