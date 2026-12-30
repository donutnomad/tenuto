//go:build !(js && wasm)

package replaywasm

import (
	"fmt"
	"os"

	"github.com/donutnomad/tenuto/sdk/workflowtype"
)

// Main 在浏览器里注册 Console 调用的函数。其他平台上只打印构建方法后退出：调用它的 main 包因此能通过
// go vet ./... 与 go build ./...。
func Main(...workflowtype.Type) {
	fmt.Fprint(os.Stderr, `this program runs in the browser. Build it from its directory with:

  GOOS=js GOARCH=wasm go build -trimpath -o replay/replay.wasm .
  cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" replay/
`)
	os.Exit(1)
}
