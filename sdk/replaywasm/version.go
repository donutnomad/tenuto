package replaywasm

import "runtime/debug"

const modulePath = "github.com/donutnomad/tenuto"

// wasmVersion 只由 -ldflags -X 写入（make wasm）。链接器对不存在的变量名不报错，改名时同时改 Makefile。
var wasmVersion string

// version 返回 Trace 页面显示的版本。
func version() string {
	if wasmVersion != "" {
		return wasmVersion
	}
	info, _ := debug.ReadBuildInfo()
	return moduleVersion(info)
}

// moduleVersion 读出构建里 Tenuto 的版本；replace 到本地目录或在源码树里构建时没有版本，显示为开发构建 dev。
func moduleVersion(info *debug.BuildInfo) string {
	if info == nil {
		return "dev"
	}
	for _, module := range append([]*debug.Module{&info.Main}, info.Deps...) {
		if module.Path != modulePath {
			continue
		}
		if module.Replace != nil {
			module = module.Replace
		}
		if module.Version != "" && module.Version != "(devel)" {
			return module.Version
		}
		break
	}
	return "dev"
}
