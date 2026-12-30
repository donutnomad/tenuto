package replaywasm

import (
	"os"
	"os/exec"
	"regexp"
	"runtime/debug"
	"testing"
)

const linkedProbe = "TENUTO_LINKED_VERSION_PROBE"

// TestMakefileSetsLinkedVersion 用 Makefile 里的 -X 路径链接本包：链接器对写错的名字不报错，只能看值有没有写进去。
func TestMakefileSetsLinkedVersion(t *testing.T) {
	if want := os.Getenv(linkedProbe); want != "" {
		if got := version(); got != want {
			t.Fatalf("version() = %q, want %q", got, want)
		}
		return
	}
	makefile, err := os.ReadFile("../../Makefile")
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`-X ([^ ="]+)=\$\(WASM_VERSION\)`).FindSubmatch(makefile)
	if match == nil {
		t.Fatal("Makefile 没有用 -X 写入 $(WASM_VERSION)")
	}
	cmd := exec.Command("go", "test", "-count=1", "-run", "^TestMakefileSetsLinkedVersion$",
		"-ldflags", "-X "+string(match[1])+"=v0.0.0-probe", ".")
	cmd.Env = append(os.Environ(), "GOWORK=off", linkedProbe+"=v0.0.0-probe")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Makefile 的 -X %s 没有写进版本: %v\n%s", match[1], err, out)
	}
}

func TestModuleVersion(t *testing.T) {
	t.Parallel()
	tenuto := func(version string, replace *debug.Module) *debug.BuildInfo {
		return &debug.BuildInfo{
			Main: debug.Module{Path: "example.com/server", Version: "v9.9.9"},
			Deps: []*debug.Module{{Path: modulePath, Version: version, Replace: replace}},
		}
	}
	for name, tc := range map[string]struct {
		info *debug.BuildInfo
		want string
	}{
		"dependency":       {tenuto("v1.3.0", nil), "v1.3.0"},
		"replaced by dir":  {tenuto("v1.3.0", &debug.Module{Path: "../tenuto"}), "dev"},
		"replaced by fork": {tenuto("v1.3.0", &debug.Module{Path: "example.com/fork", Version: "v1.3.1"}), "v1.3.1"},
		"source tree":      {&debug.BuildInfo{Main: debug.Module{Path: modulePath, Version: "(devel)"}}, "dev"},
		"no build info":    {nil, "dev"},
	} {
		if got := moduleVersion(tc.info); got != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
}
