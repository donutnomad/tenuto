package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// 每条规则各有该报与不该报的文件；want 是每处违反的开头。
func TestRepoRules(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		run   func(repo) ([]string, error)
		files map[string]string
		want  []string
	}{
		"gofmt": {checkGofmt, map[string]string{
			"a.go": "package a\n\nvar  x = 1\n", "b.go": "package b\n", "c.go": "package", "d.txt": "var  x",
		}, []string{"a.go: ", "c.go: "}},
		"go:generate": {checkGenerateDirectives, map[string]string{
			"server/cmd/tenuto-server/main.go": "//go:generate x\npackage main\n",
			"examples/shop/a.go":               "//go:generate x\npackage a\n",
			"sdk/a.go":                         "package a\n\n//go:generate x\n",
		}, []string{"sdk/a.go:3: "}},
		"collation": {checkCollation, map[string]string{
			"server/infra/sql/a.sql": "CREATE TABLE a (id int) COLLATE=utf8mb4_0900_bin;\n\ncreate table b (id int);\nCREATE TABLE c (id int) COLLATE=utf8mb4_bin;\n",
		}, []string{"server/infra/sql/a.sql:3: ", "server/infra/sql/a.sql:4: "}},
		"doc identifiers": {checkDocIdentifiers, map[string]string{
			"sdk/client/a.go":       "package client\n\ntype Client interface{ Start() }\n\ntype Options struct{ HostPort string }\n\nconst ErrA = 1\n",
			"sdk/client/a_test.go":  "package client\n\nfunc OnlyInTests() {}\n",
			"docs/a.md":             "`client.Options`、`client.Start`、`client.HostPort`、`client.Err*`\n`client.Gone`\n`client.OnlyInTests`\n`client.None*`\nexample.com/client.Gone\n",
			"docs/reviews/old.md":   "`client.Gone`\n",
			"docs/examples/code.go": "package x // client.Gone\n",
		}, []string{"docs/a.md:2: ", "docs/a.md:3: ", "docs/a.md:4: "}},
		"console json": {checkConsoleJSON, map[string]string{
			"console/src/lib/json.ts":   "return JSON.parse(text)\n",
			"console/src/a.tsx":         "  JSON.parse(text)\nconst v = JSON.parse(text)\nawait response.json()\nx = JSON.parse(t) // lint:allow consolejson 只有短字段\n",
			"console/src/lib/a.test.ts": "const v = JSON.parse(text)\n",
		}, []string{"console/src/a.tsx:2: ", "console/src/a.tsx:3: "}},
		"schedule test clock": {checkScheduleTestClock, map[string]string{
			"server/biz/usecase/schedules/a_test.go": "due := testNow.Add(-time.Minute)\ndue := time.Now().Add(-time.Minute)\nNewUseCase(store, firer, systemclock.Clock{})\n",
			"server/biz/usecase/schedules/a.go":      "now := time.Now()\n",
			"server/integration/a_test.go":           "deadline := time.Now()\n",
		}, []string{"server/biz/usecase/schedules/a_test.go:2: ", "server/biz/usecase/schedules/a_test.go:3: "}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := repo{root: t.TempDir()}
			for file, text := range tc.files {
				full := filepath.Join(r.root, file)
				if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(full, []byte(text), 0o644); err != nil {
					t.Fatal(err)
				}
				r.files = append(r.files, file)
			}
			slices.Sort(r.files)
			got, err := tc.run(r)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.EqualFunc(got, tc.want, strings.HasPrefix) {
				t.Fatalf("got %q\nwant %q", got, tc.want)
			}
		})
	}
}

func TestCheckCommit(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		message string
		files   string
		want    []string
	}{
		"fix with test":        {"fix: a", "sdk/a.go sdk/a_test.go", nil},
		"fix with golden file": {"fix(gen)!: a", "compiler/a.go compiler/testdata/a.json", nil},
		"fix without test":     {"fix: a", "sdk/a.go docs/a.md", []string{"修复没有带回归测试"}},
		"console fix":          {"fix: a", "console/src/a.tsx", []string{"修复没有带回归测试"}},
		"fix in docs only":     {"fix: a", "docs/a.md docs/examples/x/a.go", nil},
		"fix explained":        {"fix: a\n\nLint-Skip: fix-test only the log level changes", "sdk/a.go", nil},
		"no reason":            {"fix: a\n\nLint-Skip: fix-test", "sdk/a.go", []string{"修复没有带回归测试"}},
		"feature":              {"feat: a", "sdk/a.go docs/a.md docs/skills/tenuto/SKILL.md", nil},
		"feature, no skill":    {"feat!: a", "sdk/a.go docs/a.md", []string{"新功能要在同一次提交里更新"}},
		"feature, no guide":    {"feat: a", "sdk/a.go docs/skills/tenuto/SKILL.md", []string{"新功能要在同一次提交里更新"}},
		"other types":          {"perf: a → b", "sdk/a.go", nil},
		"chinese":              {"修复 a", "sdk/a.go", []string{"提交说明用英文"}},
		"revert of chinese":    {"Revert \"修复 a\"\n\nLint-Skip: english the reverted subject", "sdk/a.go", nil},
	} {
		if got := checkCommit(tc.message, strings.Fields(tc.files)); !slices.EqualFunc(got, tc.want, strings.HasPrefix) {
			t.Errorf("%s: got %q, want %q", name, got, tc.want)
		}
	}
}
