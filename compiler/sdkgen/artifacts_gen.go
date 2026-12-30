package sdkgen

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/donutnomad/tenuto/compiler/artifact"
)

// generatedFile 是包唯一的生成文件。Go 忽略下划线开头的源文件，所以它与产物 _wl.gz 不同，没有前导下划线。
const generatedFile = "wl_gen.go"

// IsGeneratedFileName 判断文件名是否由生成器写出：`wl_gen.go`，以及以前带 zz_ 前缀的文件。
func IsGeneratedFileName(name string) bool {
	return name == generatedFile || strings.HasPrefix(name, "zz_")
}

// embeddedArtifact 是生成文件 embed 的一份产物与其中的 Workflow Type。
type embeddedArtifact struct {
	file  string
	types []string
}

// packageFile 渲染一个包唯一的生成文件 `wl_gen.go`：契约的桥、登记函数，以及 embed artifacts 的 Workflow 定义。
func packageFile(dir, pkgName string, contracts []Contract, artifacts []embeddedArtifact) GeneratedFile {
	contracts = slices.SortedFunc(slices.Values(contracts), func(a, b Contract) int { return strings.Compare(a.CallName, b.CallName) })
	file := GeneratedFile{Path: filepath.Join(dir, generatedFile), Content: renderBridge(dir, pkgName, contracts, artifacts)}
	for _, old := range replacedFilePaths(dir, pkgName) {
		if generatedSource(old) != nil {
			file.Replaces = append(file.Replaces, old)
		}
	}
	return file
}

// replacedFilePaths 是以前的生成器给这个包写的文件：桥，以及更早单独存放的 Workflow 定义。
func replacedFilePaths(dir, pkgName string) []string {
	return []string{filepath.Join(dir, "zz_"+pkgName+"_contract_gen.go"), filepath.Join(dir, "zz_"+pkgName+"_artifacts_gen.go")}
}

// EmbeddedArtifacts 是包的生成文件（含以前的文件名）里 //go:embed 记录、且仍在磁盘上的产物文件名。
func EmbeddedArtifacts(dir, pkgName string) []string {
	var names []string
	for _, path := range append([]string{filepath.Join(dir, generatedFile)}, replacedFilePaths(dir, pkgName)...) {
		for line := range strings.Lines(string(generatedSource(path))) {
			name, ok := strings.CutPrefix(strings.TrimSpace(line), "//go:embed ")
			if !ok || slices.Contains(names, name) {
				continue
			}
			if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
				names = append(names, name)
			}
		}
	}
	return names
}

// embeddedArtifacts 读出 EmbeddedArtifacts 各文件里的 Workflow Type；读不出来的文件当作只有一条。
func embeddedArtifacts(dir, pkgName string) []embeddedArtifact {
	var artifacts []embeddedArtifact
	for _, name := range EmbeddedArtifacts(dir, pkgName) {
		embedded := embeddedArtifact{file: name, types: []string{""}}
		if workflows, err := artifact.LoadFile(filepath.Join(dir, name)); err == nil {
			embedded.types = nil
			for _, workflow := range workflows {
				embedded.types = append(embedded.types, workflow.Workflow.Type)
			}
		}
		artifacts = append(artifacts, embedded)
	}
	return artifacts
}

// generatedSource 返回生成文件的内容；文件不存在或不是生成文件时返回 nil。
func generatedSource(path string) []byte {
	source, err := os.ReadFile(path)
	if err != nil || !IsGeneratedSource(source) {
		return nil
	}
	return source
}

// renderDefinitions 渲染 embed 与 Workflow 定义：一条 Workflow 导出 WorkflowDefinition，多条导出 WorkflowDefinitions。
func renderDefinitions(artifacts []embeddedArtifact, embedPkg, registrationPkg string) string {
	if len(artifacts) == 0 {
		return ""
	}
	var builder strings.Builder
	builder.WriteString(bridgeSection("Workflow 定义") + "\n")
	var definitions []string
	for _, embedded := range artifacts {
		builder.WriteString("//go:embed " + embedded.file + "\n")
		for _, workflowType := range embedded.types {
			fields := "FS: tenutoWorkflowArtifacts, File: " + strconv.Quote(embedded.file)
			if len(embedded.types) > 1 {
				fields += ", Type: " + strconv.Quote(workflowType)
			}
			definitions = append(definitions, "{"+fields+"}")
		}
	}
	builder.WriteString("var tenutoWorkflowArtifacts " + embedPkg + ".FS\n\n")
	definition := registrationPkg + ".Definition"
	if len(definitions) == 1 {
		builder.WriteString("func WorkflowDefinition() " + definition + " {\n\treturn " + definition + definitions[0] + "\n}\n")
		return builder.String()
	}
	builder.WriteString("func WorkflowDefinitions() []" + definition + " {\n\treturn []" + definition + "{\n\t\t" +
		strings.Join(definitions, ",\n\t\t") + ",\n\t}\n}\n")
	return builder.String()
}

// packageClauseName 读取源码的包名。
func packageClauseName(src []byte) (string, error) {
	file, err := parser.ParseFile(token.NewFileSet(), "source.go", src, parser.PackageClauseOnly)
	if err != nil {
		return "", err
	}
	return file.Name.Name, nil
}
