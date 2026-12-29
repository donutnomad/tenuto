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

// packageFile 渲染一个包唯一的生成文件 `zz_<pkg>_contract_gen.go`：契约的桥、登记函数，以及 embed artifacts 的 Workflow 定义。
func packageFile(dir, pkgName string, contracts []Contract, artifacts []string) GeneratedFile {
	contracts = slices.SortedFunc(slices.Values(contracts), func(a, b Contract) int { return strings.Compare(a.CallName, b.CallName) })
	file := GeneratedFile{Path: packageFilePath(dir, pkgName), Content: renderBridge(dir, pkgName, contracts, artifacts)}
	if old := separateArtifactsPath(dir, pkgName); generatedSource(old) != nil {
		file.Replaces = old
	}
	return file
}

func packageFilePath(dir, pkgName string) string {
	return filepath.Join(dir, "zz_"+pkgName+"_contract_gen.go")
}

// separateArtifactsPath 是以前单独存放 embed 与 Workflow 定义的生成文件。
func separateArtifactsPath(dir, pkgName string) string {
	return filepath.Join(dir, "zz_"+pkgName+"_artifacts_gen.go")
}

// EmbeddedArtifacts 是包的生成文件里 //go:embed 记录、且仍在磁盘上的产物文件名。
func EmbeddedArtifacts(dir, pkgName string) []string {
	var names []string
	for _, path := range []string{packageFilePath(dir, pkgName), separateArtifactsPath(dir, pkgName)} {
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

// generatedSource 返回生成文件的内容；文件不存在或不是生成文件时返回 nil。
func generatedSource(path string) []byte {
	source, err := os.ReadFile(path)
	if err != nil || !IsGeneratedSource(source) {
		return nil
	}
	return source
}

// renderDefinitions 渲染 embed 与 Workflow 定义：只有 workflow.json 时导出 WorkflowDefinition，其余导出 WorkflowDefinitions。
func renderDefinitions(artifacts []string, embedPkg, registrationPkg string) string {
	if len(artifacts) == 0 {
		return ""
	}
	var builder strings.Builder
	builder.WriteString(bridgeSection("Workflow 定义") + "\n")
	for _, name := range artifacts {
		builder.WriteString("//go:embed " + name + "\n")
	}
	builder.WriteString("var tenutoWorkflowArtifacts " + embedPkg + ".FS\n\n")
	definition := registrationPkg + ".Definition"
	if name := artifacts[0]; len(artifacts) == 1 && strings.TrimSuffix(name, ".gz") == artifact.WorkflowFile {
		fields := "FS: tenutoWorkflowArtifacts"
		// Definition.File 为空时读 workflow.json，其余文件名需要写明。
		if name != artifact.WorkflowFile {
			fields += ", File: " + strconv.Quote(name)
		}
		builder.WriteString("func WorkflowDefinition() " + definition + " {\n\treturn " + definition + "{" + fields + "}\n}\n")
		return builder.String()
	}
	builder.WriteString("func WorkflowDefinitions() []" + definition + " {\n\treturn []" + definition + "{\n")
	for _, name := range artifacts {
		builder.WriteString("\t\t{FS: tenutoWorkflowArtifacts, File: " + strconv.Quote(name) + "},\n")
	}
	builder.WriteString("\t}\n}\n")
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
