package program

import (
	"errors"
	"strings"
	"testing"
)

// 缺少的声明一次全部报出，写签名而不是能力名。
func TestValidateCapabilitiesListsEveryMissingDeclaration(t *testing.T) {
	program := NewWLangProgram(nil)
	program.Bound = []string{"p.A", "p.A.Add(p.A) p.A", "p.B"}
	err := program.ValidateCapabilities(append(CurrentWLangCapabilities(), WorkflowTypeCapability("p.B")))
	var unsupported *UnsupportedWLangCapabilityError
	if !errors.As(err, &unsupported) || unsupported.Capability != "" || strings.Join(unsupported.Declared, "|") != "p.A|p.A.Add(p.A) p.A" {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(err.Error(), "workflow-type:") || !strings.Contains(err.Error(), "p.A.Add(p.A) p.A") {
		t.Fatalf("message = %v", err)
	}
	if err := program.ValidateCapabilities(append(CurrentWLangCapabilities(), WorkflowTypeCapabilities(program.Bound)...)); err != nil {
		t.Fatal(err)
	}
}
