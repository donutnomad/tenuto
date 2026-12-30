package program

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/wlang/capability"
	wlangregistry "github.com/donutnomad/wlang/registry"
	wlangtypes "github.com/donutnomad/wlang/types"
)

const (
	WLangProgramSchemaV2 = "wlang/program/v2"
	// WLangProgramSchemaV3 用于类型描述符里有 json（保留原文的不透明值）的 Program。旧版本读不了它的类型表，
	// 所以换 schema 让旧 Server 与旧 Worker 明确拒绝；其余 Program 仍是 v2。
	WLangProgramSchemaV3              = "wlang/program/v3"
	WLangLanguageV1                   = "wflang/v1"
	WLangLanguageV2                   = "wflang/v2"
	WLangHandlerABISchemaV1           = "workflow/update-handler-abi/v1"
	WLangProgramV2Capability          = "wlang-program-schema:wlang/program/v2"
	WLangProgramV3Capability          = "wlang-program-schema:wlang/program/v3"
	WLangTypeDescriptorV1Capability   = "wlang-type-descriptor-v1"
	WLangUpdateHandlerABIV1Capability = "wlang-update-handler-abi-v1"
	// WLangSemanticsV2Capability 声明 Worker 的解释器实现 wflang/v2 的值语义。只有 v2 Program 要求它；
	// v1 Program 不新增任何要求，滚动升级期间尚未升级的 Worker 继续领取 v1 任务。
	WLangSemanticsV2Capability = "wflang-semantics:v2"
)

// WorkflowTypeCapabilities 返回登记了 bound 里这些声明的进程要声明的能力。
func WorkflowTypeCapabilities(bound []string) []string {
	out := make([]string, len(bound))
	for i, signature := range bound {
		out[i] = WorkflowTypeCapability(signature)
	}
	return out
}

type WLangTypeDescriptor = wlangtypes.TypeDescriptor

// WLangEntryDescriptor 描述 workflow 入口的类型边界：入参绑哪个变量名、
// 业务入参与业务返回值各自的 type descriptor ID。
//
// Input/Output 存的是 Types 这个 map 的 **key**（descriptor ID），不是
// types.Value.TypeName() 那种 LanguageName——两者不相等，需要比较时用
// registry.DescriptorID() 转换。指针入参的 ID 带 "*" 前缀。
//
// Input/Output 为空表示该侧不做 typed 绑定，走 map[string]any 路径：
// error-only 返回、map[string]any 入参、无名/多名形参都属于这种情况。
type WLangEntryDescriptor struct {
	// InputVar 是 Go 形参名，入口有可引用的形参时总是填写（typed 与 map[string]any 都填）。
	// 翻译产物的 body 直接按该名字引用入口参数，所以 engine 必须用这个名字绑定入参，不能自己另起一个。
	InputVar string `json:"input_var,omitempty"`
	Input    string `json:"input,omitempty"`
	Output   string `json:"output,omitempty"`
}

// WLangProgram 是 Workflow 的 WLang 程序产物：语句、import 表、类型描述符与入口类型边界。
type WLangProgram struct {
	Schema  string                         `json:"schema,omitempty"`
	Lang    string                         `json:"lang,omitempty"`
	Program []any                          `json:"program"`
	Imports map[string]string              `json:"imports,omitempty"`
	Types   map[string]WLangTypeDescriptor `json:"types,omitempty"`
	// Entry 必须用 omitzero 而非 omitempty：它是 struct，omitempty 对 struct
	// **不生效**（Go 1.24 前 struct 永不被 omit），会让每个非 typed artifact
	// 平白多出一个 "entry":{} 噪音字段；配置的内容版本按序列化结果计算，
	// 噪音字段会让无关的 artifact 也产生新版本。
	// 同 store.go 的 EnqueuedAt 先例。
	Entry            WLangEntryDescriptor `json:"entry,omitzero"`
	HandlerABISchema string               `json:"handler_abi_schema,omitempty"`
	// Bound 是执行这个 Program 的进程要登记过的声明类型：类型 ID 与用到的方法、函数的签名文本，排好序。
	Bound []string `json:"bound,omitempty"`
}

// WorkflowTypeCapability 是 Bound 里一条声明对应的能力名。能力随每次领取任务放在请求头里，所以用签名文本的哈希。
func WorkflowTypeCapability(signature string) string {
	sum := sha256.Sum256([]byte(signature))
	return "workflow-type:" + hex.EncodeToString(sum[:8])
}

// NewWLangProgram 用当前 schema、语言和 handler ABI 封装一段 wlang 语句。
func NewWLangProgram(stmts []any) WLangProgram {
	return WLangProgram{
		Schema:           WLangProgramSchemaV2,
		Lang:             WLangLanguageV1,
		Program:          stmts,
		HandlerABISchema: WLangHandlerABISchemaV1,
	}
}

func (p WLangProgram) RequiredCapabilities() []string {
	schema := "wlang-program-schema:" + p.Schema
	if p.Schema != WLangProgramSchemaV2 && p.Schema != WLangProgramSchemaV3 {
		return []string{schema}
	}
	required := []string{schema, WLangTypeDescriptorV1Capability, WLangUpdateHandlerABIV1Capability}
	if p.Lang == WLangLanguageV2 {
		required = append(required, WLangSemanticsV2Capability)
	}
	for _, signature := range p.Bound {
		required = append(required, WorkflowTypeCapability(signature))
	}
	return required
}

// CurrentWLangCapabilities 是当前构建的 Worker 支持的 wlang 能力：含 wflang/v2 的语义级别。
func CurrentWLangCapabilities() []string {
	return []string{WLangProgramV2Capability, WLangProgramV3Capability, WLangTypeDescriptorV1Capability, WLangUpdateHandlerABIV1Capability, WLangSemanticsV2Capability}
}

type UnsupportedWLangCapabilityError struct {
	// Capability 是缺少的语言能力；只缺声明类型时为空。
	Capability string
	// Declared 是缺少的全部声明类型与签名文本。
	Declared []string
}

func (e *UnsupportedWLangCapabilityError) Error() string {
	var parts []string
	if e.Capability != "" {
		parts = append(parts, fmt.Sprintf("workflow worker does not support required capability %q", e.Capability))
	}
	if len(e.Declared) > 0 {
		parts = append(parts, "this process has not registered these declared types (app.WithTypes, worker.Options.WorkflowTypes): "+strings.Join(e.Declared, "; "))
	}
	return strings.Join(parts, "; ")
}

// Is 把它归为请求引起的失败：程序要求的能力超出 Worker 的声明。
func (e *UnsupportedWLangCapabilityError) Is(target error) bool {
	return target == protocol.ErrInvalidRequest
}

// ValidateCapabilities 一次列出缺少的全部声明类型：逐个报告要部署多次才能补齐。
func (p WLangProgram) ValidateCapabilities(supported []string) error {
	set := make(map[string]struct{}, len(supported))
	for _, capability := range supported {
		set[capability] = struct{}{}
	}
	missing := &UnsupportedWLangCapabilityError{}
	language := p
	language.Bound = nil
	for _, required := range language.RequiredCapabilities() {
		if _, ok := set[required]; !ok && missing.Capability == "" {
			missing.Capability = required
		}
	}
	for _, signature := range p.Bound {
		if _, ok := set[WorkflowTypeCapability(signature)]; !ok {
			missing.Declared = append(missing.Declared, signature)
		}
	}
	if missing.Capability == "" && len(missing.Declared) == 0 {
		return nil
	}
	return missing
}

// ValidateArtifact 是注册与存储路径的校验：接受 wflang/v1 与 wflang/v2，descriptor 按程序的语义级别绑定。
func (p WLangProgram) ValidateArtifact() error {
	if len(p.Program) == 0 {
		return protocol.InvalidRequestf("wlang program is empty")
	}
	if p.Schema != WLangProgramSchemaV2 && p.Schema != WLangProgramSchemaV3 {
		return protocol.InvalidRequestf("unsupported wlang program schema %q", p.Schema)
	}
	if p.Lang != WLangLanguageV1 && p.Lang != WLangLanguageV2 {
		return protocol.InvalidRequestf("wlang program %s requires language %q or %q, got %q", p.Schema, WLangLanguageV1, WLangLanguageV2, p.Lang)
	}
	if p.HandlerABISchema != WLangHandlerABISchemaV1 {
		return protocol.InvalidRequestf("wlang program %s requires handler ABI schema %q, got %q", p.Schema, WLangHandlerABISchemaV1, p.HandlerABISchema)
	}
	descriptors := make(map[string]wlangtypes.TypeDescriptor, len(p.Types))
	for id, descriptor := range p.Types {
		if descriptor.Fingerprint == "" {
			return protocol.InvalidRequestf("wlang type descriptor %q has empty fingerprint", id)
		}
		descriptors[id] = descriptor
	}
	registry := wlangregistry.New()
	if err := registry.BindDescriptorsAt(capability.LevelOf(p.Lang), descriptors); err != nil {
		return protocol.InvalidRequestf("validate wlang type descriptors: %w", err)
	}
	if registry.UsesJSON() && p.Schema != WLangProgramSchemaV3 {
		return protocol.InvalidRequestf("wlang type descriptors use json, which requires program schema %s", WLangProgramSchemaV3)
	}
	return p.validateEntry()
}

// validateEntry 校验 entry 指向的 descriptor 确实存在。
//
// 零值 Entry 一律放行：无入参、纯 error 返回的 workflow 没有 entry metadata。
// 规则是「填了就必须有效」，不是「必须填」。
func (p WLangProgram) validateEntry() error {
	// 有 Input 必须有 InputVar：只有类型没有变量名，engine 不知道绑到哪。
	// 只有 InputVar 表示 map[string]any 入参，按原样绑定。
	if p.Entry.Input != "" && p.Entry.InputVar == "" {
		return protocol.InvalidRequestf("wlang entry input %q has no input_var", p.Entry.Input)
	}
	for _, ref := range []struct{ field, id string }{
		{"input", p.Entry.Input},
		{"output", p.Entry.Output},
	} {
		if ref.id == "" {
			continue
		}
		if _, ok := p.Types[ref.id]; !ok {
			return protocol.InvalidRequestf("wlang entry %s %q has no type descriptor", ref.field, ref.id)
		}
	}
	return nil
}
