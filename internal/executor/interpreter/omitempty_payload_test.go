package interpreter

import (
	"encoding/json"
	"testing"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol"
)

// Update 的返回值按 encoding/json 的 omitempty 规则编码：指针与 any 只有 nil 才省略，空 slice 与空 map 省略。
func TestUpdateResultFollowsJSONOmitEmpty(t *testing.T) {
	t.Parallel()
	type patch struct {
		Key     string            `json:"key"`
		Enabled *bool             `json:"enabled,omitempty"`
		Count   *int              `json:"count,omitempty"`
		Note    *string           `json:"note,omitempty"`
		Value   any               `json:"value,omitempty"`
		Tags    []string          `json:"tags,omitempty"`
		Labels  map[string]string `json:"labels,omitempty"`
	}
	const src = "type Patch struct {\n" +
		"	Key     string            `json:\"key\"`\n" +
		"	Enabled *bool             `json:\"enabled,omitempty\"`\n" +
		"	Count   *int              `json:\"count,omitempty\"`\n" +
		"	Note    *string           `json:\"note,omitempty\"`\n" +
		"	Value   any               `json:\"value,omitempty\"`\n" +
		"	Tags    []string          `json:\"tags,omitempty\"`\n" +
		"	Labels  map[string]string `json:\"labels,omitempty\"`\n" +
		"}\n" + `
func W(ctx workflow.Context, input map[string]any) (map[string]any, error) {
	if err := workflow.SetUpdateHandler(ctx, "u", func(ctx workflow.Context, p Patch) (Patch, error) { return p, nil }); err != nil {
		return nil, err
	}
	var s map[string]any
	_ = workflow.WaitSignal(ctx, "never").Get(ctx, &s)
	return nil, nil
}`
	inputs := []string{
		`{"key":"zeros","enabled":false,"count":0,"note":"","value":false}`,
		`{"key":"zero number","value":0}`,
		`{"key":"empty collections","tags":[],"labels":{}}`,
		`{"key":"nulls","enabled":null,"count":null,"note":null,"value":null,"tags":null,"labels":null}`,
		`{"key":"set","enabled":true,"count":3,"note":"n","value":"v","tags":["a"],"labels":{"a":"b"}}`,
	}
	for _, lang := range []string{program.WLangLanguageV1, program.WLangLanguageV2} {
		wf := compileSimWorkflowAt(t, src, lang)
		for _, input := range inputs {
			t.Run(lang+"/"+input, func(t *testing.T) {
				var native patch
				if err := json.Unmarshal([]byte(input), &native); err != nil {
					t.Fatal(err)
				}
				want, err := protocol.NewJSONPayload(native)
				if err != nil {
					t.Fatal(err)
				}
				s := newHistorySimOf(t, wf)
				s.add(acceptedArgsEvent(0, "u", "u-1", protocol.Payloads{{Encoding: protocol.PayloadEncodingJSONPlainV1, Data: []byte(input)}}))
				commands := s.wft()
				if len(commands) != 1 || commands[0].UpdateOutcome == nil || commands[0].UpdateOutcome.Success == nil {
					t.Fatalf("commands = %s", formatCommands(commands))
				}
				if got := commands[0].UpdateOutcome.Success; string(got.Data) != string(want.Data) {
					t.Fatalf("result = %s, encoding/json gives %s", got.Data, want.Data)
				}
			})
		}
	}
}
