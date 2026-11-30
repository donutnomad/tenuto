package bizprobe

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
)

// 跨版本重放：选几个多 Workflow Task 的场景，用 golden Program 录制 History 与每个 Workflow Task 的命令
// （testdata/replay），之后每次提交都在当前解释器上用同一份 golden Program 重放，命令序列与结果必须与录制时相同。
// 解释器的任何改动都不能改变已部署的 v1 Program 的重放。录制：go test ./internal/bizprobe -run TestReplayRecordedHistories -update。

const replayDir = "testdata/replay"

type recordedHistory struct {
	Workflow string          `json:"workflow"`
	Version  string          `json:"version"` // 录制时 golden Program 的内容版本
	Events   []history.Event `json:"events"`
	Tasks    []recordedTask  `json:"tasks"`
}

// recordedTask 是一个 Workflow Task：Through 之前（含）的事件是它看到的 History，Committed 是它完成后写入的事件数。
type recordedTask struct {
	Through   int64           `json:"through"`
	Committed int             `json:"committed"`
	Commands  json.RawMessage `json:"commands"`
	Error     string          `json:"error,omitempty"`
}

var replayScenarios = []struct {
	name, workflow, input string
	drive                 func(w *bizWorld)
}{
	{"saga-compensate", "BizSaga", `{"ID": "o1", "Amount": 100}`, func(w *bizWorld) {
		w.wft()
		w.complete("reserve", 0, `{"ID": "r-1"}`)
		w.wft()
		w.fail("charge", 0, "card declined", "Declined", true)
		w.wft()
		w.complete("release", 0, `{}`)
		w.wft()
	}},
	{"poll-timers", "BizPoll", `{"ID": "job"}`, func(w *bizWorld) {
		w.wft()
		w.complete("poll", 0, `{"Status": "running"}`)
		w.wft()
		w.fireTimers()
		w.wft()
		w.fail("poll", 0, "flaky", "Transient", false)
		w.wft()
		w.fireTimers()
		w.wft()
		w.complete("poll", 0, `{"Done": true, "Status": "done"}`)
		w.wft()
	}},
	{"approvals-signals", "BizApprovalDeadline", `{"Need": 2}`, func(w *bizWorld) {
		w.wft()
		w.signal("approve", `{"User": "u1", "OK": true}`)
		w.wft()
		w.fireTimers()
		w.wft()
	}},
	{"cart-updates", "BizCartFlow", `{}`, func(w *bizWorld) {
		w.wft()
		w.update("add", "u1", `{"SKU": "a", "Qty": 2}`)
		w.update("add", "u2", `{"SKU": "b", "Qty": 1}`)
		w.update("add", "u3", `{"SKU": "z", "Qty": 0}`)
		w.wft()
		w.update("checkout", "u4", "")
		w.wft()
	}},
	{"child-aggregate", "BizChildAgg", `{"Regions": ["eu", "us"]}`, func(w *bizWorld) {
		w.wft()
		ids := []string{}
		for id := range w.child {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		w.completeChild(ids[0], `{"Status": "done", "Tags": ["t1"]}`)
		w.completeChild(ids[1], `{"Status": "running", "Tags": null}`)
		w.wft()
	}},
	{"quote-race", "BizQuoteRace", `{"ID": "q"}`, func(w *bizWorld) {
		w.wft()
		w.complete("quoteB", 0, `{"Amount": 90}`)
		w.wft()
		w.complete("quoteA", 0, `{"Amount": 80}`)
		w.wft()
	}},
}

// encodeCommands 编码一个 Workflow Task 的命令；没有命令（nil 或空）一律编码成 []。
func encodeCommands(t *testing.T, commands []history.Command) json.RawMessage {
	t.Helper()
	if commands == nil {
		commands = []history.Command{}
	}
	encoded, err := json.Marshal(commands)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func compactJSON(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// recordScenario 用 golden Program 驱动场景，返回录制的 History。
func recordScenario(t *testing.T, name, workflow, input string, drive func(w *bizWorld)) recordedHistory {
	t.Helper()
	w := newBizWorld(t, workflow, input)
	w.wf = loadGoldenWorkflow(t, workflow)
	drive(w)
	if !w.done {
		t.Fatalf("%s: 场景没有走到终态：%s", name, w.outcome())
	}
	version, err := program.WorkflowConfigVersion(w.wf)
	if err != nil {
		t.Fatal(err)
	}
	rec := recordedHistory{Workflow: workflow, Version: version, Events: w.events}
	for _, b := range w.batches {
		rec.Tasks = append(rec.Tasks, recordedTask{Through: b.through, Committed: len(b.committed), Commands: encodeCommands(t, b.commands), Error: errText(b.coldErr)})
	}
	return rec
}

// TestReplayRecordedHistories：录制的 History 在当前解释器上冷重放（每个 Workflow Task 新建执行器）与 sticky 会话逐批激活，
// 每个 Workflow Task 的命令与录制时逐字节相同。
func TestReplayRecordedHistories(t *testing.T) {
	for _, sc := range replayScenarios {
		path := filepath.Join(replayDir, sc.name+".json")
		if *update {
			rec := recordScenario(t, sc.name, sc.workflow, sc.input, sc.drive)
			encoded, err := json.MarshalIndent(rec, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(replayDir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, append(encoded, '\n'), 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%s: %v（运行 -update 录制）", sc.name, err)
		}
		var rec recordedHistory
		// 事件按存储读回的方式解码（jsonvalue：整数是 int64）。
		if err := jsonvalue.Unmarshal(raw, &rec); err != nil {
			t.Fatal(err)
		}
		wf := loadGoldenWorkflow(t, rec.Workflow)
		if version, err := program.WorkflowConfigVersion(wf); err != nil || version != rec.Version {
			t.Fatalf("%s: golden Program 的内容版本 %s 与录制时的 %s 不同（%v）：golden 更新后重新录制", sc.name, version, rec.Version, err)
		}
		replayCold(t, sc.name, wf, rec)
		replaySticky(t, sc.name, wf, rec)
	}
}

func replayCold(t *testing.T, name string, wf *program.WorkflowConfig, rec recordedHistory) {
	t.Helper()
	for i, task := range rec.Tasks {
		commands, err := interpreter.NewWorkflowExecutor(wf, rec.Events[:task.Through]).Execute()
		if got := errText(err); got != task.Error {
			t.Errorf("%s 冷重放 Workflow Task %d: 错误 = %q，录制 = %q", name, i, got, task.Error)
			continue
		}
		if got, want := compactJSON(t, encodeCommands(t, commands)), compactJSON(t, task.Commands); got != want {
			t.Errorf("%s 冷重放 Workflow Task %d 命令不同:\n  重放 = %s\n  录制 = %s", name, i, got, want)
		}
	}
}

func replaySticky(t *testing.T, name string, wf *program.WorkflowConfig, rec recordedHistory) {
	t.Helper()
	session := interpreter.NewExecutionSession(context.Background(), wf, 1)
	defer session.Close()
	if _, err := session.Restore(context.Background(), interpreter.NewSliceHistoryIterator(nil)); err != nil {
		t.Fatal(err)
	}
	var cursor int64
	for i, task := range rec.Tasks {
		act, err := session.Activate(context.Background(), history.WorkflowActivation{
			ActivationID: fmt.Sprint("a", i), ExecutionGeneration: 1, Events: rec.Events[cursor:task.Through], ThroughEventID: task.Through,
		})
		if got := errText(err); got != task.Error {
			t.Errorf("%s sticky Workflow Task %d: 错误 = %q，录制 = %q", name, i, got, task.Error)
			return
		}
		if got, want := compactJSON(t, encodeCommands(t, act.Commands)), compactJSON(t, task.Commands); got != want {
			t.Errorf("%s sticky Workflow Task %d 命令不同:\n  重放 = %s\n  录制 = %s", name, i, got, want)
			return
		}
		if task.Committed == 0 {
			return
		}
		committedThrough := task.Through + int64(task.Committed)
		if err := session.Commit(history.WorkflowTaskCompletionAck{Accepted: true, CommittedThroughEventID: committedThrough,
			CommittedEvents: rec.Events[task.Through:committedThrough], ActivationID: act.ActivationID, CommandDigest: act.CommandDigest, ExecutionGeneration: 1}); err != nil {
			t.Errorf("%s sticky Workflow Task %d commit: %v", name, i, err)
			return
		}
		cursor = committedThrough
	}
}
