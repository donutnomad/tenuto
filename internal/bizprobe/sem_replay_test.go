package bizprobe

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/donutnomad/tenuto/internal/bizprobe/semtest"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
)

// 跨版本重放：几个多 Workflow Task 的场景录制成 testdata/replay，每个文件冻结录制时的 WorkflowConfig、History 与每个
// Workflow Task 的命令。之后每次提交都在当前解释器上重放这份冻结的 Program，命令序列与结果必须与录制时相同：解释器的
// 任何改动都不能改变已部署的 v1 Program 的重放。录制文件不随生成器或 golden 更新；
// go test ./internal/bizprobe -run TestReplayRecordedHistories -record 只录制还没有文件的场景，不覆盖已有录制。

const replayDir = "testdata/replay"

var record = flag.Bool("record", false, "record replay scenarios that have no file in testdata/replay yet")

type recordedHistory struct {
	// Workflow 是录制时生成的 WorkflowConfig，按 Worker 读取配置的方式（encoding/json）解码。
	Workflow json.RawMessage `json:"workflow"`
	Events   []history.Event `json:"events"`
	Tasks    []recordedTask  `json:"tasks"`
}

// recordedTask 是一个 Workflow Task：Through 之前（含）的事件是它看到的 History，Committed 是它完成后写入的事件数，
// Commands 是 semtest.EncodeCommands 的结果（只含决定行为的字段）。
type recordedTask struct {
	Through   int64           `json:"through"`
	Committed int             `json:"committed"`
	Commands  json.RawMessage `json:"commands"`
	Outcome   string          `json:"outcome"`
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
	// Update 在首个 Workflow Task 之前到达（UpdateWithStart），由 v1.2.7 录制。
	{"cron-reconfigure", "BizReconfigureLoop", `{"ID": "cron"}`, func(w *bizWorld) {
		w.update("reconfigure", "u1", `{"Qty": 1}`)
		w.wft()
		w.complete("plan", 0, `{"Status": "sleep"}`)
		w.wft()
		w.complete("plan", 0, `{"Status": "sleep"}`)
		w.wft()
		w.fireTimers()
		w.wft()
		w.complete("plan", 0, `{"Status": "sleep"}`)
		w.wft()
		w.update("reconfigure", "u2", `{"Qty": 2}`)
		w.wft()
		w.complete("plan", 0, `{"Done": true}`)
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

// recordScenario 用当前生成器的 Program 驱动场景，返回录制的 History。
func recordScenario(t *testing.T, name, workflow, input string, drive func(w *bizWorld)) recordedHistory {
	t.Helper()
	w := newBizWorld(t, workflow, input)
	drive(w)
	if !w.done {
		t.Fatalf("%s: 场景没有走到终态：%s", name, w.outcome())
	}
	config, err := json.Marshal(w.wf)
	if err != nil {
		t.Fatal(err)
	}
	rec := recordedHistory{Workflow: config, Events: w.events}
	for _, b := range w.batches {
		rec.Tasks = append(rec.Tasks, recordedTask{Through: b.through, Committed: len(b.committed),
			Commands: json.RawMessage(semtest.EncodeCommands(b.commands)), Outcome: semtest.Outcome(b.commands, b.coldErr)})
	}
	return rec
}

// TestReplayRecordedHistories：录制的 History 在当前解释器上冷重放（每个 Workflow Task 新建执行器）与 sticky 会话逐批激活，
// 每个 Workflow Task 的命令与结果与录制时相同。
func TestReplayRecordedHistories(t *testing.T) {
	t.Parallel()
	for _, sc := range replayScenarios {
		path := filepath.Join(replayDir, sc.name+".json")
		raw, err := os.ReadFile(path)
		if os.IsNotExist(err) && *record {
			encoded, err := json.MarshalIndent(recordScenario(t, sc.name, sc.workflow, sc.input, sc.drive), "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(replayDir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, append(encoded, '\n'), 0o644); err != nil {
				t.Fatal(err)
			}
			t.Logf("录制 %s", path)
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v（新场景运行 -record 录制）", sc.name, err)
		}
		var rec recordedHistory
		// 事件按存储读回的方式解码（jsonvalue：整数是 int64）。
		if err := jsonvalue.Unmarshal(raw, &rec); err != nil {
			t.Fatal(err)
		}
		var wf program.WorkflowConfig
		if err := json.Unmarshal(rec.Workflow, &wf); err != nil {
			t.Fatal(err)
		}
		replayCold(t, sc.name, &wf, rec)
		replaySticky(t, sc.name, &wf, rec)
	}
}

func compact(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		t.Fatal(err)
	}
	return semtest.CanonicalJSON(value)
}

func replayCold(t *testing.T, name string, wf *program.WorkflowConfig, rec recordedHistory) {
	t.Helper()
	for i, task := range rec.Tasks {
		commands, err := interpreter.NewWorkflowExecutor(wf, rec.Events[:task.Through]).Execute()
		if got := semtest.Outcome(commands, err); got != task.Outcome {
			t.Errorf("%s 冷重放 Workflow Task %d: 结果 = %s，录制 = %s", name, i, got, task.Outcome)
		}
		if got, want := semtest.EncodeCommands(commands), compact(t, task.Commands); got != want {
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
		if got := semtest.Outcome(act.Commands, err); got != task.Outcome {
			t.Errorf("%s sticky Workflow Task %d: 结果 = %s，录制 = %s", name, i, got, task.Outcome)
			return
		}
		if got, want := semtest.EncodeCommands(act.Commands), compact(t, task.Commands); got != want {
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
