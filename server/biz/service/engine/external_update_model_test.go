package engine

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/program/programtest"
	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/server/biz/domain/execution"
	"github.com/donutnomad/tenuto/server/infra/memory"
)

// ============================================
// 外部 Update 的模型测试
// ============================================
// 随机交错外部调用方（共享或缺省 UpdateID）、客户端 Update（同一个或不同的 UpdateID）、Reset（base 或 current，最后一个或
// 第一个 Workflow Task，排除或不排除 update）、Terminate（含 reason "reset"）、实体完成 Update / 结束 / Continue-As-New、
// 启动新 Run、扫描器晚到的观察。等待 goroutine 停掉（StopLongPolls），外部操作只在快路径（发起时）与显式的扫描步推进，
// 同一个种子的序列可重放。
//
// 模型独立记录每一次接受（token）：调用方或客户端在某个 Run 上第一次接受一个 UpdateID 时新建 token，之后同一个 Run 上同一个
// UpdateID 的请求加入它；Reset 出的新 Run 上出现的每个 UpdateID 继承 base 上的 token（保留的 History 或重新应用都是 base
// 那条接受的副本）。不变式：
//   - 调用方的结果只来自它加入的那次接受：结果 Run 上这个 UpdateID 的 token 等于调用方的 token；成功结果的载荷是这个 Run
//     的 Handler 写的；失败只能是这个 Run 结束带来的 AcceptedUpdateCompletedWorkflow。
//   - 没有模型之外的接受：扫描器的重试不在任何 Run 上再接受一次（同一次操作不被两个 Run 各自接受）。
//   - 不悬挂：目标都处理完 Update 之后，每个调用方都拿到结果。
//   - 按 Workflow ID 寻址的 Signal（链上一直有运行中的 Run，执行者读 current 指针之后目标可能随即 continue-as-new 或被
//     Reset）投递到结果记下的 Run 上恰好一次，不会得到 ExternalWorkflowClosed。
// ============================================

const (
	modelEntity = "model-entity"
	modelCaller = "model-caller"
	modelSeeds  = 300
	modelSteps  = 24
)

type modelCallerOp struct {
	runID     string
	initiated int64
	updateID  string
	token     int
}

// modelRaceManager 在执行者读到实体的 current 指针之后跑 hook 一次（armed 时）：模拟两次读之间目标换了 Run。
type modelRaceManager struct {
	execution.ExecutionManager
	armed atomic.Bool
	hook  func()
}

func (m *modelRaceManager) GetCurrentRunID(namespace, workflowID string) (string, error) {
	id, err := m.ExecutionManager.GetCurrentRunID(namespace, workflowID)
	if workflowID == modelEntity && m.armed.CompareAndSwap(true, false) {
		m.hook()
	}
	return id, err
}

type externalUpdateModel struct {
	t       *testing.T
	srv     *Server
	race    *modelRaceManager
	mgr     *memory.ExecutionManager
	rnd     *rand.Rand
	log     []string
	runs    []string                  // 实体的全部 Run，按出现顺序
	tokens  map[string]map[string]int // run → UpdateID → token
	callers []*modelCallerOp
	next    int
	clients int
}

func newExternalUpdateModel(t *testing.T, seed int64) *externalUpdateModel {
	mgr := memory.NewExecutionManager()
	race := &modelRaceManager{ExecutionManager: mgr}
	srv := assembleServer(race, newTestTaskQueue(), newTestTaskQueue())
	t.Cleanup(srv.Stop)
	m := &externalUpdateModel{t: t, srv: srv, race: race, mgr: mgr, rnd: rand.New(rand.NewSource(seed)), tokens: map[string]map[string]int{}}
	registerNoopType(t, srv, modelCaller)
	run1 := startReconcileTestRun(t, srv, &program.WorkflowConfig{Type: modelEntity, Program: programtest.Noop()})
	completeWFTWithCommands(t, srv, mgr, run1) // 第一个 Reset 点
	srv.StopLongPolls()
	m.addRun(run1)
	return m
}

func (m *externalUpdateModel) fail(format string, args ...any) {
	m.t.Helper()
	m.t.Fatalf("%s\nsteps:\n  %s", fmt.Sprintf(format, args...), strings.Join(m.log, "\n  "))
}

func (m *externalUpdateModel) addRun(runID string) {
	if runID == "" {
		return
	}
	if _, ok := m.tokens[runID]; !ok {
		m.tokens[runID] = map[string]int{}
		m.runs = append(m.runs, runID)
	}
}

func (m *externalUpdateModel) current() string {
	runID, err := m.mgr.GetCurrentRunID(protocol.DefaultNamespace, modelEntity)
	if err != nil {
		return ""
	}
	return runID
}

func (m *externalUpdateModel) running(runID string) bool {
	run, err := m.mgr.Get(runID)
	return err == nil && !history.IsTerminalStatus(run.Status)
}

func (m *externalUpdateModel) events(runID string) []history.Event {
	events, err := m.mgr.GetEvents(runID)
	if err != nil {
		m.fail("events of %s: %v", runID, err)
	}
	return events
}

// accepted 是 runID 上接受过的 UpdateID。
func (m *externalUpdateModel) accepted(runID string) []string {
	var ids []string
	for _, event := range m.events(runID) {
		if event.WorkflowUpdateAccepted != nil {
			ids = append(ids, event.WorkflowUpdateAccepted.UpdateID)
		}
	}
	return ids
}

// sync 把新出现的 Run 记进模型，核对每个 Run 上的接受都有 token：fresh 列出这一步允许新建的接受（UpdateID → token），
// 其余没有 token 的接受是模型之外的接受。
func (m *externalUpdateModel) sync(fresh map[string]int) {
	m.t.Helper()
	m.addRun(m.current())
	for _, runID := range m.runs {
		completed := map[string]bool{}
		for _, event := range m.events(runID) {
			if c := event.WorkflowUpdateCompleted; c != nil {
				if completed[c.UpdateID] {
					m.fail("run %s completed update %s twice", runID, c.UpdateID)
				}
				completed[c.UpdateID] = true
			}
		}
		seen := map[string]bool{}
		for _, updateID := range m.accepted(runID) {
			if seen[updateID] {
				m.fail("run %s accepted update %s twice", runID, updateID)
			}
			seen[updateID] = true
			if _, ok := m.tokens[runID][updateID]; ok {
				continue
			}
			token, ok := fresh[updateID]
			if !ok {
				m.fail("run %s accepted update %s outside the model (a retry accepted the operation again)", runID, updateID)
			}
			delete(fresh, updateID)
			m.tokens[runID][updateID] = token
		}
	}
}

func (m *externalUpdateModel) newToken() int {
	m.next++
	return m.next
}

// callerUWS 起一个调用方 Run，发出 UpdateWithStartWorkflow，等快路径接受并绑定（或直接写回结果）。
func (m *externalUpdateModel) callerUWS(shared bool) {
	m.t.Helper()
	updateID := ""
	if shared {
		updateID = "shared"
	}
	callerRunID, err := startedRunID(m.srv.StartWorkflow(context.Background(), "", modelCaller, fmt.Sprintf("caller-%d", len(m.callers)), "", nil))
	if err != nil {
		m.fail("start caller: %v", err)
	}
	before := m.current()
	completeWFTWithCommands(m.t, m.srv, m.mgr, callerRunID, updateWithStartCommand("#ext1", modelEntity, modelEntity, "acquire", updateID))
	op := &modelCallerOp{runID: callerRunID, updateID: updateID}
	if op.updateID == "" {
		op.updateID = execution.ExternalUpdateID(callerRunID, "#ext1")
	}
	for _, event := range m.events(callerRunID) {
		if event.ExternalWorkflowUpdateInitiated != nil {
			op.initiated = event.ID
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	var bound string
	for {
		state, err := m.mgr.GetWorkflowExecutionState(callerRunID)
		if err != nil {
			m.fail("caller state: %v", err)
		}
		bound = execution.ExternalTargetRunID(state, op.initiated)
		if bound != "" || m.result(op) != nil {
			break
		}
		if time.Now().After(deadline) {
			m.fail("caller %s never bound or got a result", callerRunID)
		}
		time.Sleep(time.Millisecond)
	}
	token := m.newToken()
	m.sync(map[string]int{op.updateID: token})
	target := bound
	if target == "" {
		target = m.result(op).RunID
	}
	m.addRun(target)
	joined, ok := m.tokens[target][op.updateID]
	if !ok {
		m.fail("caller %s bound to %s, which has no acceptance of %s", callerRunID, target, op.updateID)
	}
	op.token = joined
	m.callers = append(m.callers, op)
	m.log = append(m.log, fmt.Sprintf("caller%d UWS(%s) current=%s → %s token=%d", len(m.callers)-1, op.updateID, short(before), short(target), joined))
}

func (m *externalUpdateModel) clientUpdate(shared bool) {
	m.t.Helper()
	updateID := "shared"
	if !shared {
		m.clients++
		updateID = fmt.Sprintf("client-%d", m.clients)
	}
	current := m.current()
	_, err := m.srv.UpdateWorkflow(context.Background(), protocol.DefaultNamespace, modelEntity, "", "acquire", updateID, protocol.UpdateWaitStageEnums.Accepted, nil)
	m.log = append(m.log, fmt.Sprintf("client Update(%s) current=%s err=%v", updateID, short(current), err != nil))
	m.sync(map[string]int{updateID: m.newToken()})
}

func (m *externalUpdateModel) startRun() {
	m.t.Helper()
	_, err := m.srv.StartWorkflow(context.Background(), protocol.DefaultNamespace, modelEntity, modelEntity, "", nil)
	m.log = append(m.log, fmt.Sprintf("start err=%v → current=%s", err != nil, short(m.current())))
	m.sync(nil)
}

func (m *externalUpdateModel) reset(base string, first bool, excludeUpdate bool) {
	m.t.Helper()
	request := execution.ResetWorkflowRequest{Namespace: protocol.DefaultNamespace, RunID: base, Reason: "model", ResetType: execution.ResetTypeEnums.LastWorkflowTask}
	if first {
		request.ResetType = execution.ResetTypeEnums.FirstWorkflowTask
	}
	if excludeUpdate {
		request.ReapplyExcludeTypes = []string{string(execution.ResetReapplyExcludeTypeEnums.Update)}
	}
	newRunID, err := m.srv.ResetWorkflow(context.Background(), request)
	m.log = append(m.log, fmt.Sprintf("reset base=%s first=%v excludeUpdate=%v → %s err=%v", short(base), first, excludeUpdate, short(newRunID), err))
	m.inheritReset(base, newRunID, err)
}

// inheritReset 让 Reset 出的新 Run 上的接受继承 base 上的 token。
func (m *externalUpdateModel) inheritReset(base, newRunID string, err error) {
	m.t.Helper()
	if err != nil {
		m.sync(nil)
		return
	}
	m.addRun(newRunID)
	for _, updateID := range m.accepted(newRunID) {
		token, ok := m.tokens[base][updateID]
		if !ok {
			m.fail("reset run %s carries update %s that base %s never accepted", newRunID, updateID, base)
		}
		m.tokens[newRunID][updateID] = token
	}
	m.sync(nil)
}

func (m *externalUpdateModel) terminate(runID, reason string) {
	m.t.Helper()
	err := m.srv.TerminateWorkflow(context.Background(), protocol.DefaultNamespace, modelEntity, runID, reason)
	m.log = append(m.log, fmt.Sprintf("terminate %s reason=%s err=%v", short(runID), reason, err != nil))
	m.sync(nil)
}

// entityStep 在 runID 的 open Workflow Task 上完成它的部分（all 时全部）未完成 Update，载荷记下 Run 与 UpdateID；end 时
// 同时结束 Run（0 不结束，1 完成，2 Continue-As-New）。
func (m *externalUpdateModel) entityStep(runID string, all bool, end int) {
	m.t.Helper()
	if !m.running(runID) {
		return
	}
	wftID := openWorkflowTaskScheduledIDInEvents(m.events(runID))
	if wftID == 0 {
		return
	}
	var commands []history.Command
	var done []string
	for _, updateID := range pendingUpdateIDs(m.t, m.mgr, runID) {
		if !all && m.rnd.Intn(2) == 0 {
			continue
		}
		commands = append(commands, history.Command{Type: history.CmdCompleteWorkflowUpdate, Name: "acquire", UpdateID: updateID,
			UpdateOutcome: updateSuccessOutcome(m.t, map[string]any{"run": runID, "update": updateID})})
		done = append(done, updateID)
	}
	switch end {
	case 1:
		commands = append(commands, history.Command{Type: history.CmdCompleteWorkflow})
	case 2:
		commands = append(commands, history.Command{Type: history.CmdContinueAsNew, WorkflowType: modelEntity, Input: map[string]any{}})
	}
	err := m.srv.HandleWorkflowTaskCompleted(m.srv.WorkflowTaskContext(context.Background(), runID, wftID), runID, wftID, commands, "")
	m.log = append(m.log, fmt.Sprintf("entity %s complete %v end=%d err=%v", short(runID), done, end, err))
	if err != nil {
		m.fail("entity step: %v", err)
	}
	m.sync(nil)
}

// callerSignal 起一个调用方 Run，按 Workflow ID 向实体发 Signal；race 时执行者第一次读实体的 current 指针之后，实体随即
// continue-as-new（有 open WFT 时）或被 Reset。
func (m *externalUpdateModel) callerSignal(race bool) {
	m.t.Helper()
	target := m.current()
	if !m.running(target) {
		return
	}
	callerRunID, err := startedRunID(m.srv.StartWorkflow(context.Background(), "", modelCaller, fmt.Sprintf("signaller-%d", len(m.log)), "", nil))
	if err != nil {
		m.fail("start signaller: %v", err)
	}
	var raced atomic.Value // string：hook 做了什么
	var resetBase, resetRun string
	var resetErr error
	if race {
		m.race.hook = func() {
			if wftID := openWorkflowTaskScheduledIDInEvents(m.events(target)); wftID != 0 {
				err := m.srv.HandleWorkflowTaskCompleted(m.srv.WorkflowTaskContext(context.Background(), target, wftID), target, wftID,
					[]history.Command{{Type: history.CmdContinueAsNew, WorkflowType: modelEntity, Input: map[string]any{}}}, "")
				raced.Store(fmt.Sprintf("continue-as-new err=%v", err))
				return
			}
			resetBase = target
			resetRun, resetErr = m.srv.ResetWorkflow(context.Background(), execution.ResetWorkflowRequest{Namespace: protocol.DefaultNamespace,
				RunID: target, Reason: "model", ResetType: execution.ResetTypeEnums.LastWorkflowTask})
			raced.Store(fmt.Sprintf("reset → %s err=%v", short(resetRun), resetErr))
		}
		m.race.armed.Store(true)
	}
	completeWFTWithCommands(m.t, m.srv, m.mgr, callerRunID, signalExternalCommand("#sig", modelEntity, "", "ping"))
	var initiated int64
	for _, event := range m.events(callerRunID) {
		if event.SignalExternalWorkflowInitiated != nil {
			initiated = event.ID
		}
	}
	signalled := func() *history.Event {
		for _, event := range m.events(callerRunID) {
			if event.ExternalWorkflowSignaled != nil || event.SignalExternalWorkflowFailed != nil {
				return &event
			}
		}
		return nil
	}
	var result *history.Event
	for deadline := time.Now().Add(5 * time.Second); result == nil; result = signalled() {
		if time.Now().After(deadline) {
			m.fail("signaller %s has no result", callerRunID)
		}
		time.Sleep(time.Millisecond)
	}
	m.race.armed.Store(false)
	how, _ := raced.Load().(string)
	m.log = append(m.log, fmt.Sprintf("signal by workflow id current=%s race=%v %s", short(target), race, how))
	if resetBase != "" {
		m.inheritReset(resetBase, resetRun, resetErr)
	}
	m.sync(nil)
	if result.SignalExternalWorkflowFailed != nil {
		m.fail("signal by workflow id failed with %+v while the chain had a running run", result.SignalExternalWorkflowFailed.Failure)
	}
	requestID := execution.ExternalRequestID(callerRunID, initiated)
	delivered := 0
	for _, event := range m.events(result.ExternalWorkflowSignaled.RunID) {
		if event.WorkflowSignaled != nil && event.WorkflowSignaled.RequestID == requestID {
			delivered++
		}
	}
	if delivered != 1 {
		m.fail("signal %s delivered %d times on run %s", requestID, delivered, short(result.ExternalWorkflowSignaled.RunID))
	}
}

// wake 在有未完成 Update、没有 open Workflow Task 的运行中 Run 上发一个 Signal，让实体再处理一次（实体之前只完成了一部分）。
func (m *externalUpdateModel) wake(runID string) {
	m.t.Helper()
	if !m.running(runID) || openWorkflowTaskScheduledIDInEvents(m.events(runID)) != 0 || len(pendingUpdateIDs(m.t, m.mgr, runID)) == 0 {
		return
	}
	if _, err := m.srv.SignalWorkflow(context.Background(), protocol.DefaultNamespace, modelEntity, runID, "wake", "", nil); err != nil {
		m.fail("wake %s: %v", runID, err)
	}
}

// scan 是扫描器对调用方 i 的一次执行（晚到的观察）。
func (m *externalUpdateModel) scan(i int) {
	m.t.Helper()
	op := m.callers[i]
	tasks, err := m.mgr.ListDueRunTasks(time.Now().Add(24*time.Hour), 1000)
	if err != nil {
		m.fail("list tasks: %v", err)
	}
	for _, task := range tasks {
		if task.RunID == op.runID && task.Kind == execution.RunTaskExternalUpdate {
			_, err := m.srv.scanExternalRunTask(context.Background(), task, time.Now())
			m.log = append(m.log, fmt.Sprintf("scan caller%d err=%v", i, err))
			if err != nil {
				m.fail("scan caller%d: %v", i, err)
			}
		}
	}
	m.sync(nil)
}

func (m *externalUpdateModel) result(op *modelCallerOp) *history.ExternalWorkflowUpdateCompletedEvent {
	for _, event := range m.events(op.runID) {
		if event.ExternalWorkflowUpdateCompleted != nil {
			return event.ExternalWorkflowUpdateCompleted
		}
	}
	return nil
}

// settle 让每个 Run 处理完 Update、扫描器跑每个调用方，直到都有结果。
func (m *externalUpdateModel) settle() {
	m.t.Helper()
	for round := 0; round < 4; round++ {
		for _, runID := range m.runs {
			m.wake(runID)
			m.entityStep(runID, true, 0)
		}
		for i := range m.callers {
			if m.result(m.callers[i]) == nil {
				m.scan(i)
			}
		}
	}
	for i, op := range m.callers {
		if m.result(op) == nil {
			m.fail("caller%d (%s) has no result after the targets settled", i, op.updateID)
		}
	}
}

// check 核对每个调用方的结果来自它加入的那次接受。
func (m *externalUpdateModel) check() {
	m.t.Helper()
	for i, op := range m.callers {
		result := m.result(op)
		token, ok := m.tokens[result.RunID][op.updateID]
		if !ok || token != op.token {
			m.fail("caller%d (%s, token %d) got a result from run %s whose acceptance is token %d (present %v)",
				i, op.updateID, op.token, short(result.RunID), token, ok)
		}
		switch outcome := result.Outcome; {
		case outcome != nil && outcome.Success != nil:
			// 成功载荷来自执行 Handler 的 Run：结果 Run 本身，或 Reset 保留的 History 里带着同一次接受的祖先 Run。
			out := updateSuccessValue(m.t, history.Event{ExternalWorkflowUpdateCompleted: result})
			handlerRun, _ := out["run"].(string)
			if handled, ok := m.tokens[handlerRun][op.updateID]; !ok || handled != op.token || out["update"] != op.updateID {
				m.fail("caller%d result from run %s carries %v, a Handler of another acceptance", i, short(result.RunID), out)
			}
		case outcome != nil && outcome.Failure != nil && outcome.Failure.Type == protocol.UpdateFailureTypeWorkflowClosed:
			if m.running(result.RunID) {
				m.fail("caller%d got AcceptedUpdateCompletedWorkflow from running run %s", i, short(result.RunID))
			}
		default:
			m.fail("caller%d got unexpected outcome %+v", i, outcome)
		}
	}
}

func (m *externalUpdateModel) pick(runs []string) string {
	if len(runs) == 0 {
		return ""
	}
	return runs[m.rnd.Intn(len(runs))]
}

func (m *externalUpdateModel) randomStep() {
	m.t.Helper()
	switch k := m.rnd.Intn(100); {
	case k < 22:
		m.callerUWS(m.rnd.Intn(2) == 0)
	case k < 32:
		m.clientUpdate(m.rnd.Intn(2) == 0)
	case k < 52:
		base := m.runs[0]
		if m.rnd.Intn(2) == 0 {
			base = m.pick(m.runs)
		}
		m.reset(base, m.rnd.Intn(4) == 0, m.rnd.Intn(3) == 0)
	case k < 58:
		if current := m.current(); m.running(current) {
			reason := "reset"
			if m.rnd.Intn(2) == 0 {
				reason = "ops"
			}
			m.terminate(current, reason)
		}
	case k < 78:
		end := 0
		if m.rnd.Intn(4) == 0 {
			end = 1 + m.rnd.Intn(2)
		}
		m.entityStep(m.pick(m.runs), false, end)
	case k < 83:
		if !m.running(m.current()) {
			m.startRun()
		}
	case k < 90:
		m.callerSignal(m.rnd.Intn(2) == 0)
	default:
		if len(m.callers) > 0 {
			m.scan(m.rnd.Intn(len(m.callers)))
		}
	}
}

func short(runID string) string {
	if len(runID) > 6 {
		return runID[len(runID)-6:]
	}
	return runID
}

func TestExternalUpdateModelRandom(t *testing.T) {
	for seed := int64(1); seed <= modelSeeds; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			m := newExternalUpdateModel(t, seed)
			for step := 0; step < modelSteps; step++ {
				m.randomStep()
			}
			m.settle()
			m.check()
		})
	}
}

// 显式用例：之前评审的反例与回归场景，用同一个模型与不变式核对。
func TestExternalUpdateModelCases(t *testing.T) {
	cases := map[string]func(m *externalUpdateModel){
		// 目标接受后被 Reset：调用方跟随到新 Run。
		"reset after accept": func(m *externalUpdateModel) {
			m.callerUWS(false)
			m.reset(m.runs[0], false, false)
		},
		// 同一个 base 两次 Reset。
		"reset base twice": func(m *externalUpdateModel) {
			m.callerUWS(false)
			m.reset(m.runs[0], false, false)
			m.scan(0)
			m.reset(m.runs[0], false, false)
		},
		// 用户以 reason "reset" 终止，之后新 Run 复用共享 UpdateID。
		"user terminate reason reset then reuse": func(m *externalUpdateModel) {
			m.callerUWS(true)
			m.terminate(m.runs[0], "reset")
			m.startRun()
			m.clientUpdate(true)
			m.entityStep(m.current(), true, 0)
			m.scan(0)
		},
		// 两次 Reset 之后 run3 完成并结束、run4 复用 UpdateID，晚到的观察。
		"late observation after reuse": func(m *externalUpdateModel) {
			m.callerUWS(true)
			m.reset(m.runs[0], false, false)
			m.reset(m.runs[0], false, false)
			m.entityStep(m.current(), true, 0)
			m.terminate(m.current(), "done")
			m.startRun()
			m.clientUpdate(true)
			m.scan(0)
		},
		// Reset 排除 update（重置点在接受之前），之后新 Run 复用共享 UpdateID。
		"base exclude then reuse": func(m *externalUpdateModel) {
			m.callerUWS(true)
			m.reset(m.runs[0], false, true)
			m.clientUpdate(true)
			m.entityStep(m.current(), true, 0)
			m.scan(0)
		},
		// run2 接受（来自 run1 的 Reset，run1 没有这个 Update），再 Reset run1 → run3 不带它，run3 上复用 UpdateID。
		"non-base not carried then reuse": func(m *externalUpdateModel) {
			m.reset(m.runs[0], false, false)
			m.entityStep(m.current(), true, 0)
			m.callerUWS(true)
			m.reset(m.runs[0], false, false)
			m.clientUpdate(true)
			m.entityStep(m.current(), true, 0)
			m.scan(0)
		},
		// 重置点在接受之后、排除 update：Update 在保留的 History 里，调用方跟随。
		"exclude after accept keeps update": func(m *externalUpdateModel) {
			m.callerUWS(false)
			m.entityStep(m.runs[0], false, 0)
			m.reset(m.runs[0], false, true)
		},
		// 同一个 base 两次 Reset 之后才观察：沿 base → run2 → run3 逐跳跟随。
		"reset base twice late observation": func(m *externalUpdateModel) {
			m.callerUWS(false)
			m.reset(m.runs[0], false, false)
			m.reset(m.runs[0], false, false)
			m.scan(0)
		},
		// 执行者读 current 指针之后目标 continue-as-new / 被 Reset：按 Workflow ID 的 Signal 投到新的 Run。
		"signal by workflow id during continue-as-new": func(m *externalUpdateModel) {
			if _, err := m.srv.SignalWorkflow(context.Background(), protocol.DefaultNamespace, modelEntity, m.runs[0], "poke", "", nil); err != nil {
				m.fail("poke: %v", err)
			}
			m.callerSignal(true)
		},
		"signal by workflow id during reset": func(m *externalUpdateModel) {
			m.callerSignal(true)
		},
		// 多个调用方共享 UpdateID。
		"shared callers": func(m *externalUpdateModel) {
			m.callerUWS(true)
			m.callerUWS(true)
			m.reset(m.runs[0], false, false)
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			m := newExternalUpdateModel(t, 1)
			run(m)
			m.settle()
			m.check()
		})
	}
}
