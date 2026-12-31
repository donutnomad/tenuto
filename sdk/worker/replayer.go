package worker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/donutnomad/tenuto/internal/executor"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/internal/jsonvalue"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	"github.com/donutnomad/tenuto/sdk/client"
	"github.com/donutnomad/tenuto/sdk/internal/runtimeclient"
	"github.com/donutnomad/tenuto/sdk/registration"
	"github.com/donutnomad/tenuto/sdk/workflow"
	"github.com/donutnomad/tenuto/sdk/workflowtype"
	"github.com/donutnomad/wlang/capability"
)

// ReplayerOptions 是要部署的 Worker 携带的内容。
type ReplayerOptions struct {
	// Workflows 与 Options.Workflows 相同。为空时检查的是「只换 Tenuto 版本」：每个 Run 用 Server 上的 Program。
	Workflows []registration.Definition
	// WorkflowTypes 与 Options.WorkflowTypes 相同。
	WorkflowTypes []workflowtype.Type
}

// Replayer 用本次构建的解释器重放 History，在发布之前找出会停住的 Run。
type Replayer struct {
	definitions  map[string]replayProgram
	host         interpreter.Host
	capabilities []string
}

// replayProgram 是一份 Program 与它的内容版本。
type replayProgram struct {
	version string
	config  *program.WorkflowConfig
}

// NewReplayer 读取 options 里的定义与声明类型。
func NewReplayer(options ReplayerOptions) (*Replayer, error) {
	types, err := workflowtype.NewSet(options.WorkflowTypes...)
	if err != nil {
		return nil, fmt.Errorf("worker: %w", err)
	}
	replayer := &Replayer{
		definitions:  map[string]replayProgram{},
		host:         interpreter.Host{Types: types},
		capabilities: append(program.CurrentWLangCapabilities(), program.WorkflowTypeCapabilities(types.Bound())...),
	}
	for _, definition := range options.Workflows {
		workflowType, workflowJSON, err := definition.Load()
		if err != nil {
			return nil, err
		}
		if _, ok := replayer.definitions[workflowType]; ok {
			return nil, fmt.Errorf("worker: workflow type %q is defined twice", workflowType)
		}
		// 经过与登记相同的编码与解码，算出的内容版本才与 Server 一致。
		data, err := runtimeclient.EncodeWorkflowArtifact(workflowJSON)
		if err != nil {
			return nil, fmt.Errorf("worker: workflow %s: %w", workflowType, err)
		}
		config := &program.WorkflowConfig{}
		if err := jsonvalue.Unmarshal(data, config); err != nil {
			return nil, fmt.Errorf("worker: workflow %s: %w", workflowType, err)
		}
		version, err := program.WorkflowConfigVersion(config)
		if err != nil {
			return nil, fmt.Errorf("worker: workflow %s: %w", workflowType, err)
		}
		replayer.definitions[workflowType] = replayProgram{version: version, config: config}
	}
	return replayer, nil
}

// ReplayHistory 用 workflowType 的定义重放一份 History，返回 Worker 处理它时会遇到的错误。
//
// events 里超过 int64 的整数要保持 json.Number：client.GetWorkflowHistory 返回的事件把它们换成了 float64。
func (r *Replayer) ReplayHistory(ctx context.Context, workflowType string, events []history.Event) error {
	definition, ok := r.definitions[workflowType]
	if !ok {
		return fmt.Errorf("worker: no definition of workflow type %q in ReplayerOptions.Workflows", workflowType)
	}
	if err := definition.config.Program.ValidateCapabilities(r.capabilities); err != nil {
		return err
	}
	return r.host.ReplayHistory(ctx, definition.config, events)
}

// ReplayStatus 是一个运行中的 Run 在发布之后的结果。
type ReplayStatus string

const (
	// ReplayOK：已有的 History 能重放，还没处理的事件能执行。
	ReplayOK ReplayStatus = "ok"
	// ReplayBlocked：Workflow Task 会一直失败，Run 停住，修好代码后继续。
	ReplayBlocked ReplayStatus = "blocked"
	// ReplayEnded：Run 在下一步结束（失败，或没做完原来在做的事就完成），之后修代码也回不来。
	ReplayEnded ReplayStatus = "ended"
	// ReplayPaused：Run 因 ConfigError 暂停。
	ReplayPaused ReplayStatus = "paused"
	// ReplayUnchecked：无法判定，不能当作通过。
	ReplayUnchecked ReplayStatus = "unchecked"
)

// ReplayResult 是一个 Run 的检查结果。
type ReplayResult struct {
	WorkflowType string       `json:"workflow_type"`
	WorkflowID   string       `json:"workflow_id"`
	RunID        string       `json:"run_id"`
	Status       ReplayStatus `json:"status"`
	// ProgramVersion 是发布之后 Run 使用的内容版本。
	ProgramVersion string `json:"program_version,omitempty"`
	Reason         string `json:"reason,omitempty"`
}

// ReplayReport 是 CheckRunning 的结果，Runs 按 Workflow Type、Workflow ID 排序。
type ReplayReport struct {
	Namespace string         `json:"namespace"`
	Runs      []ReplayResult `json:"runs"`
	// Notes 是不属于某一个 Run、发布前要处理的事。
	Notes []string `json:"notes,omitempty"`
}

// OK 报告是否每个 Run 都是 ReplayOK。
func (r *ReplayReport) OK() bool {
	return !slices.ContainsFunc(r.Runs, func(result ReplayResult) bool { return result.Status != ReplayOK })
}

// String 是给人读的报告：一行汇总，之后按 Workflow Type 列出不是 ok 的 Run。
func (r *ReplayReport) String() string {
	counts := map[ReplayStatus]int{}
	for _, result := range r.Runs {
		counts[result.Status]++
	}
	var out strings.Builder
	fmt.Fprintf(&out, "replay check of namespace %s: %d running runs, %d ok", r.Namespace, len(r.Runs), counts[ReplayOK])
	for _, status := range []ReplayStatus{ReplayBlocked, ReplayEnded, ReplayPaused, ReplayUnchecked} {
		if counts[status] > 0 {
			fmt.Fprintf(&out, ", %d %s", counts[status], status)
		}
	}
	out.WriteByte('\n')
	for _, note := range r.Notes {
		fmt.Fprintf(&out, "note: %s\n", note)
	}
	workflowType := ""
	for _, result := range r.Runs {
		if result.Status == ReplayOK {
			continue
		}
		if result.WorkflowType != workflowType {
			workflowType = result.WorkflowType
			fmt.Fprintf(&out, "\n%s\n", workflowType)
		}
		fmt.Fprintf(&out, "  %-9s workflow id %s, run id %s\n            %s\n", result.Status, result.WorkflowID, result.RunID, result.Reason)
	}
	return out.String()
}

// CheckRunningOptions 控制 CheckRunning 检查哪些 Run。
type CheckRunningOptions struct {
	// WorkflowType 非空时只检查这个类型。
	WorkflowType string
	// Concurrency 是同时检查的 Run 数，缺省 8；内存里同时只有这么多份 History。
	Concurrency int
	// Publish 表示发布时会显式把定义设为 latest（tenuto-workflow-gen generate -url ... -publish）。缺省按 Worker 启动
	// 登记判断：Server 上已经有这份内容、且它不是 latest 时（回滚就是这样），latest 不变。
	Publish bool
}

const replayRunPageSize = 200

// CheckRunning 检查 c 所在 namespace 里每个运行中的 Run 在发布之后的结果，只读 Server。
//
// 调用之后启动的 Run（含 continue-as-new 出的新 Run）不在检查范围；检查期间结束的 Run 不出现在报告里。
func (r *Replayer) CheckRunning(ctx context.Context, c client.Client, options CheckRunningOptions) (*ReplayReport, error) {
	provider, ok := c.(runtimeclient.ConnProvider)
	if !ok || provider == nil {
		return nil, errors.New("worker: client must be created by client.Dial")
	}
	conn := provider.RuntimeConn()
	configs, err := conn.Workflow.ListConfigs(ctx, conn.Namespace)
	if err != nil {
		return nil, fmt.Errorf("worker: list workflow configs: %w", err)
	}
	check := &runningCheck{
		replayer: r, api: conn.Workflow, namespace: conn.Namespace, publish: options.Publish,
		latest: map[string]string{}, programs: map[[2]string]*program.WorkflowConfig{}, unchanged: map[string]bool{},
		report: &ReplayReport{Namespace: conn.Namespace, Runs: []ReplayResult{}},
	}
	for _, item := range configs.Items {
		if item.Active {
			check.latest[item.WorkflowType] = item.LatestVersion
		}
	}
	// 名字写错时一个 Run 也查不到，报告却是全部通过。
	if name := options.WorkflowType; name != "" && r.definitions[name].config == nil &&
		!slices.ContainsFunc(configs.Items, func(item runtimeapi.WorkflowConfigSummary) bool { return item.WorkflowType == name }) {
		return nil, fmt.Errorf("worker: workflow type %q is neither in namespace %s of the Server nor in the given definitions", name, conn.Namespace)
	}
	if len(configs.Items) == 0 {
		check.report.Notes = append(check.report.Notes, fmt.Sprintf("namespace %s has no Workflow definitions on this Server: check the name unless this is its first deployment", conn.Namespace))
	}
	concurrency := options.Concurrency
	if concurrency <= 0 {
		concurrency = 8
	}
	runs := make(chan runtimeapi.RunListItem)
	var workers sync.WaitGroup
	for range concurrency {
		workers.Go(func() {
			for run := range runs {
				check.run(ctx, run)
			}
		})
	}
	filter := runtimeapi.RunListFilter{Namespace: conn.Namespace, Statuses: []history.Status{history.StatusRunning}, Limit: replayRunPageSize, SkipTotal: true}
	for {
		var page runtimeapi.RunListResult
		if page, err = conn.Workflow.ListRuns(ctx, filter); err != nil {
			break
		}
		for _, run := range page.Items {
			if options.WorkflowType == "" || run.WorkflowType == options.WorkflowType {
				runs <- run
			}
		}
		if filter.PageToken = page.NextPageToken; filter.PageToken == "" {
			break
		}
	}
	close(runs)
	workers.Wait()
	// 被取消时已有的结果是读取失败造成的，整份报告作废。
	if err := cmp.Or(ctx.Err(), err); err != nil {
		return nil, fmt.Errorf("worker: check running runs: %w", err)
	}
	slices.SortFunc(check.report.Runs, func(a, b ReplayResult) int {
		return cmp.Or(cmp.Compare(a.WorkflowType, b.WorkflowType), cmp.Compare(a.WorkflowID, b.WorkflowID), cmp.Compare(a.RunID, b.RunID))
	})
	slices.Sort(check.report.Notes)
	return check.report, nil
}

// runningCheck 是一次 CheckRunning 的状态；mu 保护 programs、unchanged 与 report。
type runningCheck struct {
	replayer  *Replayer
	api       *runtimeclient.WorkflowRuntimeHTTPClient
	namespace string
	publish   bool
	// latest 是 Workflow Type 的 latest 版本，只读。
	latest map[string]string

	mu sync.Mutex
	// programs 缓存读到的 Program，键是 (Workflow Type, 版本)；内容按版本不可变。
	programs map[[2]string]*program.WorkflowConfig
	// unchanged 记录给定的定义发布后会不会成为 latest：true 表示不会。
	unchanged map[string]bool
	report    *ReplayReport
}

// errRunGone 表示 Run 在检查期间结束或被删除。
var errRunGone = errors.New("run is no longer running")

// run 检查一个 Run 并记下结果。
func (c *runningCheck) run(ctx context.Context, item runtimeapi.RunListItem) {
	result := ReplayResult{WorkflowType: item.WorkflowType, WorkflowID: item.WorkflowID, RunID: item.RunID}
	if err := c.check(ctx, &result); err != nil {
		if errors.Is(err, errRunGone) {
			return
		}
		result.Status, result.Reason = ReplayUnchecked, err.Error()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.report.Runs = append(c.report.Runs, result)
}

// check 填写 result 的判定；返回的错误表示无法判定。
func (c *runningCheck) check(ctx context.Context, result *ReplayResult) error {
	address := runtimeapi.WorkflowRuntimeRunRequest{Namespace: c.namespace, WorkflowID: result.WorkflowID, RunID: result.RunID}
	response, err := c.api.GetRun(ctx, address)
	if err != nil {
		return runReadError("read run", err)
	}
	run := response.Run
	if run.Status != history.StatusRunning {
		return errRunGone
	}
	result.ProgramVersion = run.WorkflowConfigVersion
	if run.ConfigError != "" {
		result.Status, result.Reason = ReplayPaused, "already paused: "+run.ConfigError
		return nil
	}
	events, err := c.events(ctx, result.WorkflowID, result.RunID)
	if err != nil {
		return err
	}
	var target *program.WorkflowConfig
	if run.Policy == string(workflow.PolicyAutoUpgrade) {
		candidate, err := c.candidate(ctx, address, run.WorkflowType)
		if err != nil {
			return err
		}
		if candidate.version != "" && candidate.version != run.WorkflowConfigVersion {
			current, err := c.program(ctx, address, run.WorkflowType, run.WorkflowConfigVersion)
			if err != nil {
				return err
			}
			// 语义级别不同时 Server 让 Run 留在当前版本，规则与 execution.(*Run).ChooseProgramVersion 一致。
			if capability.LevelOf(current.Program.Lang) == capability.LevelOf(candidate.config.Program.Lang) {
				result.ProgramVersion, target = candidate.version, candidate.config
				incompatibilities, err := program.ComparePayloadTypes(current, target)
				if err == nil {
					err = program.PayloadConflictError(candidate.version, incompatibilities, events)
				} else {
					err = fmt.Errorf("auto upgrade to %s refused: cannot check payload compatibility: %w", candidate.version, err)
				}
				if err != nil {
					result.Status, result.Reason = ReplayPaused, err.Error()
					return nil
				}
				if run.TargetWorkerIdentity != "" {
					return fmt.Errorf("the run is pinned to target worker %q and would upgrade to %s: the result depends on the Activities of the worker you deploy",
						run.TargetWorkerIdentity, candidate.version)
				}
			}
		}
	}
	if target == nil {
		if target, err = c.program(ctx, address, run.WorkflowType, run.WorkflowConfigVersion); err != nil {
			return err
		}
	}
	if err := target.Program.ValidateCapabilities(c.replayer.capabilities); err != nil {
		var missing *program.UnsupportedWLangCapabilityError
		if errors.As(err, &missing) && len(missing.Declared) > 0 {
			return fmt.Errorf("%w; run the check from a Go program: worker.NewReplayer with ReplayerOptions.WorkflowTypes", err)
		}
		return err
	}
	if err := c.replayer.host.ReplayHistory(ctx, target, events); err != nil {
		result.Status, result.Reason = ReplayBlocked, err.Error()
		var early *interpreter.EarlyReturnError
		switch {
		case errors.As(err, &early):
			result.Status = ReplayEnded
		// 与 Worker 相同的分类：没有 cause 的错误由 Worker 提交 FailWorkflow。
		case executor.WorkflowTaskBlockedCause(err) == "":
			result.Status, result.Reason = ReplayEnded, "the next Workflow Task fails the run: "+err.Error()
		}
		return nil
	}
	result.Status = ReplayOK
	// 重放只走 Worker 一侧，Server 拒收过命令的 Run 照样通过。
	refusal := serverRefusal(events)
	if refusal == nil {
		return nil
	}
	// 换版后的命令不同，缺 Activity 路由还取决于要部署的 Worker，这两种情形 Server 收不收都说不准。
	if result.ProgramVersion != run.WorkflowConfigVersion || refusal.Cause == causeActivityRouteUnavailable {
		return fmt.Errorf("the server refused the last Workflow Task with %s: %s; the check cannot tell whether the deployment repairs it", refusal.Cause, refusal.Reason)
	}
	result.Status, result.Reason = ReplayBlocked, fmt.Sprintf("already blocked: %s: %s", refusal.Cause, refusal.Reason)
	return nil
}

// 这些 cause 由 Server 写进 History，SDK 不能引用 Server 的包；TestServerRefusal 核对两边的值相同。
const (
	causeActivityRouteUnavailable = "activity_route_unavailable"
	causeUnhandledEvents          = "unhandled_events"
	causeRunResumed               = "run_resumed"
	causeResetWorkflow            = "reset_workflow"
)

// serverRefusal 返回 Server 拒收最后一个 Workflow Task 的命令时写下的记录；没有拒收，或之后已有 Workflow Task 完成时
// 返回 nil。不用 get-run 的 blocked：重试任务排着队、没有 Worker 领取时它是 false。
func serverRefusal(events []history.Event) *history.WorkflowTaskFailedEvent {
	for _, event := range slices.Backward(events) {
		if event.WorkflowTaskCompleted != nil {
			return nil
		}
		if event.WorkflowTaskFailed == nil {
			continue
		}
		switch event.WorkflowTaskFailed.Cause {
		// Workflow Task 没有出错，只是要重做。
		case causeUnhandledEvents, causeRunResumed, causeResetWorkflow:
			continue
		// 这几种失败重放自己能判定：重放通过表示新的代码或版本已经修好。
		case history.WorkflowTaskFailedCauseNonDeterministic, history.WorkflowTaskFailedCauseWorkflowPanic, history.WorkflowTaskFailedCauseSessionInvalid:
			return nil
		}
		return event.WorkflowTaskFailed
	}
	return nil
}

// events 读取 Run 的完整 History；解码方式与 Worker 相同，数字保持精确值。
func (c *runningCheck) events(ctx context.Context, workflowID, runID string) ([]history.Event, error) {
	request := runtimeapi.WorkflowRuntimeHistoryPageRequest{Namespace: c.namespace, WorkflowID: workflowID, HistoryPageRequest: runtimeapi.HistoryPageRequest{RunID: runID}}
	var events []history.Event
	for {
		page, err := c.api.GetEventPage(ctx, request)
		if err != nil {
			return nil, runReadError("read history", err)
		}
		events = append(events, page.Events...)
		if request.PageToken = page.NextPageToken; request.PageToken == "" {
			break
		}
	}
	if len(events) > 0 {
		switch events[len(events)-1].EventType() {
		case history.EventWorkflowCompleted, history.EventWorkflowFailed, history.EventWorkflowCancelled,
			history.EventWorkflowTerminated, history.EventWorkflowContinuedAsNew:
			return nil, errRunGone
		}
	}
	return events, nil
}

// candidate 返回发布之后 workflowType 的 latest；没有 latest 时返回零值。address 是这个类型的任意一个 Run，读取
// Program 要经过 Run。
func (c *runningCheck) candidate(ctx context.Context, address runtimeapi.WorkflowRuntimeRunRequest, workflowType string) (replayProgram, error) {
	latest := c.latest[workflowType]
	definition, given := c.replayer.definitions[workflowType]
	if given && (c.publish || latest == "" || definition.version == latest) {
		return definition, nil
	}
	if given {
		c.mu.Lock()
		unchanged, known := c.unchanged[workflowType]
		c.mu.Unlock()
		if !known {
			_, err := c.program(ctx, address, workflowType, definition.version)
			var status *runtimeclient.StatusError
			switch {
			case err == nil:
				unchanged = true
			case !errors.As(err, &status) || status.Code != http.StatusNotFound:
				return replayProgram{}, err
			}
			c.mu.Lock()
			if _, known := c.unchanged[workflowType]; !known {
				c.unchanged[workflowType] = unchanged
				if unchanged {
					c.report.Notes = append(c.report.Notes, fmt.Sprintf(
						"workflow type %s: the Server already stores the given definition (version %s) and latest is %s, so starting the new Worker leaves latest unchanged and the runs were checked against latest; to switch, publish it (tenuto-workflow-gen generate -url ... -publish) and check with -publish",
						workflowType, definition.version, latest))
				}
			}
			c.mu.Unlock()
		}
		if !unchanged {
			return definition, nil
		}
	}
	if latest == "" {
		return replayProgram{}, nil
	}
	config, err := c.program(ctx, address, workflowType, latest)
	return replayProgram{version: latest, config: config}, err
}

// program 读取并缓存 workflowType 的一个内容版本。
func (c *runningCheck) program(ctx context.Context, address runtimeapi.WorkflowRuntimeRunRequest, workflowType, version string) (*program.WorkflowConfig, error) {
	key := [2]string{workflowType, version}
	c.mu.Lock()
	config := c.programs[key]
	c.mu.Unlock()
	if config != nil {
		return config, nil
	}
	address.ProgramVersion = version
	config, err := c.api.GetConfig(ctx, address)
	if err != nil {
		return nil, fmt.Errorf("read program %s: %w", version, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.programs[key] = config
	return config, nil
}

// runReadError 把「Run 不存在」归为 errRunGone：它在列出之后被删除。
func runReadError(action string, err error) error {
	var status *runtimeclient.StatusError
	if errors.As(err, &status) && status.Code == http.StatusNotFound {
		return errRunGone
	}
	return fmt.Errorf("%s: %w", action, err)
}
