package main

// r5 是第五轮审查（E2）的端到端场景：独立进程的 Workflow Worker（RoleBoth + execution cache，副本关闭内嵌 Worker）
// 在 kill -9、SIGSTOP、换 build 升级、副本故障下，r5-acct 负载（Update 经 Activity 记账、Signal、子 Workflow、Timer、
// ContinueAsNew、取消后清理）的结果核对：
//
//	tenuto-cluster r5 -scenario worker|server|upgrade -db tenuto_e2e_r5_<x> -replicas 2 -workers 2

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	"github.com/donutnomad/tenuto/sdk/apperror"
	"github.com/donutnomad/tenuto/sdk/client"
)

// replayAcctV2 让 checkEveryRun 用 r5-acct v2 重放（升级场景）。
var replayAcctV2 bool

type r5Config struct {
	commonConfig
	Scenario    string
	N           int
	K           int
	PerGen      int
	Gap         time.Duration
	Spread      time.Duration
	CancelEvery int
	TimerMs     int64
	BookMs      int64
	Deadline    time.Duration
	Settle      time.Duration
	Embedded    bool
	Pace        bool
}

func runR5(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("r5", flag.ExitOnError)
	var cfg r5Config
	cfg.register(fs, "", true)
	fs.StringVar(&cfg.Scenario, "scenario", "", "worker|server|upgrade|none")
	fs.IntVar(&cfg.N, "n", 30, "r5-acct workflows")
	fs.IntVar(&cfg.K, "k", 24, "operations (alternating Update and Signal) per workflow")
	fs.IntVar(&cfg.PerGen, "per-gen", 6, "operations per run before ContinueAsNew")
	fs.DurationVar(&cfg.Gap, "gap", 2*time.Second, "pause between two operations of one workflow")
	fs.DurationVar(&cfg.Spread, "spread", 20*time.Second, "spread the workflow starts over this long")
	fs.IntVar(&cfg.CancelEvery, "cancel-every", 5, "every n-th workflow is cancelled halfway (0 = none)")
	fs.Int64Var(&cfg.TimerMs, "timer-ms", 1500, "timer before each ContinueAsNew")
	fs.Int64Var(&cfg.BookMs, "book-ms", 300, "duration of each Activity")
	fs.DurationVar(&cfg.Deadline, "deadline", 10*time.Minute, "wait for every run to close")
	fs.DurationVar(&cfg.Settle, "settle", 30*time.Second, "wait before the database checks")
	fs.BoolVar(&cfg.Pace, "pace", false, "wait for each ContinueAsNew before the next generation's operations")
	fs.BoolVar(&cfg.Embedded, "embedded", false, "keep the replicas' embedded Workflow Worker (default: standalone Workflow Workers)")
	fs.DurationVar(&timerStuckAfter, "timer-stuck-after", timerStuckAfter, "violation when a user timer fires later than this after its deadline (catches unbounded stalls, not an SLA)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg.WorkflowWorkers = !cfg.Embedded
	if err := cfg.validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.Out, 0o755); err != nil {
		return err
	}
	var db *database
	var sqlDB *sql.DB
	if !cfg.Memory {
		var err error
		if db, err = createDatabase(ctx, cfg.DSN, cfg.DB); err != nil {
			return err
		}
		sqlDB = db.db
		defer finishDatabase(db, cfg.Keep)
	}
	serverBin, err := buildServer(ctx, cfg.commonConfig)
	if err != nil {
		return err
	}
	cl, err := startCluster(ctx, cfg.commonConfig, db, serverBin)
	if err != nil {
		return err
	}
	defer cl.shutdown()
	c, err := dialCluster(cl, "tenuto-cluster-r5")
	if err != nil {
		return err
	}
	defer c.Close()
	fmt.Printf("cluster ready: %d replicas, %d workers (workflow workers %v), lb %s, out %s\n", cfg.Replicas, cfg.Workers, cfg.WorkflowWorkers, cl.lb.url(), cfg.Out)
	rep := &r4Report{Scenario: "r5-" + cfg.Scenario, Runs: map[string]int{}, completed: map[activityKey]int{}, Extra: map[string]any{}}
	drv := newAcctDriver(c, cl, cfg.Namespace, rep)

	faultsDone := make(chan struct{})
	go func() {
		defer close(faultsDone)
		switch cfg.Scenario {
		case "worker":
			faultsWorker(ctx, cl)
		case "server":
			faultsServer(ctx, cl)
		case "upgrade":
			replayAcctV2 = true
			faultsUpgrade(ctx, cl)
		}
	}()
	var wg sync.WaitGroup
	for i := range cfg.N {
		id := fmt.Sprintf("acct-%03d", i)
		cancelAt := -1
		if cfg.CancelEvery > 0 && i%cfg.CancelEvery == cfg.CancelEvery-1 {
			cancelAt = cfg.K / 2
		}
		delay := time.Duration(0)
		if cfg.N > 1 {
			delay = cfg.Spread * time.Duration(i) / time.Duration(cfg.N-1)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if sleepCtx(ctx, delay) != nil {
				return
			}
			drv.drive(ctx, acctPlan{ID: id, K: cfg.K, PerGen: cfg.PerGen, CancelAt: cancelAt, Gap: cfg.Gap, TimerMs: cfg.TimerMs, BookMs: cfg.BookMs, Pace: cfg.Pace})
		}()
	}
	wg.Wait()
	<-faultsDone
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err := waitAllClosed(ctx, c, cfg.Deadline); err != nil {
		if ctx.Err() != nil {
			return err
		}
		rep.violate("%v", err)
	}
	fmt.Printf("waiting %s before the checks\n", cfg.Settle)
	if err := sleepCtx(ctx, cfg.Settle); err != nil {
		return err
	}
	checkEveryRun(ctx, c, sqlDB, cfg.Namespace, rep, drv.collect)
	drv.verifyChains(ctx)
	records, malformed, err := readExecutionRecords(cfg.Out)
	if err != nil {
		return err
	}
	if malformed > 0 {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("%d malformed execution records", malformed))
	}
	rep.Timeline = cl.faultLog()
	rep.Executions = analyzeExecutions(rep.completed, groupExecutions(records), rep.Timeline)
	rep.Violations = append(rep.Violations, rep.Executions.Violations...)
	if db != nil {
		if rep.Database, err = checkDatabase(ctx, db.db, cfg.Namespace, cl.faultLog()); err != nil {
			rep.violate("database checks: %v", err)
		}
	}
	rep.Violations = append(rep.Violations, rep.Database.Violations...)
	rep.Warnings = append(rep.Warnings, rep.Database.Warnings...)
	rep.Extra["updates"] = drv.summary()
	if err := writeJSON(filepath.Join(cfg.Out, "r5-summary.json"), rep); err != nil {
		return err
	}
	fmt.Printf("\n==== r5 %s ====\nruns: %v\nexecutions per activity: %v  re-exec causes: %v\nupdates: %s\n", cfg.Scenario, rep.Runs, rep.Executions.Distribution, rep.Executions.CausesSummary, compactJSON(drv.summary()))
	for _, n := range rep.Notes {
		fmt.Println("note:", n)
	}
	for _, w := range rep.Warnings {
		fmt.Println("WARNING:", w)
	}
	for _, v := range rep.Violations {
		fmt.Println("VIOLATION:", v)
	}
	if len(rep.Violations) > 0 {
		fmt.Println("FAIL")
		return errViolations
	}
	fmt.Println("PASS")
	return nil
}

// ── 故障脚本 ──

func faultsWorker(ctx context.Context, cl *cluster) {
	_ = sleepCtx(ctx, 10*time.Second)
	cl.killWorker(0)
	_ = sleepCtx(ctx, 5*time.Second)
	cl.restartWorker(ctx, 0, nil)
	_ = sleepCtx(ctx, 15*time.Second)
	// 暂停 30s：持有的 sticky Workflow Task 与 Activity 超时，恢复后旧的完成应被拒绝。
	cl.pauseWorker(1, 30*time.Second)
	_ = sleepCtx(ctx, 40*time.Second)
	// 两个 Worker 同时下线 20s：这期间的 Update 等不到 Workflow Worker。
	cl.killWorker(0)
	cl.killWorker(1)
	_ = sleepCtx(ctx, 20*time.Second)
	cl.restartWorker(ctx, 0, nil)
	cl.restartWorker(ctx, 1, nil)
	_ = sleepCtx(ctx, 10*time.Second)
	// 两个 Worker 同时暂停 15s（网络分区）。
	cl.pauseWorker(0, 15*time.Second)
	cl.pauseWorker(1, 15*time.Second)
}

func faultsServer(ctx context.Context, cl *cluster) {
	_ = sleepCtx(ctx, 10*time.Second)
	leader := cl.leaderIndex(ctx)
	cl.killReplica(leader)
	_ = sleepCtx(ctx, 10*time.Second)
	cl.restartReplica(ctx, leader)
	_ = sleepCtx(ctx, 10*time.Second)
	cl.pauseReplica(0, 20*time.Second)
	_ = sleepCtx(ctx, 30*time.Second)
	for i := range cl.replicas {
		cl.killReplica(i)
	}
	_ = sleepCtx(ctx, 15*time.Second)
	var wg sync.WaitGroup
	for i := range cl.replicas {
		wg.Add(1)
		go func() { defer wg.Done(); cl.restartReplica(ctx, i) }()
	}
	wg.Wait()
	_ = sleepCtx(ctx, 10*time.Second)
	// 副本与 Worker 同时故障。
	cl.killReplica(1)
	cl.killWorker(1)
	_ = sleepCtx(ctx, 10*time.Second)
	cl.restartReplica(ctx, 1)
	cl.restartWorker(ctx, 1, nil)
}

// faultsUpgrade 把两个 Worker 依次换成 build v2（r5-acct v2 定义 + 新的 r5.audit Activity）：第一个优雅停止，
// 第二个 kill -9。
func faultsUpgrade(ctx context.Context, cl *cluster) {
	v2 := []string{"-build", "tenuto-cluster-v2", "-acct-v2"}
	_ = sleepCtx(ctx, 15*time.Second)
	cl.recordFault("upgrade-stop", cl.workers[0].name)
	cl.workers[0].stop(15 * time.Second)
	cl.restartWorker(ctx, 0, v2)
	_ = sleepCtx(ctx, 20*time.Second)
	cl.killWorker(1)
	_ = sleepCtx(ctx, 3*time.Second)
	cl.restartWorker(ctx, 1, v2)
}

func (cl *cluster) killWorker(i int) {
	cl.recordFault("kill-worker", cl.workers[i].name)
	_ = cl.workers[i].kill()
}

// restartWorker 启动 Worker i；extra 非 nil 时先把它追加到参数里（换 build）。
func (cl *cluster) restartWorker(ctx context.Context, i int, extra []string) {
	w := cl.workers[i]
	if extra != nil {
		w.mu.Lock()
		w.args = append(slices.Clone(w.args), extra...)
		w.mu.Unlock()
	}
	cl.recordFault("restart", w.name)
	if err := cl.startWorker(ctx, i); err != nil {
		fmt.Println("restart worker failed:", err)
	}
}

// ── 负载驱动 ──

type acctPlan struct {
	ID       string
	K        int
	PerGen   int
	CancelAt int
	Gap      time.Duration
	TimerMs  int64
	BookMs   int64
	// Pace 让驱动在每代满 PerGen 个操作后等到新 Run 出现再继续。
	Pace bool
}

// waitNewRun 等 Workflow ID 的 current Run 不同于 *runID（最多 2 分钟），把它写回 *runID。
func (d *acctDriver) waitNewRun(ctx context.Context, id string, runID *string) {
	deadline := time.Now().Add(2 * time.Minute)
	for ctx.Err() == nil && time.Now().Before(deadline) {
		desc, err := d.c.DescribeWorkflowExecution(ctx, id, "")
		if err == nil && desc.RunID != *runID && desc.Status == client.WorkflowExecutionStatusRunning {
			*runID = desc.RunID
			return
		}
		_ = sleepCtx(ctx, 300*time.Millisecond)
	}
}

// acctResult 是调用端对一个 Workflow ID 的记账：确认送达的操作与金额。
type acctResult struct {
	plan          acctPlan
	balance       int64
	updates       int
	signals       int
	cancelled     bool
	abandoned     bool
	updateResults map[string]int64
	failed        []string
}

// chainFacts 是一个 Workflow ID 的全部 Run 的 History 事实。
type chainFacts struct {
	accepted  map[string]int
	completed map[string]int
	steps     map[string]int
	runs      []chainRun
}

type chainRun struct {
	runID   string
	status  string
	gen     int
	output  map[string]any
	started time.Time
}

type acctDriver struct {
	c     client.Client
	cl    *cluster
	ns    string
	rep   *r4Report
	httpc *http.Client

	mu        sync.Mutex
	results   map[string]*acctResult
	chains    map[string]*chainFacts
	latencies []time.Duration
	errs      map[string]int
	outcomes  map[string]int

	updateRetries, signalRetries atomic.Int64
	// crossRunRedeliveries 是 Update 在 ContinueAsNew 之后被重试送到后续 Run、再次 Accepted 的次数。
	crossRunRedeliveries atomic.Int64
	violateFn            func(string, ...any)
	windowStart          int
}

func (d *acctDriver) violate(format string, args ...any) {
	if d.violateFn != nil {
		d.violateFn(format, args...)
		return
	}
	d.rep.violate(format, args...)
}

func newAcctDriver(c client.Client, cl *cluster, ns string, rep *r4Report) *acctDriver {
	return &acctDriver{
		c: c, cl: cl, ns: ns, rep: rep, httpc: &http.Client{Timeout: 30 * time.Second},
		results: map[string]*acctResult{}, chains: map[string]*chainFacts{}, errs: map[string]int{}, outcomes: map[string]int{},
	}
}

func (d *acctDriver) noteErr(kind string, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.errs[kind+": "+classifyErr(err)]++
}

var digits = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f-]{27}|\b[0-9]+\b`)

func classifyErr(err error) string {
	var appErr *apperror.Error
	if errors.As(err, &appErr) {
		return "apperror " + appErr.Type()
	}
	msg := err.Error()
	if len(msg) > 120 {
		msg = msg[:120]
	}
	return digits.ReplaceAllString(msg, "N")
}

// drive 启动一个 r5-acct 并依次发 K 个操作（偶数序号 Update，奇数序号 Signal）；CancelAt >= 0 时在这个序号取消。
func (d *acctDriver) drive(ctx context.Context, p acctPlan) {
	res := &acctResult{plan: p, updateResults: map[string]int64{}}
	d.mu.Lock()
	d.results[p.ID] = res
	d.mu.Unlock()
	input := map[string]any{"key": p.ID, "gen": 0, "per_gen": p.PerGen, "total": p.K, "timer_ms": p.TimerMs, "child_steps": 1, "book_ms": p.BookMs}
	// 启动请求带固定 RequestID 走 HTTP：SDK 每次 ExecuteWorkflow 生成新 RequestID。
	if err := retryCall(ctx, 3*time.Minute, func() error {
		_, err := d.c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: p.ID}, "r5-acct", input)
		if errors.Is(err, client.ErrWorkflowExecutionAlreadyStarted) {
			return nil
		}
		if err != nil {
			d.noteErr("start", err)
		}
		return err
	}); err != nil {
		d.violate("%s: start gave up: %v", p.ID, err)
		return
	}
	runID := ""
	if p.Pace {
		d.waitNewRun(ctx, p.ID, &runID)
	}
	for k := 0; k < p.K; k++ {
		if ctx.Err() != nil {
			return
		}
		if k == p.CancelAt {
			if err := retryCall(ctx, 3*time.Minute, func() error {
				err := d.c.CancelWorkflow(ctx, p.ID, "")
				if err != nil {
					d.noteErr("cancel", err)
				}
				return err
			}); err != nil {
				d.violate("%s: cancel gave up: %v", p.ID, err)
			}
			res.cancelled = true
			return
		}
		amount := int64(k + 1)
		if p.Pace && k > 0 && k%p.PerGen == 0 {
			// 等上一代 ContinueAsNew 完成再发下一代的操作：避开 Update 与 ContinueAsNew 落在同一个 Workflow Task。
			d.waitNewRun(ctx, p.ID, &runID)
		}
		if k%2 == 0 {
			if !d.update(ctx, res, k, amount) {
				res.abandoned = true
				return
			}
			res.balance += amount
			res.updates++
		} else if d.signal(ctx, p.ID, k, amount) {
			res.balance += amount
			res.signals++
		}
		_ = sleepCtx(ctx, p.Gap)
	}
}

// update 发一个 Update 并等它完成：首个请求出错时以同一 Update ID 重发，拿到句柄后出错时重复 Get。
// 返回 Update 是否成功。
func (d *acctDriver) update(ctx context.Context, res *acctResult, k int, amount int64) bool {
	uid := fmt.Sprintf("%s-u%02d", res.plan.ID, k)
	start := time.Now()
	deadline := start.Add(5 * time.Minute)
	var handle client.WorkflowUpdateHandle
	first := true
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if !first {
			d.updateRetries.Add(1)
			_ = sleepCtx(ctx, time.Second)
		}
		first = false
		if handle == nil {
			h, err := d.c.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				WorkflowID: res.plan.ID, UpdateID: uid, UpdateName: "deposit", Args: []any{amount, uid},
				WaitForStage: client.WorkflowUpdateStageCompleted,
			})
			if err != nil {
				d.noteErr("update", err)
				if isDefinitive(err) {
					d.fail(res, uid, err)
					return false
				}
				continue
			}
			handle = h
		}
		getCtx, cancel := context.WithTimeout(ctx, time.Minute)
		var out struct {
			Balance int64 `json:"balance"`
			Gen     int   `json:"gen"`
		}
		err := handle.Get(getCtx, &out)
		cancel()
		if err != nil {
			d.noteErr("update-get", err)
			if isDefinitive(err) {
				d.fail(res, uid, err)
				return false
			}
			continue
		}
		d.mu.Lock()
		d.latencies = append(d.latencies, time.Since(start))
		d.outcomes["ok"]++
		res.updateResults[uid] = out.Balance
		d.mu.Unlock()
		if want := res.balance + amount; out.Balance != want {
			d.violate("%s: update %s returned balance %d, want %d", res.plan.ID, uid, out.Balance, want)
		}
		return true
	}
	d.fail(res, uid, errors.New("no result within 5m"))
	return false
}

func isDefinitive(err error) bool {
	var appErr *apperror.Error
	return errors.As(err, &appErr) || errors.Is(err, client.ErrUpdateRejected)
}

func (d *acctDriver) fail(res *acctResult, uid string, err error) {
	d.mu.Lock()
	d.outcomes["failed: "+classifyErr(err)]++
	res.failed = append(res.failed, uid+": "+err.Error())
	d.mu.Unlock()
	d.violate("%s: update %s failed: %v", res.plan.ID, uid, err)
}

// signal 用固定 RequestID 发 Signal（重发只记一条）。
func (d *acctDriver) signal(ctx context.Context, id string, k int, amount int64) bool {
	req := runtimeapi.WorkflowRuntimeInteractionRequest{
		Namespace: d.ns, WorkflowID: id, Name: "add", Input: map[string]any{"amount": amount},
		RequestID: fmt.Sprintf("%s-s%02d", id, k),
	}
	err := retry(ctx, 3*time.Minute, &d.signalRetries, func() error {
		body, _ := json.Marshal(req)
		httpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, d.cl.lb.url()+runtimeapi.WorkflowRuntimeSignalPath, bytes.NewReader(body))
		httpReq.Header.Set("Content-Type", "application/json")
		if d.cl.authToken != "" {
			httpReq.Header.Set("Authorization", "Bearer "+d.cl.authToken)
		}
		resp, err := d.httpc.Do(httpReq)
		if err != nil {
			d.noteErr("signal", err)
			return err
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		if resp.StatusCode/100 != 2 {
			err := fmt.Errorf("signal: HTTP %d: %s", resp.StatusCode, data)
			d.noteErr("signal", err)
			return err
		}
		return nil
	})
	if err != nil {
		d.violate("%s: signal %d gave up: %v", id, k, err)
		return false
	}
	return true
}

var stepPattern = regexp.MustCompile(`"step":"((?:dep|audit)-[^"]+|cleanup-g[0-9]+)"`)

// collect 是 checkEveryRun 的 expect：收集每个 r5-acct Run 的 Update 与记账 Activity。
func (d *acctDriver) collect(events []history.Event, info client.WorkflowExecutionInfo) []string {
	if info.WorkflowType != "r5-acct" {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	chain := d.chains[info.WorkflowID]
	if chain == nil {
		chain = &chainFacts{accepted: map[string]int{}, completed: map[string]int{}, steps: map[string]int{}}
		d.chains[info.WorkflowID] = chain
	}
	run := chainRun{runID: info.RunID, status: string(info.Status), started: info.StartTime}
	var problems []string
	acceptedInRun := map[string]int{}
	for _, e := range events {
		switch {
		case e.WorkflowStarted != nil:
			run.gen = numInt(e.WorkflowStarted.Input["gen"])
		case e.WorkflowUpdateAccepted != nil:
			uid := e.WorkflowUpdateAccepted.UpdateID
			chain.accepted[uid]++
			if acceptedInRun[uid]++; acceptedInRun[uid] == 2 {
				problems = append(problems, fmt.Sprintf("update %s accepted twice in run %s", uid, info.RunID))
			}
		case e.WorkflowUpdateCompleted != nil:
			chain.completed[e.WorkflowUpdateCompleted.UpdateID]++
			if o := e.WorkflowUpdateCompleted.Outcome; o != nil && o.Failure != nil {
				problems = append(problems, fmt.Sprintf("update %s completed with failure %s: %s", e.WorkflowUpdateCompleted.UpdateID, o.Failure.Type, o.Failure.Message))
			}
		case e.ActivityScheduled != nil:
			raw, _ := json.Marshal(e.ActivityScheduled.Input)
			for _, m := range stepPattern.FindAllSubmatch(raw, -1) {
				chain.steps[string(m[1])]++
			}
		case e.WorkflowCompleted != nil:
			run.output = e.WorkflowCompleted.Output
		}
	}
	chain.runs = append(chain.runs, run)
	return problems
}

// verifyChains 对照调用端记账与 History：每个 Update ID 在每个 Run 里至多 Accepted 一次（collect 核对），
// 调用方的重试在 ContinueAsNew 之后落到新 Run 时可以在后续 Run 里再次 Accepted（与 Temporal 相同，Workflow 经
// Applied 去重），Accepted 与 Completed 次数相等；记账 Activity 恰好调度一次；最终 Run 的输出等于调用端确认的余额与次数；被取消的链以 cancelled 结束且清理 Activity 只调度一次。
func (d *acctDriver) verifyChains(ctx context.Context) {
	d.mu.Lock()
	ids := make([]string, 0, len(d.results))
	for id := range d.results {
		ids = append(ids, id)
	}
	d.mu.Unlock()
	sort.Strings(ids)
	gens := 0
	for _, id := range ids {
		gens += d.verifyChain(id)
	}
	d.rep.note("%d r5-acct chains, %d runs; update retries %d, signal retries %d, updates re-delivered to a later run %d",
		len(ids), gens, d.updateRetries.Load(), d.signalRetries.Load(), d.crossRunRedeliveries.Load())
}

// verifyChain 核对一个 Workflow ID（collect 已收集它的全部 Run），返回 Run 数。
func (d *acctDriver) verifyChain(id string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	res := d.results[id]
	chain := d.chains[id]
	if chain == nil || len(chain.runs) == 0 {
		d.violate("%s: no runs listed", id)
		return 0
	}
	for uid, n := range chain.accepted {
		if n > 1 {
			d.crossRunRedeliveries.Add(int64(n - 1))
		}
		if chain.completed[uid] != n {
			d.violate("%s: update %s accepted %d times, completed %d times", id, uid, n, chain.completed[uid])
		}
	}
	for uid := range res.updateResults {
		if chain.accepted[uid] == 0 {
			d.violate("%s: update %s returned a result but is not in any history", id, uid)
		}
	}
	cleanups := 0
	for step, n := range chain.steps {
		if strings.HasPrefix(step, "cleanup-") {
			cleanups += n
			continue
		}
		if n != 1 {
			d.violate("%s: activity step %s scheduled %d times across the chain", id, step, n)
		}
	}
	sort.Slice(chain.runs, func(i, j int) bool { return chain.runs[i].gen < chain.runs[j].gen })
	last := chain.runs[len(chain.runs)-1]
	for _, r := range chain.runs[:len(chain.runs)-1] {
		if r.status != "continued_as_new" {
			d.violate("%s: run %s (gen %d) is %s, not continued_as_new", id, r.runID, r.gen, r.status)
		}
	}
	if res.cancelled {
		if last.status != "cancelled" {
			d.violate("%s: cancelled, last run %s (gen %d) is %s", id, last.runID, last.gen, last.status)
		}
		if cleanups != 1 {
			d.violate("%s: cleanup activity scheduled %d times", id, cleanups)
		}
		return len(chain.runs)
	}
	if res.abandoned {
		d.violate("%s: chain abandoned after a failed update; last run %s (gen %d) is %s", id, last.runID, last.gen, last.status)
		return len(chain.runs)
	}
	if last.status != "completed" {
		d.violate("%s: last run %s (gen %d) is %s", id, last.runID, last.gen, last.status)
		return len(chain.runs)
	}
	balance := int64(numInt(last.output["balance"]))
	updates, signals := numInt(last.output["updates"]), numInt(last.output["signals"])
	if balance != res.balance || updates != res.updates || signals != res.signals {
		d.violate("%s: output balance %d updates %d signals %d, client acknowledged balance %d updates %d signals %d",
			id, balance, updates, signals, res.balance, res.updates, res.signals)
	}
	return len(chain.runs)
}

type updateSummary struct {
	Count    int            `json:"count"`
	P50      string         `json:"p50"`
	P99      string         `json:"p99"`
	Max      string         `json:"max"`
	Errors   map[string]int `json:"errors_seen"`
	Outcomes map[string]int `json:"outcomes"`
}

func (d *acctDriver) summary() updateSummary {
	d.mu.Lock()
	defer d.mu.Unlock()
	lat := slices.Clone(d.latencies)
	slices.Sort(lat)
	s := updateSummary{Count: len(lat), Errors: d.errs, Outcomes: d.outcomes}
	if len(lat) > 0 {
		s.P50 = lat[len(lat)/2].Round(time.Millisecond).String()
		s.P99 = lat[len(lat)*99/100].Round(time.Millisecond).String()
		s.Max = lat[len(lat)-1].Round(time.Millisecond).String()
	}
	return s
}

// numInt 把 JSON 解出的数字（float64、json.Number、整数）转成 int。
func numInt(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	case json.Number:
		i, _ := n.Int64()
		return int(i)
	}
	return -1
}

// acctSample 是两次 soak 采样之间 r5-acct 的 Update 延迟与链状态。
type acctSample struct {
	Updates int    `json:"updates"`
	P50     string `json:"p50,omitempty"`
	P99     string `json:"p99,omitempty"`
	Max     string `json:"max,omitempty"`
	Chains  int    `json:"chains"`
	Retries int64  `json:"update_retries"`
}

func (d *acctDriver) window() acctSample {
	d.mu.Lock()
	defer d.mu.Unlock()
	lat := slices.Clone(d.latencies[d.windowStart:])
	d.windowStart = len(d.latencies)
	slices.Sort(lat)
	out := acctSample{Updates: len(lat), Chains: len(d.results), Retries: d.updateRetries.Load()}
	if len(lat) > 0 {
		out.P50 = lat[len(lat)/2].Round(time.Millisecond).String()
		out.P99 = lat[len(lat)*99/100].Round(time.Millisecond).String()
		out.Max = lat[len(lat)-1].Round(time.Millisecond).String()
	}
	return out
}

var goroutineTotal = regexp.MustCompile(`goroutine profile: total ([0-9]+)`)

// goroutineCount 读 127.0.0.1:port 的 pprof goroutine 总数；读不到时返回 -1。
func goroutineCount(ctx context.Context, port int) int {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/debug/pprof/goroutine?debug=1", port), nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return -1
	}
	defer resp.Body.Close()
	head := make([]byte, 256)
	n, _ := io.ReadFull(resp.Body, head)
	m := goroutineTotal.FindSubmatch(head[:n])
	if m == nil {
		return -1
	}
	v := 0
	fmt.Sscanf(string(m[1]), "%d", &v)
	return v
}

// acctLoop 每 -acct-every 启动一条 r5-acct 链；每条链结束后立即核对（retention GC 回收之前）。
func (s *soak) acctLoop(ctx context.Context, start, end time.Time, waiters *sync.WaitGroup) {
	for i := 0; ; i++ {
		at := start.Add(time.Duration(i) * s.cfg.AcctEvery)
		if !at.Before(end) || sleepCtx(ctx, time.Until(at)) != nil {
			return
		}
		id := fmt.Sprintf("soak-acct-%05d", i)
		cancelAt := -1
		if i%7 == 6 {
			cancelAt = s.cfg.AcctK / 2
		}
		waiters.Add(1)
		go func() {
			defer waiters.Done()
			began := time.Now()
			s.acct.drive(ctx, acctPlan{ID: id, K: s.cfg.AcctK, PerGen: s.cfg.AcctPerGen, CancelAt: cancelAt, Gap: s.cfg.AcctGap, TimerMs: 2000, BookMs: s.cfg.Activity.Milliseconds(), Pace: true})
			for ctx.Err() == nil {
				d, err := s.c.DescribeWorkflowExecution(ctx, id, "")
				if err == nil && d.Status != client.WorkflowExecutionStatusRunning && d.Status != "continued_as_new" {
					break
				}
				if time.Since(began) > 20*time.Minute {
					s.violate("%s: chain still running 20m after its start", id)
					return
				}
				_ = sleepCtx(ctx, 2*time.Second)
			}
			if sleepCtx(ctx, s.cfg.VerifyDelay) != nil {
				return
			}
			page, err := s.c.ListWorkflow(ctx, client.ListWorkflowOptions{WorkflowID: id, Limit: 1000})
			if err != nil {
				s.violate("%s: list runs: %v", id, err)
				return
			}
			for _, info := range page.Executions {
				events, err := fetchHistory(ctx, s.c, info.WorkflowID, info.RunID)
				if err != nil {
					s.violate("%s: history of %s: %v", id, info.RunID, err)
					return
				}
				for _, p := range checkHistory(events) {
					s.violate("%s %s: history: %s", id, info.RunID, p)
				}
				for _, p := range s.acct.collect(events, info) {
					s.violate("%s %s: %s", id, info.RunID, p)
				}
			}
			s.acct.verifyChain(id)
		}()
	}
}
