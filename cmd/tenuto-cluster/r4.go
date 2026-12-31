package main

// r4 是第四轮审查（D2）的端到端场景：在真实副本、Worker 与 MySQL 上注入故障，核对 Run 都结束、没有重复执行、
// History 与 state 一致、API 显示的状态正确。每个场景用一个新库：
//
//	tenuto-cluster r4 -scenario hb|sig|sched|reset|sa -db tenuto_e2e_r4_<x> -replicas 2 -workers 2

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
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/donutnomad/tenuto/cmd/tenuto-cluster/workload"
	"github.com/donutnomad/tenuto/internal/executor/interpreter"
	"github.com/donutnomad/tenuto/program"
	"github.com/donutnomad/tenuto/protocol/history"
	"github.com/donutnomad/tenuto/protocol/runtimeapi"
	"github.com/donutnomad/tenuto/sdk/client"
)

type r4Config struct {
	commonConfig
	Scenario string
	N        int
	K        int
	Deadline time.Duration
	Settle   time.Duration
	Down     time.Duration
}

type r4Report struct {
	Scenario   string              `json:"scenario"`
	Notes      []string            `json:"notes"`
	Violations []string            `json:"violations"`
	Warnings   []string            `json:"warnings"`
	Runs       map[string]int      `json:"runs_by_status"`
	Timeline   []faultEvent        `json:"timeline"`
	Executions executionReport     `json:"executions"`
	Database   dbReport            `json:"database"`
	Extra      map[string]any      `json:"extra,omitempty"`
	mu         sync.Mutex          `json:"-"`
	completed  map[activityKey]int `json:"-"`
}

func (r *r4Report) violate(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	msg := fmt.Sprintf(format, args...)
	fmt.Println("VIOLATION:", msg)
	r.Violations = append(r.Violations, msg)
}

func (r *r4Report) note(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	msg := fmt.Sprintf(format, args...)
	fmt.Printf("%s note: %s\n", time.Now().Format("15:04:05.000"), msg)
	r.Notes = append(r.Notes, msg)
}

func runR4(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("r4", flag.ExitOnError)
	var cfg r4Config
	cfg.register(fs, "", true)
	fs.StringVar(&cfg.Scenario, "scenario", "", "hb|sig|sched|reset|sa")
	fs.IntVar(&cfg.N, "n", 20, "workflows")
	fs.IntVar(&cfg.K, "k", 100, "signals per workflow (sig)")
	fs.DurationVar(&cfg.Deadline, "deadline", 10*time.Minute, "wait for every run to close")
	fs.DurationVar(&cfg.Settle, "settle", 45*time.Second, "wait before the database checks")
	fs.DurationVar(&cfg.Down, "down", 150*time.Second, "downtime (sched)")
	fs.DurationVar(&timerStuckAfter, "timer-stuck-after", timerStuckAfter, "violation when a user timer fires later than this after its deadline (catches unbounded stalls, not an SLA)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := cfg.validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.Out, 0o755); err != nil {
		return err
	}
	db, err := createDatabase(ctx, cfg.DSN, cfg.DB)
	if err != nil {
		return err
	}
	defer finishDatabase(db, cfg.Keep)
	serverBin, err := buildServer(ctx, cfg.commonConfig)
	if err != nil {
		return err
	}
	cl, err := startCluster(ctx, cfg.commonConfig, db, serverBin)
	if err != nil {
		return err
	}
	defer cl.shutdown()
	c, err := dialCluster(cl, "tenuto-cluster-r4")
	if err != nil {
		return err
	}
	defer c.Close()
	fmt.Printf("cluster ready: %d replicas, %d workers, lb %s, out %s\n", cfg.Replicas, cfg.Workers, cl.lb.url(), cfg.Out)
	rep := &r4Report{Scenario: cfg.Scenario, Runs: map[string]int{}, completed: map[activityKey]int{}, Extra: map[string]any{}}
	var expect func(events []history.Event, info client.WorkflowExecutionInfo) []string
	switch cfg.Scenario {
	case "hb":
		expect, err = scenarioHeartbeat(ctx, cl, c, cfg, rep)
	case "sig":
		expect, err = scenarioSignals(ctx, cl, c, cfg, rep)
	case "sched":
		expect, err = scenarioSchedule(ctx, cl, c, cfg, rep)
	case "reset":
		expect, err = scenarioReset(ctx, cl, c, cfg, rep)
	case "sa":
		expect, err = scenarioSearchAttributes(ctx, cl, c, cfg, rep)
	default:
		return fmt.Errorf("unknown -scenario %q", cfg.Scenario)
	}
	if err != nil {
		return err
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
	checkEveryRun(ctx, c, db.db, cfg.Namespace, rep, expect)
	checkScheduleRuns(rep)
	checkResetRuns(rep)
	if saCheck != nil {
		saCheck()
	}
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
	if rep.Database, err = checkDatabase(ctx, db.db, cfg.Namespace, cl.faultLog()); err != nil {
		rep.violate("database checks: %v", err)
	}
	rep.Violations = append(rep.Violations, rep.Database.Violations...)
	rep.Warnings = append(rep.Warnings, rep.Database.Warnings...)
	if err := writeJSON(filepath.Join(cfg.Out, "r4-summary.json"), rep); err != nil {
		return err
	}
	fmt.Printf("\n==== r4 %s ====\nruns: %v\nexecutions per activity: %v  re-exec causes: %v\n", cfg.Scenario, rep.Runs, rep.Executions.Distribution, rep.Executions.CausesSummary)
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

// checkEveryRun 列出 namespace 的全部 Run，逐个核对 History 不变式、重放、Describe 与列表、库内 Run 行的状态一致，
// 再交给场景的 expect。
func checkEveryRun(ctx context.Context, c client.Client, db *sql.DB, namespace string, rep *r4Report, expect func([]history.Event, client.WorkflowExecutionInfo) []string) {
	configs := map[string]*program.WorkflowConfig{}
	for _, definition := range workloadDefinitionsFor(replayAcctV2) {
		id, data, err := definition.Load()
		if err != nil {
			rep.violate("load %v", err)
			return
		}
		var config program.WorkflowConfig
		_ = json.Unmarshal(data, &config)
		configs[id] = &config
	}
	var infos []client.WorkflowExecutionInfo
	token := ""
	seen := map[string]bool{}
	for {
		page, err := c.ListWorkflow(ctx, client.ListWorkflowOptions{Limit: 200, NextPageToken: token})
		if err != nil {
			rep.violate("list runs: %v", err)
			return
		}
		for _, info := range page.Executions {
			if seen[info.RunID] {
				rep.violate("list returned run %s twice", info.RunID)
			}
			seen[info.RunID] = true
			infos = append(infos, info)
		}
		if page.NextPageToken == "" {
			break
		}
		token = page.NextPageToken
	}
	var dbCount int
	if db != nil {
		_ = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM tenuto_runs WHERE namespace = ?", namespace).Scan(&dbCount)
	}
	if db != nil && dbCount != len(infos) {
		rep.violate("list pages returned %d runs, tenuto_runs has %d", len(infos), dbCount)
	}
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup
	for _, info := range infos {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			problems := checkOneRun(ctx, c, db, configs, info, rep, expect)
			rep.mu.Lock()
			rep.Runs[info.WorkflowType+"/"+string(info.Status)]++
			rep.mu.Unlock()
			for _, p := range problems {
				rep.violate("%s %s (%s): %s", info.WorkflowID, info.RunID, info.Status, p)
			}
		}()
	}
	wg.Wait()
}

func checkOneRun(ctx context.Context, c client.Client, db *sql.DB, configs map[string]*program.WorkflowConfig, info client.WorkflowExecutionInfo, rep *r4Report, expect func([]history.Event, client.WorkflowExecutionInfo) []string) []string {
	var problems []string
	events, err := fetchHistory(ctx, c, info.WorkflowID, info.RunID)
	if err != nil {
		return []string{fmt.Sprintf("read history: %v", err)}
	}
	desc, err := c.DescribeWorkflowExecution(ctx, info.WorkflowID, info.RunID)
	if err != nil {
		problems = append(problems, fmt.Sprintf("describe: %v", err))
	} else if desc.Status != info.Status {
		problems = append(problems, fmt.Sprintf("describe status %s, list status %s", desc.Status, info.Status))
	}
	var rowStatus, stateStatus string
	if db != nil {
		_ = db.QueryRowContext(ctx, "SELECT r.status, COALESCE(s.status,'') FROM tenuto_runs r LEFT JOIN tenuto_execution_states s ON s.run_id=r.id WHERE r.id=?", info.RunID).Scan(&rowStatus, &stateStatus)
	} else {
		rowStatus, stateStatus = string(info.Status), string(info.Status)
	}
	if rowStatus != string(info.Status) || stateStatus != string(info.Status) {
		problems = append(problems, fmt.Sprintf("db run row %q state %q, api %s", rowStatus, stateStatus, info.Status))
	}
	if info.HistoryLength != 0 && info.HistoryLength != len(events) {
		problems = append(problems, fmt.Sprintf("list history_length %d, history has %d events", info.HistoryLength, len(events)))
	}
	if info.Status == client.WorkflowExecutionStatusRunning {
		problems = append(problems, "still running")
		return problems
	}
	for _, p := range checkHistory(events) {
		problems = append(problems, "history: "+p)
	}
	last := events[len(events)-1]
	if want := closingStatus(last); want != "" && want != string(info.Status) {
		problems = append(problems, fmt.Sprintf("closing event is %s but status is %s", last.EventType(), info.Status))
	}
	if config := configs[info.WorkflowType]; config != nil && (last.WorkflowCompleted != nil || last.WorkflowFailed != nil) {
		if err := (interpreter.Host{}).ReplayHistory(ctx, config, events); err != nil {
			problems = append(problems, "replay: "+err.Error())
		}
	}
	facts := extractFacts(events)
	rep.mu.Lock()
	for activityID, attempt := range facts.CompletedAttempts {
		rep.completed[activityKey{RunID: info.RunID, ActivityID: activityID}] = attempt
	}
	rep.mu.Unlock()
	if expect != nil {
		problems = append(problems, expect(events, info)...)
	}
	return problems
}

func closingStatus(e history.Event) string {
	switch {
	case e.WorkflowCompleted != nil:
		return string(client.WorkflowExecutionStatusCompleted)
	case e.WorkflowFailed != nil:
		return string(client.WorkflowExecutionStatusFailed)
	case e.WorkflowTerminated != nil:
		return "terminated"
	case e.WorkflowCancelled != nil:
		return "cancelled"
	case e.WorkflowContinuedAsNew != nil:
		return "continued_as_new"
	}
	return ""
}

// ── 故障工具 ──

func (cl *cluster) killReplica(i int) {
	cl.lb.setUp(i, false)
	cl.recordFault("kill-replica", replicaName(i))
	_ = cl.replicas[i].kill()
}

func (cl *cluster) restartReplica(ctx context.Context, i int) {
	cl.recordFault("restart", replicaName(i))
	if err := cl.startReplica(ctx, i); err != nil {
		fmt.Println("restart failed:", err)
	}
}

func (cl *cluster) pauseWorker(i int, d time.Duration) {
	w := cl.workers[i]
	cl.recordFault("pause-worker", w.name)
	_ = w.signal(syscall.SIGSTOP)
	time.AfterFunc(d, func() {
		cl.recordFault("resume", w.name)
		_ = w.signal(syscall.SIGCONT)
	})
}

func (cl *cluster) pauseReplica(i int, d time.Duration) {
	r := cl.replicas[i]
	cl.lb.setUp(i, false)
	cl.recordFault("pause-replica", r.name)
	_ = r.signal(syscall.SIGSTOP)
	time.AfterFunc(d, func() {
		cl.recordFault("resume", r.name)
		_ = r.signal(syscall.SIGCONT)
		cl.lb.setUp(i, true)
	})
}

func (cl *cluster) leaderIndex(ctx context.Context) int {
	leader, err := cl.db.reconcilerLeader(ctx)
	if err != nil {
		return 0
	}
	for i := range cl.replicas {
		if replicaNodeID(i) == leader {
			return i
		}
	}
	return 0
}

func retryCall(ctx context.Context, within time.Duration, fn func() error) error {
	var n atomic.Int64
	return retry(ctx, within, &n, fn)
}

func decodeClosing(events []history.Event, out any) error {
	return decodeOutput(events[len(events)-1], out)
}

// ── hb：心跳超时与 Worker 暂停 ──

func scenarioHeartbeat(ctx context.Context, cl *cluster, c client.Client, cfg r4Config, rep *r4Report) (func([]history.Event, client.WorkflowExecutionInfo) []string, error) {
	for i := range cfg.N {
		id := fmt.Sprintf("hb-%03d", i)
		if err := retryCall(ctx, time.Minute, func() error {
			_, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id}, "r4-hb", map[string]any{"key": id, "work_ms": 15000})
			if errors.Is(err, client.ErrWorkflowExecutionAlreadyStarted) {
				return nil
			}
			return err
		}); err != nil {
			return nil, err
		}
	}
	// 5s：暂停 worker-0 8s（心跳超时 3s），它的 attempt 超时后在 worker-1 重试；恢复后旧 attempt 继续跑完并上报。
	_ = sleepCtx(ctx, 5*time.Second)
	cl.pauseWorker(0, 8*time.Second)
	// 20s：kill -9 leader 副本 10s。
	_ = sleepCtx(ctx, 15*time.Second)
	leader := cl.leaderIndex(ctx)
	cl.killReplica(leader)
	_ = sleepCtx(ctx, 10*time.Second)
	cl.restartReplica(ctx, leader)
	// 35s：暂停 worker-1 6s。
	_ = sleepCtx(ctx, 5*time.Second)
	cl.pauseWorker(1, 6*time.Second)
	_ = sleepCtx(ctx, 7*time.Second)
	return func(events []history.Event, info client.WorkflowExecutionInfo) []string {
		var problems []string
		if info.Status != client.WorkflowExecutionStatusCompleted {
			return []string{"not completed"}
		}
		var out struct {
			Value int64 `json:"value"`
		}
		if err := decodeClosing(events, &out); err != nil {
			return []string{err.Error()}
		}
		if want := workload.StepValue(info.WorkflowID, "beat"); out.Value != want {
			problems = append(problems, fmt.Sprintf("value %d want %d", out.Value, want))
		}
		hbTimeouts := 0
		for _, e := range events {
			if e.ActivityTimedOut != nil {
				hbTimeouts++
			}
		}
		rep.mu.Lock()
		rep.Extra["activity_timeouts"] = toInt(rep.Extra["activity_timeouts"]) + hbTimeouts
		rep.mu.Unlock()
		return problems
	}, nil
}

func toInt(v any) int {
	n, _ := v.(int)
	return n
}

// ── sig：Signal 风暴，固定 request ID 重试，期间 kill 与暂停副本 ──

func scenarioSignals(ctx context.Context, cl *cluster, c client.Client, cfg r4Config, rep *r4Report) (func([]history.Event, client.WorkflowExecutionInfo) []string, error) {
	httpc := &http.Client{Timeout: 15 * time.Second}
	post := func(req runtimeapi.WorkflowRuntimeInteractionRequest) error {
		body, _ := json.Marshal(req)
		resp, err := httpc.Post(cl.lb.url()+runtimeapi.WorkflowRuntimeSignalPath, "application/json", bytes.NewReader(body))
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		if resp.StatusCode/100 != 2 {
			return fmt.Errorf("signal: HTTP %d: %s", resp.StatusCode, data)
		}
		return nil
	}
	for i := range cfg.N {
		id := fmt.Sprintf("sig-%03d", i)
		if err := retryCall(ctx, time.Minute, func() error {
			_, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id}, "r4-sig", map[string]any{"key": id, "expect": cfg.K})
			if errors.Is(err, client.ErrWorkflowExecutionAlreadyStarted) {
				return nil
			}
			return err
		}); err != nil {
			return nil, err
		}
	}
	type job struct {
		id  string
		seq int
	}
	jobs := make(chan job)
	var wg sync.WaitGroup
	var sent, retries, failed atomic.Int64
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				input, _ := json.Marshal(map[string]any{"seq": j.seq})
				var m map[string]any
				_ = json.Unmarshal(input, &m)
				req := runtimeapi.WorkflowRuntimeInteractionRequest{
					Namespace: cfg.Namespace, WorkflowID: j.id, Name: "add", Input: m,
					RequestID: fmt.Sprintf("%s-sig-%d", j.id, j.seq),
				}
				if err := retry(ctx, 3*time.Minute, &retries, func() error { return post(req) }); err != nil {
					failed.Add(1)
					fmt.Printf("signal %s/%d gave up: %v\n", j.id, j.seq, err)
					continue
				}
				sent.Add(1)
			}
		}()
	}
	faultsDone := make(chan struct{})
	go func() {
		defer close(faultsDone)
		_ = sleepCtx(ctx, 4*time.Second)
		cl.killReplica(1)
		_ = sleepCtx(ctx, 8*time.Second)
		cl.restartReplica(ctx, 1)
		_ = sleepCtx(ctx, 3*time.Second)
		// 暂停副本 0 15s：它持有的 Workflow Task 超时（缺省 10s）后由副本 1 接手，恢复后旧的完成应被拒绝。
		cl.pauseReplica(0, 15*time.Second)
		_ = sleepCtx(ctx, 20*time.Second)
		for _, p := range cl.dbProxy {
			p.dropAll()
		}
		cl.recordFault("db-drop", "all")
	}()
	for seq := 1; seq <= cfg.K; seq++ {
		for i := range cfg.N {
			jobs <- job{id: fmt.Sprintf("sig-%03d", i), seq: seq}
		}
	}
	close(jobs)
	wg.Wait()
	<-faultsDone
	rep.note("signals sent %d, client retries %d, gave up %d", sent.Load(), retries.Load(), failed.Load())
	wantSum := int64(cfg.K * (cfg.K + 1) / 2)
	return func(events []history.Event, info client.WorkflowExecutionInfo) []string {
		if info.WorkflowType != "r4-sig" {
			return nil
		}
		var problems []string
		signals := map[string]int{}
		wftTimeouts := 0
		for _, e := range events {
			if e.WorkflowSignaled != nil {
				signals[e.WorkflowSignaled.RequestID]++
			}
			if e.WorkflowTaskTimedOut != nil {
				wftTimeouts++
			}
		}
		for rid, n := range signals {
			if n > 1 {
				problems = append(problems, fmt.Sprintf("signal %s recorded %d times", rid, n))
			}
		}
		if len(signals) != cfg.K {
			problems = append(problems, fmt.Sprintf("%d distinct signals in history, want %d", len(signals), cfg.K))
		}
		rep.mu.Lock()
		rep.Extra["wft_timeouts"] = toInt(rep.Extra["wft_timeouts"]) + wftTimeouts
		rep.mu.Unlock()
		if info.Status != client.WorkflowExecutionStatusCompleted {
			return append(problems, "not completed")
		}
		var out struct {
			Count int   `json:"count"`
			Sum   int64 `json:"sum"`
			Value int64 `json:"value"`
		}
		if err := decodeClosing(events, &out); err != nil {
			return append(problems, err.Error())
		}
		if out.Count != cfg.K || out.Sum != wantSum || out.Value != workload.StepValue(info.WorkflowID, "done") {
			problems = append(problems, fmt.Sprintf("output %+v, want count %d sum %d", out, cfg.K, wantSum))
		}
		return problems
	}, nil
}

// ── sched：Schedule 跨越全部副本停机 ──

func scenarioSchedule(ctx context.Context, cl *cluster, c client.Client, cfg r4Config, rep *r4Report) (func([]history.Event, client.WorkflowExecutionInfo) []string, error) {
	sc := c.ScheduleClient()
	created := time.Now()
	handles := []string{}
	for i, overlap := range []client.ScheduleOverlapPolicy{client.ScheduleOverlapPolicyAllowAll, client.ScheduleOverlapPolicySkip} {
		var h client.ScheduleHandle
		if err := retryCall(ctx, time.Minute, func() error {
			var err error
			h, err = sc.Create(ctx, client.ScheduleOptions{
				WorkflowType: workload.StepsWorkflowType, Args: []any{map[string]any{"key": fmt.Sprintf("sched-%d", i), "steps": 2, "timer_ms": 0, "activity_ms": 200}},
				CronExpression: "* * * * *", OverlapPolicy: overlap, CatchupWindow: 10 * time.Minute,
			})
			return err
		}); err != nil {
			return nil, err
		}
		handles = append(handles, h.GetID())
	}
	rep.note("schedules %v created at %s", handles, created.Format(time.RFC3339))
	// 等过一个到期点后 10s，然后在到期点前 2s kill 全部副本，停机 cfg.Down。
	nextMinute := created.Truncate(time.Minute).Add(2 * time.Minute)
	_ = sleepCtx(ctx, time.Until(nextMinute.Add(-2*time.Second)))
	downAt := time.Now()
	if cfg.Down > 0 {
		for i := range cl.replicas {
			cl.killReplica(i)
		}
		_ = sleepCtx(ctx, cfg.Down)
		var wg sync.WaitGroup
		for i := range cl.replicas {
			wg.Add(1)
			go func() { defer wg.Done(); cl.restartReplica(ctx, i) }()
		}
		wg.Wait()
	} else {
		// 暂停持有 schedule 锁的副本 40s（租约 15s），跨过一个到期点；另一个副本接手后它恢复，短时间内两个驱动并存。
		var holder string
		_ = cl.db.db.QueryRowContext(ctx, "SELECT leader_ip FROM tenuto_leader_lock WHERE lock_name = 'workflow:schedule-driver' AND expire_time >= NOW(3)").Scan(&holder)
		idx := 0
		for i := range cl.replicas {
			if replicaNodeID(i) == holder {
				idx = i
			}
		}
		rep.note("schedule driver holder %q -> pausing replica-%d", holder, idx)
		cl.pauseReplica(idx, 40*time.Second)
		_ = sleepCtx(ctx, 41*time.Second)
	}
	upAt := time.Now()
	rep.note("all replicas down %s .. %s", downAt.Format("15:04:05"), upAt.Format("15:04:05"))
	// 再跑过 2 个到期点；期间在到期点上 kill leader。
	next := upAt.Truncate(time.Minute).Add(time.Minute)
	_ = sleepCtx(ctx, time.Until(next.Add(-300*time.Millisecond)))
	leader := cl.leaderIndex(ctx)
	_ = sleepCtx(ctx, 600*time.Millisecond)
	cl.killReplica(leader)
	_ = sleepCtx(ctx, 5*time.Second)
	cl.restartReplica(ctx, leader)
	_ = sleepCtx(ctx, time.Until(next.Add(time.Minute+20*time.Second)))
	end := time.Now()
	for _, id := range handles {
		if err := sc.GetHandle(ctx, id).Pause(ctx); err != nil {
			rep.violate("pause %s: %v", id, err)
		}
		desc, err := sc.GetHandle(ctx, id).Describe(ctx)
		if err != nil {
			rep.violate("describe %s: %v", id, err)
			continue
		}
		rep.note("schedule %s: run_count=%d missed=%d dropped=%d start_failed=%d last=%v", id, desc.RunCount, desc.MissedCatchupWindow, desc.BufferDropped, desc.StartFailed, desc.LastRunAt)
		rep.Extra[id] = desc
	}
	// 期望：created 之后、end 之前的每个整分钟恰好一个 Run（catchup window 10m 覆盖停机）。
	var want []string
	for t := created.Truncate(time.Minute).Add(time.Minute); !t.After(end.Add(-5 * time.Second)); t = t.Add(time.Minute) {
		want = append(want, t.UTC().Format(time.RFC3339))
	}
	byID := map[string]int{}
	var mu sync.Mutex
	rep.Extra["sched_want"] = want
	rep.Extra["sched_handles"] = handles
	scheduleRunCounts = byID
	scheduleMu = &mu
	return func(events []history.Event, info client.WorkflowExecutionInfo) []string {
		mu.Lock()
		byID[info.WorkflowID]++
		mu.Unlock()
		if info.Status != client.WorkflowExecutionStatusCompleted {
			return []string{"not completed"}
		}
		return nil
	}, nil
}

var (
	scheduleRunCounts map[string]int
	scheduleMu        *sync.Mutex
)

func checkScheduleRuns(rep *r4Report) {
	if scheduleRunCounts == nil {
		return
	}
	want, _ := rep.Extra["sched_want"].([]string)
	handles, _ := rep.Extra["sched_handles"].([]string)
	scheduleMu.Lock()
	defer scheduleMu.Unlock()
	for _, h := range handles {
		got := map[string]int{}
		for id, n := range scheduleRunCounts {
			if strings.HasPrefix(id, "schedule-"+h+"-") {
				got[strings.TrimPrefix(id, "schedule-"+h+"-")] += n
			}
		}
		var missing, dup []string
		for _, t := range want {
			switch got[t] {
			case 0:
				missing = append(missing, t)
			case 1:
			default:
				dup = append(dup, fmt.Sprintf("%s x%d", t, got[t]))
			}
			delete(got, t)
		}
		var extra []string
		for t, n := range got {
			extra = append(extra, fmt.Sprintf("%s x%d", t, n))
		}
		sort.Strings(extra)
		rep.note("schedule %s: want %d fire times, missing %v, extra %v", h, len(want), missing, extra)
		if len(dup) > 0 {
			rep.violate("schedule %s started the same fire time more than once: %v", h, dup)
		}
		if len(missing) > 0 {
			rep.violate("schedule %s missed fire times inside the catch-up window: %v", h, missing)
		}
	}
}

// ── reset：批量 Reset，期间 kill leader ──

func scenarioReset(ctx context.Context, cl *cluster, c client.Client, cfg r4Config, rep *r4Report) (func([]history.Event, client.WorkflowExecutionInfo) []string, error) {
	for i := range cfg.N {
		id := fmt.Sprintf("rs-%03d", i)
		if err := retryCall(ctx, time.Minute, func() error {
			_, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id}, workload.StepsWorkflowType, map[string]any{"key": id, "steps": 2, "timer_ms": 0, "activity_ms": 100})
			if errors.Is(err, client.ErrWorkflowExecutionAlreadyStarted) {
				return nil
			}
			return err
		}); err != nil {
			return nil, err
		}
	}
	if err := waitAllClosed(ctx, c, 3*time.Minute); err != nil {
		return nil, err
	}
	var op *client.BatchOperation
	if err := retryCall(ctx, time.Minute, func() error {
		var err error
		op, err = c.StartBatchOperation(ctx, client.StartBatchOperationOptions{
			Type: client.BatchOperationTypeReset, ResetType: client.ResetTypeFirstWorkflowTask, Reason: "r4",
			Filter: client.ListWorkflowOptions{Statuses: []client.WorkflowExecutionStatus{client.WorkflowExecutionStatusCompleted}},
		})
		return err
	}); err != nil {
		return nil, err
	}
	rep.note("batch %s started: total=%d", op.ID, op.TotalCount)
	// 批量进行中 kill leader，5s 后再 kill 另一个副本。
	_ = sleepCtx(ctx, 1500*time.Millisecond)
	leader := cl.leaderIndex(ctx)
	cl.killReplica(leader)
	_ = sleepCtx(ctx, 8*time.Second)
	cl.restartReplica(ctx, leader)
	other := (leader + 1) % len(cl.replicas)
	cl.killReplica(other)
	_ = sleepCtx(ctx, 8*time.Second)
	cl.restartReplica(ctx, other)
	deadline := time.Now().Add(5 * time.Minute)
	for {
		cur, err := c.DescribeBatchOperation(ctx, op.ID)
		if err == nil {
			op = cur
			if cur.State != client.BatchOperationStatePending && cur.State != client.BatchOperationStateRunning {
				break
			}
		}
		if time.Now().After(deadline) {
			rep.violate("batch %s still %s after 5m", op.ID, op.State)
			break
		}
		_ = sleepCtx(ctx, time.Second)
	}
	rep.note("batch %s: state=%s total=%d ok=%d failed=%d skipped=%d errors=%v", op.ID, op.State, op.TotalCount, op.SucceededCount, op.FailedCount, op.SkippedCount, op.Errors)
	if op.SucceededCount+op.SkippedCount != cfg.N || op.FailedCount != 0 || op.State != client.BatchOperationStateCompleted {
		rep.violate("batch reset: state %s total %d succeeded %d skipped %d failed %d, want %d reset", op.State, op.TotalCount, op.SucceededCount, op.SkippedCount, op.FailedCount, cfg.N)
	}
	runsByID := map[string][]string{}
	var mu sync.Mutex
	resetRunCounts = runsByID
	resetMu = &mu
	resetN = cfg.N
	return func(events []history.Event, info client.WorkflowExecutionInfo) []string {
		mu.Lock()
		runsByID[info.WorkflowID] = append(runsByID[info.WorkflowID], string(info.Status))
		mu.Unlock()
		if info.Status != client.WorkflowExecutionStatusCompleted && info.Status != "terminated" {
			return []string{"unexpected status"}
		}
		if info.Status == client.WorkflowExecutionStatusCompleted {
			var out struct {
				Total int64 `json:"total"`
			}
			if err := decodeClosing(events, &out); err != nil {
				return []string{err.Error()}
			}
			if want := workload.ExpectedStepsTotal(info.WorkflowID, 2); out.Total != want {
				return []string{fmt.Sprintf("total %d want %d", out.Total, want)}
			}
		}
		return nil
	}, nil
}

var (
	resetRunCounts map[string][]string
	resetMu        *sync.Mutex
	resetN         int
)

func checkResetRuns(rep *r4Report) {
	if resetRunCounts == nil {
		return
	}
	resetMu.Lock()
	defer resetMu.Unlock()
	for i := range resetN {
		id := fmt.Sprintf("rs-%03d", i)
		if n := len(resetRunCounts[id]); n != 2 {
			rep.violate("%s has %d runs after one batch reset, want 2: %v", id, n, resetRunCounts[id])
		}
	}
}

// ── sa：带搜索属性的大量启动，期间 kill 副本 ──

func scenarioSearchAttributes(ctx context.Context, cl *cluster, c client.Client, cfg r4Config, rep *r4Report) (func([]history.Event, client.WorkflowExecutionInfo) []string, error) {
	tenants := 5
	faultsDone := make(chan struct{})
	go func() {
		defer close(faultsDone)
		_ = sleepCtx(ctx, 5*time.Second)
		cl.killReplica(0)
		_ = sleepCtx(ctx, 8*time.Second)
		cl.restartReplica(ctx, 0)
		_ = sleepCtx(ctx, 3*time.Second)
		for _, p := range cl.dbProxy {
			p.dropAll()
		}
		cl.recordFault("db-drop", "all")
	}()
	jobs := make(chan int)
	var wg sync.WaitGroup
	var retries atomic.Int64
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				id := fmt.Sprintf("sa-%04d", i)
				_ = retry(ctx, time.Minute, &retries, func() error {
					_, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id}, workload.StepsWorkflowType, map[string]any{"key": id, "steps": 1, "timer_ms": 2000, "activity_ms": 50})
					if errors.Is(err, client.ErrWorkflowExecutionAlreadyStarted) {
						return nil
					}
					return err
				})
				_ = retry(ctx, time.Minute, &retries, func() error {
					return c.UpsertSearchAttributes(ctx, id, "", map[string]string{"tenant": fmt.Sprintf("t%d", i%tenants), "batch": "r4"})
				})
			}
		}()
	}
	for i := range cfg.N {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	<-faultsDone
	rep.note("started %d with search attributes, client retries %d", cfg.N, retries.Load())
	saCheck = func() {
		total := 0
		for t := range tenants {
			want := 0
			for i := range cfg.N {
				if i%tenants == t {
					want++
				}
			}
			got := map[string]bool{}
			token := ""
			pages := 0
			for {
				page, err := c.ListWorkflow(ctx, client.ListWorkflowOptions{SearchAttributes: map[string]string{"tenant": fmt.Sprintf("t%d", t), "batch": "r4"}, Limit: 37, NextPageToken: token})
				if err != nil {
					rep.violate("list tenant t%d: %v", t, err)
					return
				}
				pages++
				if pages == 1 && page.Total != want {
					rep.violate("list tenant t%d total %d want %d", t, page.Total, want)
				}
				for _, e := range page.Executions {
					if got[e.RunID] {
						rep.violate("list tenant t%d returned %s twice", t, e.RunID)
					}
					got[e.RunID] = true
					if e.SearchAttributes["tenant"] != fmt.Sprintf("t%d", t) {
						rep.violate("list tenant t%d returned %s with attributes %v", t, e.WorkflowID, e.SearchAttributes)
					}
				}
				if page.NextPageToken == "" {
					break
				}
				token = page.NextPageToken
			}
			if len(got) != want {
				rep.violate("list tenant t%d paged %d runs want %d", t, len(got), want)
			}
			total += len(got)
		}
		rep.note("search attribute lists returned %d runs", total)
	}
	return func(events []history.Event, info client.WorkflowExecutionInfo) []string {
		var problems []string
		if info.Status != client.WorkflowExecutionStatusCompleted {
			problems = append(problems, "not completed")
		}
		upserts := 0
		for _, e := range events {
			if e.SearchAttributesUpserted != nil {
				upserts++
			}
		}
		if upserts != 1 {
			problems = append(problems, fmt.Sprintf("%d SearchAttributesUpserted events, want 1", upserts))
		}
		return problems
	}, nil
}

var saCheck func()
