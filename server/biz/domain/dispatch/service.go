package dispatch

import (
	"context"
	"time"

	"github.com/donutnomad/tenuto/protocol"
	"github.com/donutnomad/tenuto/server/biz/domain/clock"
)

type StickyAssignment struct {
	WorkerIdentity      string
	StickyGeneration    int64
	ExecutionGeneration int64
	Deadline            time.Time
}

type StickyAssignmentLookup func(runID string, now time.Time) (StickyAssignment, bool)

// Service 把任务签名后投进 Workflow 与 Activity 队列，每次调用 enqueue 一次。去重与补投记账由调用方的投递意图
// （execution.RunTask）负责；Workflow 任务的 sticky 路由经读端口在投递时解析。
type Service struct {
	workflow TaskQueue
	activity ActivityTaskQueueRouter
	encode   func(protocol.Task) (protocol.Task, error)
	sticky   StickyAssignmentLookup
	clock    clock.Clock
}

func NewService(
	workflow TaskQueue,
	activity ActivityTaskQueueRouter,
	encode func(protocol.Task) (protocol.Task, error),
	sticky StickyAssignmentLookup,
	clk clock.Clock,
) *Service {
	return &Service{workflow: workflow, activity: activity, encode: encode, sticky: sticky, clock: clk}
}

// DispatchWorkflow 投递一个 Workflow 任务：Run 有有效的 sticky 会话时定向投给它的 Worker，否则投进普通通道。
func (s *Service) DispatchWorkflow(ctx context.Context, task protocol.Task) error {
	task.Type = protocol.TaskTypeWorkflow
	task = NormalizeTask(task)
	if assignment, valid := s.sticky(task.RunID, s.clock.Now()); valid {
		task.WorkflowTaskRoute = protocol.WorkflowTaskRouteSticky
		task.StickyTarget = assignment.WorkerIdentity
		task.StickyGeneration = assignment.StickyGeneration
		task.ExecutionGeneration = assignment.ExecutionGeneration
		task.StickyScheduleToStartDeadline = assignment.Deadline
	}
	queueTask, err := s.encode(task)
	if err != nil {
		return err
	}
	queueTask.EnqueuedAt = s.clock.Now()
	if queueTask.WorkflowTaskRoute == protocol.WorkflowTaskRouteSticky {
		return s.workflow.EnqueueSticky(ctx, queueTask.StickyTarget, queueTask)
	}
	queueTask.WorkflowTaskRoute = protocol.WorkflowTaskRouteNormal
	return s.workflow.Enqueue(ctx, queueTask)
}

// DispatchActivity 把一个 Activity 任务投进它的 task queue。
func (s *Service) DispatchActivity(ctx context.Context, task protocol.Task) error {
	task.Type = protocol.TaskTypeActivity
	queueTask, err := s.encode(NormalizeTask(task))
	if err != nil {
		return err
	}
	queueTask.EnqueuedAt = s.clock.Now()
	return s.activity.Enqueue(ctx, queueTask.TaskQueue, queueTask)
}

// NormalizeTask 把任务整理成投递使用的形态：namespace 取默认值；Activity 任务的 attempt 从 1 起、task queue 取默认值；
// Workflow 任务的 attempt 固定为 0。
func NormalizeTask(task protocol.Task) protocol.Task {
	task.Namespace = protocol.NormalizeNamespace(task.Namespace)
	if task.Type == protocol.TaskTypeActivity {
		task.Attempt = max(task.Attempt, 1)
		task.TaskQueue = NormalizeActivityTaskQueue(task.TaskQueue)
		return task
	}
	task.Attempt = 0
	return task
}
