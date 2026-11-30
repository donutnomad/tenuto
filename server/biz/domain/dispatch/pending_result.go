package dispatch

// WorkflowDispatchResult 统计一轮全量补偿补写的投递意图数（早于投递意图的版本留下的待领取任务）。
type WorkflowDispatchResult struct {
	WorkflowTasks int `json:"workflow_tasks"`
	ActivityTasks int `json:"activity_tasks"`
}
