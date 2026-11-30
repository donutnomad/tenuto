-- 0003：sticky 会话移出 execution state 的 reducer（解耦改造步 3）。只加列与索引；已发布的迁移不再修改。
--
-- open_workflow_task_scheduled_at 投影待领取 WFT 的调度时间（WorkflowTaskProjection.OpenScheduledAt），sticky
-- schedule-to-start 期限从它推导；sticky_execution_generation 与 sticky_bound_event_id 记下 sticky 会话绑定时 Run 的
-- 执行代数与绑定所依据的 WorkflowTaskCompleted 事件 ID。会话的有效性按这些事实惰性判定（dispatch.StickySession）。
--
-- 不回填：已有绑定的 sticky_execution_generation 为 0，会话不再有效，每个有 sticky 的 Run 在升级后的下一个 WFT 走普通队列、
-- Worker 冷恢复一次，之后重新绑定；已有的待领取 WFT 的 open_workflow_task_scheduled_at 为 NULL，不进回落扫描，按普通投递
-- 处理。sticky_expires_at 与旧索引 idx_wf_exec_states_sticky_fallback 留给滚动升级期间的上一版本副本，下一版迁移删除。
ALTER TABLE `tenuto_execution_states`
  ADD COLUMN `open_workflow_task_scheduled_at` DATETIME(3) AFTER `open_workflow_task_event_id`,
  ADD COLUMN `sticky_execution_generation` BIGINT NOT NULL DEFAULT 0 AFTER `sticky_generation`,
  ADD COLUMN `sticky_bound_event_id` BIGINT NOT NULL DEFAULT 0 AFTER `sticky_execution_generation`,
  ADD INDEX `idx_wf_exec_states_sticky_open_wft` (`open_workflow_task_scheduled_at`, `sticky_worker_identity`);
