-- 0005：持久定时队列的两个到期列（解耦改造步 5）。只加列与索引；已发布的迁移不再修改。
--
-- 到期事项不另建 timer 表：state 表上的到期列就是索引，随 state 在同一个事务里写入，leader 上的到期扫描器按窗口读出
-- 到期的事项触发。已有的到期列是 tenuto_runs.deadline_at / run_deadline_at、tenuto_timer_states.deadline、
-- tenuto_activity_states.timeout_at；这里补上 Workflow Task 的两个：
--   workflow_task_timeout_at  已 started 的 open WFT 的 start-to-close 截止时间，state 写回时由 WFT 投影计算；
--   workflow_task_retry_at    blocked 的 Run 重试 WFT 的时刻，WFT 失败的事务按退避参数写入，WFT 生命周期事件清空。
--
-- 不回填：已 started 的 WFT 与 blocked 的 Run 在列为 NULL 时由扫描器按 state 现算（滚动升级期间上一版本副本写下的行
-- 同样如此），之后这一行的下一次写回补上到期列。
ALTER TABLE `tenuto_execution_states`
  ADD COLUMN `workflow_task_timeout_at` DATETIME(3) NULL AFTER `open_workflow_task_scheduled_at`,
  ADD COLUMN `workflow_task_retry_at` DATETIME(3) NULL AFTER `workflow_task_timeout_at`,
  ADD INDEX `idx_wf_exec_states_wft_timeout` (`workflow_task_timeout_at`),
  ADD INDEX `idx_wf_exec_states_wft_retry` (`workflow_task_retry_at`);
