-- 0008：外部 Update 操作的记录表 tenuto_external_update_runs（v1.2.2）。已发布的迁移不再修改。

-- tenuto_external_update_runs 记下一次外部 Update 操作（workflow.UpdateWithStartWorkflow，request_id 由调用方 Run 与
-- Initiated 事件 ID 确定）由哪个 Run 接受：目标 Run 接受 Update 的事务同时插入这一行，主键冲突时事务回滚，执行者改在
-- 记录的 Run 上取结果。同一次操作至多被一个 Run 接受。行随接受它的 Run 在保留期删除时删除。锁层级 L3（叶子）。
CREATE TABLE `tenuto_external_update_runs` (
  `request_id` VARCHAR(191) NOT NULL,
  `run_id`     VARCHAR(191) NOT NULL,
  `created_at` DATETIME(3)  NOT NULL,
  PRIMARY KEY (`request_id`),
  INDEX `idx_external_update_runs_run_id` (`run_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
