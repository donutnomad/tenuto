-- 0002：投递意图（outbox）表 tenuto_run_tasks。已发布的迁移不再修改。

-- tenuto_run_tasks 是投递意图（outbox）：让 Run 需要一次 Workflow Task 或 Activity 投递的事务在同一事务里写一行，
-- 提交后由快路径或扫描器投进任务队列，领取任务的事务删除它。行只存键、陈旧判定字段与补投记账，
-- 任务载荷在投递时从 state 重建。锁层级 L3（叶子）：事务在 execution state 行与 Activity / timer / child 行之后写它。
CREATE TABLE `tenuto_run_tasks` (
  `run_id`             VARCHAR(191) NOT NULL,
  -- workflow_task、activity_task
  `kind`               VARCHAR(32)  NOT NULL,
  `scheduled_event_id` BIGINT       NOT NULL,
  `namespace`          VARCHAR(191) NOT NULL DEFAULT 'default',
  `attempt`            INT          NOT NULL DEFAULT 0,
  `stamp`              BIGINT       NOT NULL DEFAULT 0,
  -- 扫描器处理它的时刻：新写入 = 提交时刻 + 快路径宽限；延迟任务 = NextAttemptAt；投递后 = 下次补投时刻。
  `fire_at`            DATETIME(3)  NOT NULL,
  `deliveries`         INT          NOT NULL DEFAULT 0,
  `last_delivered_at`  DATETIME(3)  NULL,
  `last_error`         TEXT,
  `trace_context_json` BLOB,
  `created_at`         DATETIME(3)  NOT NULL,
  `updated_at`         DATETIME(3)  NOT NULL,
  PRIMARY KEY (`run_id`, `kind`, `scheduled_event_id`),
  INDEX `idx_run_tasks_fire_at` (`fire_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
