-- 0009：Schedule 记录最近一次启动的 Workflow ID。已发布的迁移不再修改。
--
-- SKIP 原先用 last_run_id 反查上一次的执行链。Continue-As-New 与失败重试的每一代是独立的 Run，第一代被保留期回收后
-- 反查不到，会并行启动第二条链。last_workflow_id 按 Workflow ID 找执行链的最新一代。存量行分两步回填：
--   1. last_run_id 的 Run 还在：取它的 Workflow ID。
--   2. 这个 Schedule 有仍在运行的执行链：改取那条链（有多条时取最晚启动的）。覆盖 last_run_id 的 Run 已回收、与启动后没有
--      记下 last_run_id 的行。Schedule 启动的 Workflow ID 是 schedule-<id>-<UTC RFC 3339 秒级时刻>，去掉 9 个字符的前缀与
--      21 个字符的时刻后缀得到 Schedule ID。
-- 其余的行没有运行中的执行链，留空，下一次启动时写入。
ALTER TABLE `tenuto_schedules`
  ADD COLUMN `last_workflow_id` VARCHAR(191) NOT NULL DEFAULT '' AFTER `last_run_id`;

UPDATE `tenuto_schedules` s
  JOIN `tenuto_runs` r ON r.`id` = s.`last_run_id`
   SET s.`last_workflow_id` = r.`workflow_id`
 WHERE s.`last_workflow_id` = '';

UPDATE `tenuto_schedules` s
  JOIN (
    SELECT `namespace`, SUBSTRING(`workflow_id`, 10, CHAR_LENGTH(`workflow_id`) - 30) AS `schedule_id`, MAX(`workflow_id`) AS `workflow_id`
      FROM `tenuto_runs`
     WHERE `status` = 'running' AND `is_current` AND `workflow_id` LIKE 'schedule-%Z' AND CHAR_LENGTH(`workflow_id`) > 30
     GROUP BY `namespace`, `schedule_id`
  ) r ON r.`namespace` = s.`namespace` AND r.`schedule_id` = s.`id`
   SET s.`last_workflow_id` = r.`workflow_id`
 WHERE s.`last_workflow_id` <> r.`workflow_id`;
