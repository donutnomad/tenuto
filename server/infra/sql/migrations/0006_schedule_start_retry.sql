-- 0006：Schedule 启动失败的重试状态落库（解耦改造步 5）。只加列；已发布的迁移不再修改。
--
-- 到期点启动失败（暂时性错误）后按退避重试，最长 1 小时。重试状态原先只保存在 leader 进程内，leader 切换或重启后
-- 从第一次尝试重新计时；现在随 Schedule 落库：start_retry_fire_time 是在重试的到期点，start_retry_attempts 是已失败的
-- 次数，start_retry_at 是下一次尝试的时刻。只对 next_run_at 仍等于 start_retry_fire_time 的到期点有效，到期点启动或丢弃
-- 时清空。上一版本不读这三列，混跑期间它在自己进程内计时，行为与之前相同。
ALTER TABLE `tenuto_schedules`
  ADD COLUMN `start_retry_fire_time` DATETIME(3) AFTER `buffer_drop_until`,
  ADD COLUMN `start_retry_attempts` INT NOT NULL DEFAULT 0 AFTER `start_retry_fire_time`,
  ADD COLUMN `start_retry_at` DATETIME(3) AFTER `start_retry_attempts`;
