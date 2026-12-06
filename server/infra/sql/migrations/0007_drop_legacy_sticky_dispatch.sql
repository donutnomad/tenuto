-- 0007：删除旧的 sticky 期限列与索引、已退役的任务派发记录表（解耦改造步 6 的 N+1）。
--
-- 执行前全部副本必须已是步 6 的 N 版或之后：N 之前的副本在迁移之后写 sticky 会话（写 sticky_expires_at）、整树删除
-- （删 tenuto_task_dispatches）会报 Unknown column / table。N 与步 5 都不读这一列与这张表。
ALTER TABLE `tenuto_execution_states`
  DROP INDEX `idx_wf_exec_states_sticky_fallback`,
  DROP COLUMN `sticky_expires_at`;

DROP TABLE `tenuto_task_dispatches`;
