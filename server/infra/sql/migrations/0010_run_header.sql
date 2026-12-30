-- 0010：Run 与 Schedule 保存启动时从调用方 ctx 取出的值（header），每个 Activity Task 都带上。
--
-- 列加在表的末尾并允许 NULL：MySQL 8.0.12 起是 INSTANT 操作，不重建表。存量的 Run 与 Schedule 没有这些值，不回填。
ALTER TABLE `tenuto_runs` ADD COLUMN `header_json` LONGBLOB;

ALTER TABLE `tenuto_schedules` ADD COLUMN `header_json` LONGBLOB;
