-- 0004：Run 的缓冲事件表 tenuto_buffered_events（解耦改造步 4）。只加表；已发布的迁移不再修改。
--
-- Workflow Task started 期间到达的事实进这张表，WFT 关闭时按 seq 顺序写入 tenuto_events 并删除（buffered events）。
-- 本版本只读、只 flush，不写入新行；下一版本开始写入。上一版本不读这张表，库升级后它照常运行。
-- 锁层级 L2：只在持有 Run 的 execution state 行锁之后读写，flush 一律加锁读（FOR UPDATE）。
CREATE TABLE `tenuto_buffered_events` (
  `run_id`           VARCHAR(191) NOT NULL,
  `seq`              BIGINT       NOT NULL,
  `type`             VARCHAR(128) NOT NULL,
  `dedupe_key`       VARCHAR(400),
  `timestamp`        DATETIME(3)  NOT NULL,
  -- event_size_bytes 是准入时按最大事件 ID 估算的尺寸，计入 History 硬上限。
  `event_size_bytes` BIGINT       NOT NULL DEFAULT 0,
  `event_json`       LONGBLOB     NOT NULL,
  PRIMARY KEY (`run_id`, `seq`),
  UNIQUE INDEX `idx_buffered_events_run_dedupe` (`run_id`, `dedupe_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
