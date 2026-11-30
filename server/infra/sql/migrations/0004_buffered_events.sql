-- 0004：Run 的缓冲事件表 tenuto_buffered_events（解耦改造步 4）。只加表；已发布的迁移不再修改。
--
-- Workflow Task started 期间到达的事实进这张表，WFT 关闭时按 seq 顺序写入 tenuto_events 并删除（buffered events）。
-- 本版本只读、只 flush，不写入新行；下一版本开始写入。上一版本不读这张表，库升级后它照常运行。
-- 锁层级 L2：只在持有 Run 的 execution state 行锁之后按主键 (run_id, seq) 等值读写，flush 一律加锁读（FOR UPDATE）。
-- 去重在按主键读出的行里比对 dedupe_key，不建 (run_id, dedupe_key) 索引：有它时优化器会改走它，加锁读锁住相邻 Run 共享的间隙。
CREATE TABLE `tenuto_buffered_events` (
  `run_id`           VARCHAR(191) NOT NULL,
  `seq`              BIGINT       NOT NULL,
  `type`             VARCHAR(128) NOT NULL,
  `dedupe_key`       VARCHAR(400),
  `timestamp`        DATETIME(3)  NOT NULL,
  -- event_size_bytes 是准入时按最大事件 ID 估算的尺寸，计入 History 硬上限。
  `event_size_bytes` BIGINT       NOT NULL DEFAULT 0,
  `event_json`       LONGBLOB     NOT NULL,
  PRIMARY KEY (`run_id`, `seq`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
