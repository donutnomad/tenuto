package dispatchrepo

import "time"

// ActivityWorkerVersionPO
// @Gsql
// @Setter(setter=false, patch=v2)
type ActivityWorkerVersionPO struct {
	Namespace    string `gorm:"column:namespace"`
	ActivityType string `gorm:"column:activity_type"`
	App          string `gorm:"column:app"`
	Identity     string `gorm:"column:identity"`
	BuildID      string `gorm:"column:build_id"`
	TaskQueue    string `gorm:"column:task_queue"`
	IsDefault    bool   `gorm:"column:is_default"`
	Weight       int    `gorm:"column:weight"`
	HeartbeatTTL string `gorm:"column:heartbeat_ttl"`
	// ContractsJSON 是 worker 为这一行的 ActivityType 上报的契约，跨服务重启保留。v1.2.10 及以前登记的行存着这个
	// worker 的全部契约，所以仍是数组，读取方按类型取用。
	ContractsJSON   []byte    `gorm:"column:contracts_json"`
	LastHeartbeatAt time.Time `gorm:"column:last_heartbeat_at"`
	ExpiresAt       time.Time `gorm:"column:expires_at"`
	CreatedAt       time.Time `gorm:"column:created_at"`
	UpdatedAt       time.Time `gorm:"column:updated_at"`
}

func (ActivityWorkerVersionPO) TableName() string { return "tenuto_activity_worker_versions" }

func (ActivityWorkerVersionPO) MysqlCreateTable() string {
	return `
CREATE TABLE IF NOT EXISTS tenuto_activity_worker_versions (
  namespace         VARCHAR(64)  NOT NULL DEFAULT 'default',
  activity_type     VARCHAR(128) NOT NULL,
  app               VARCHAR(191) NOT NULL DEFAULT '',
  identity          VARCHAR(128) NOT NULL,
  build_id          VARCHAR(64)  NOT NULL,
  task_queue        VARCHAR(64)  NOT NULL,
  is_default        TINYINT(1)   NOT NULL DEFAULT 0,
  weight            INT          NOT NULL DEFAULT 0,
  heartbeat_ttl     VARCHAR(64)  NOT NULL DEFAULT '',
  contracts_json    LONGBLOB,
  last_heartbeat_at DATETIME(3)  NOT NULL,
  expires_at        DATETIME(3)  NOT NULL,
  created_at        DATETIME(3)  NOT NULL,
  updated_at        DATETIME(3)  NOT NULL,
  PRIMARY KEY (namespace, activity_type, identity, build_id, task_queue),
  INDEX idx_activity_worker_versions_namespace (namespace),
  INDEX idx_activity_worker_versions_app (app),
  INDEX idx_activity_worker_versions_identity (identity),
  INDEX idx_activity_worker_versions_build_id (build_id),
  INDEX idx_activity_worker_versions_task_queue (task_queue),
  INDEX idx_activity_worker_versions_expires_at (expires_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
`
}
