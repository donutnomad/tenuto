package sql_test

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/donutnomad/tenuto/server/infra/persistence/mysqltest"
	tenutosql "github.com/donutnomad/tenuto/server/infra/sql"
	"gorm.io/gorm"
)

// 本文件的测试需要 MySQL（TENUTO_TEST_MYSQL=1，见 mysqltest），没有时跳过。

func TestMain(m *testing.M) {
	code := m.Run()
	mysqltest.Terminate()
	os.Exit(code)
}

var discard = slog.New(slog.DiscardHandler)

// showCreateTables 返回库里每张表的 SHOW CREATE TABLE，不含迁移记录表。
func showCreateTables(t *testing.T, db *gorm.DB) map[string]string {
	t.Helper()
	var tables []string
	if err := db.Raw("SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()").Scan(&tables).Error; err != nil {
		t.Fatal(err)
	}
	result := make(map[string]string, len(tables))
	for _, table := range tables {
		if table == tenutosql.MigrationTable {
			continue
		}
		var name, ddl string
		if err := db.Raw("SHOW CREATE TABLE `"+table+"`").Row().Scan(&name, &ddl); err != nil {
			t.Fatalf("show create table %s: %v", table, err)
		}
		result[table] = ddl
	}
	return result
}

func assertSameTables(t *testing.T, fromMigrations, fromSchema map[string]string, schemaName string) {
	t.Helper()
	if len(fromSchema) == 0 {
		t.Fatalf("%s 没有建出表", schemaName)
	}
	for table, want := range fromSchema {
		got, ok := fromMigrations[table]
		if !ok {
			t.Errorf("执行完全部迁移的库缺少 %s 里的表 %s：新增一个建表迁移", schemaName, table)
			continue
		}
		if got != want {
			t.Errorf("表 %s：执行完全部迁移的结果与 %s 不同\nmigrations:\n%s\n%s:\n%s", table, schemaName, got, schemaName, want)
		}
	}
	for table := range fromMigrations {
		if _, ok := fromSchema[table]; !ok {
			t.Errorf("迁移建出了 %s 里没有的表 %s：把它写进 %s", schemaName, table, schemaName)
		}
	}
}

// TestTenutoMigrationsBuildSchemaSQL 断言在空库上执行全部迁移得到的表与按 schema.sql 建出的表逐字相同（SHOW CREATE TABLE）。
func TestTenutoMigrationsBuildSchemaSQL(t *testing.T) {
	migrated := mysqltest.NewDB(t)
	reference := mysqltest.NewEmptyDB(t)
	if err := tenutosql.Exec(t.Context(), reference, tenutosql.Schema); err != nil {
		t.Fatalf("apply schema.sql: %v", err)
	}
	assertSameTables(t, showCreateTables(t, migrated), showCreateTables(t, reference), "schema.sql")
}

// TestTaskQMigrationsBuildTaskQSchemaSQL 断言执行全部 TaskQ 迁移得到的表与按本次构建所用 TaskQ 模块的 schema.sql 建出的表相同，
// 唯一的差别是 Tenuto 的迁移给每张表加上 COLLATE=utf8mb4_0900_bin（queue_name 等标识按字节比较，与 Tenuto 的表一致）。
// 升级 TaskQ 带来表结构变化时这里失败：在 taskq_migrations 里新增迁移。
func TestTaskQMigrationsBuildTaskQSchemaSQL(t *testing.T) {
	script, err := mysqltest.TaskQSchema()
	if err != nil {
		t.Fatal(err)
	}
	const upstreamTable = ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;"
	if !strings.Contains(script, upstreamTable) {
		t.Fatalf("TaskQ schema.sql no longer ends its tables with %q: review the collation of taskq_migrations", upstreamTable)
	}
	script = strings.ReplaceAll(script, upstreamTable, ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;")
	migrated := mysqltest.NewTaskQDB(t)
	reference := mysqltest.NewEmptyDB(t)
	if err := tenutosql.Exec(t.Context(), reference, script); err != nil {
		t.Fatalf("apply TaskQ schema.sql: %v", err)
	}
	assertSameTables(t, showCreateTables(t, migrated), showCreateTables(t, reference), "TaskQ schema.sql")
}

// TestConcurrentMigrateAppliesOnce 模拟多个副本同时执行 migrate：命名锁让它们依次进行，迁移只执行一次，
// 再次执行什么也不做；Workflow 与 TaskQ 共用一个库时两组迁移各自记录。
func TestConcurrentMigrateAppliesOnce(t *testing.T) {
	db := mysqltest.NewEmptyDB(t)
	const replicas = 4
	var wg sync.WaitGroup
	results := make([][]string, replicas)
	errs := make([]error, replicas)
	for i := range replicas {
		wg.Go(func() {
			results[i], _, errs[i] = tenutosql.TenutoMigrations.Migrate(t.Context(), db, discard)
		})
	}
	wg.Wait()
	var applied []string
	for i := range replicas {
		if errs[i] != nil {
			t.Fatalf("replica %d: %v", i, errs[i])
		}
		applied = append(applied, results[i]...)
	}
	var want []string
	for _, migration := range tenutosql.TenutoMigrations.List {
		want = append(want, migration.Name)
	}
	if !slices.Equal(applied, want) {
		t.Fatalf("applied across replicas = %v, want each of %v exactly once", applied, want)
	}

	if again, _, err := tenutosql.TenutoMigrations.Migrate(t.Context(), db, discard); err != nil || len(again) != 0 {
		t.Fatalf("second migrate applied %v, err = %v", again, err)
	}
	if _, err := tenutosql.TaskQMigrations.Check(t.Context(), db); err == nil {
		t.Fatal("TaskQ check passed before TaskQ migrations ran")
	}
	if _, _, err := tenutosql.TaskQMigrations.Migrate(t.Context(), db, discard); err != nil {
		t.Fatal(err)
	}
	for _, migrations := range []tenutosql.Migrations{tenutosql.TenutoMigrations, tenutosql.TaskQMigrations} {
		if unknown, err := migrations.Check(t.Context(), db); err != nil || len(unknown) != 0 {
			t.Fatalf("%s check: unknown = %v, err = %v", migrations.Component, unknown, err)
		}
	}
}

// TestCheckReportsUninitializedAheadAndEditedSchemas 覆盖启动检查的三种结果：未初始化、库比二进制新、已执行的迁移被改过。
func TestCheckReportsUninitializedAheadAndEditedSchemas(t *testing.T) {
	ctx := context.Background()
	migrations := tenutosql.TenutoMigrations
	db := mysqltest.NewEmptyDB(t)
	if _, err := migrations.Check(ctx, db); err == nil || !strings.Contains(err.Error(), "tenuto-server migrate") {
		t.Fatalf("check on an empty database: %v", err)
	}
	if _, _, err := migrations.Migrate(ctx, db, discard); err != nil {
		t.Fatal(err)
	}

	future := migrations.Latest() + 1
	if err := db.Exec("INSERT INTO "+tenutosql.MigrationTable+" (component, version, name, checksum, statements_applied, applied_at) VALUES (?, ?, 'future', 'x', 1, NOW(3))",
		migrations.Component, future).Error; err != nil {
		t.Fatal(err)
	}
	if unknown, err := migrations.Check(ctx, db); err != nil || !slices.Equal(unknown, []int{future}) {
		t.Fatalf("check on a newer database: unknown = %v, err = %v", unknown, err)
	}
	if _, unknown, err := migrations.Migrate(ctx, db, discard); err != nil || !slices.Equal(unknown, []int{future}) {
		t.Fatalf("migrate on a newer database: unknown = %v, err = %v", unknown, err)
	}

	if err := db.Exec("UPDATE "+tenutosql.MigrationTable+" SET checksum = 'edited' WHERE component = ? AND version = 1", migrations.Component).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := migrations.Check(ctx, db); err == nil || !strings.Contains(err.Error(), "must never be edited") {
		t.Fatalf("check with an edited migration: %v", err)
	}
	if _, _, err := migrations.Migrate(ctx, db, discard); err == nil || !strings.Contains(err.Error(), "must never be edited") {
		t.Fatalf("migrate with an edited migration: %v", err)
	}
}

// TestMigrateResumesAfterAFailedStatement：第 2 条语句失败时第 1 条已提交；启动检查报告落后；
// 修复原因后再次执行，从第 2 条继续（第 1 条若重新执行会因表已存在而失败）。
func TestMigrateResumesAfterAFailedStatement(t *testing.T) {
	ctx := context.Background()
	migrations, err := tenutosql.LoadMigrations("resume_test", fstest.MapFS{
		"m/0001_three_steps.sql": {Data: []byte("CREATE TABLE first_table (id INT);\nINSERT INTO missing_table VALUES (1);\nCREATE TABLE third_table (id INT);\n")},
	}, "m")
	if err != nil {
		t.Fatal(err)
	}
	db := mysqltest.NewEmptyDB(t)
	if _, _, err := migrations.Migrate(ctx, db, discard); err == nil || !strings.Contains(err.Error(), "statement 2 of 3") {
		t.Fatalf("migrate with a failing statement: %v", err)
	}
	if _, err := migrations.Check(ctx, db); err == nil || !strings.Contains(err.Error(), "0001_three_steps") {
		t.Fatalf("check after a failed migration: %v", err)
	}
	if err := db.Exec("CREATE TABLE missing_table (id INT)").Error; err != nil {
		t.Fatal(err)
	}
	applied, _, err := migrations.Migrate(ctx, db, discard)
	if err != nil || !slices.Equal(applied, []string{"0001_three_steps"}) {
		t.Fatalf("resumed migrate: applied = %v, err = %v", applied, err)
	}
	var rows int64
	if err := db.Raw("SELECT COUNT(*) FROM missing_table").Scan(&rows).Error; err != nil || rows != 1 {
		t.Fatalf("missing_table rows = %d, err = %v", rows, err)
	}
	if !db.Migrator().HasTable("third_table") {
		t.Fatal("third_table was not created")
	}
	if _, err := migrations.Check(ctx, db); err != nil {
		t.Fatal(err)
	}
}

// TestMigrateResumesAfterTheFirstStatementFailed：第 1 条语句失败时迁移记录是 statements_applied=0；排除原因后再次
// 执行沿用这条记录，从第 1 条续跑并记下应用的语句数。
func TestMigrateResumesAfterTheFirstStatementFailed(t *testing.T) {
	ctx := context.Background()
	migrations, err := tenutosql.LoadMigrations("resume_first_test", fstest.MapFS{
		"m/0001_two_steps.sql": {Data: []byte("INSERT INTO missing_table VALUES (1);\nCREATE TABLE second_table (id INT);\n")},
	}, "m")
	if err != nil {
		t.Fatal(err)
	}
	db := mysqltest.NewEmptyDB(t)
	applied := func() (n int) {
		t.Helper()
		if err := db.Raw("SELECT statements_applied FROM "+tenutosql.MigrationTable+" WHERE component = ? AND version = 1", migrations.Component).Scan(&n).Error; err != nil {
			t.Fatal(err)
		}
		return n
	}
	// 原因排除之前再次执行，仍然报第 1 条语句的错误。
	for range 2 {
		if _, _, err := migrations.Migrate(ctx, db, discard); err == nil || !strings.Contains(err.Error(), "statement 1 of 2") {
			t.Fatalf("migrate with a failing first statement: %v", err)
		}
	}
	if n := applied(); n != 0 {
		t.Fatalf("statements_applied after the failure = %d, want 0", n)
	}
	if err := db.Exec("CREATE TABLE missing_table (id INT)").Error; err != nil {
		t.Fatal(err)
	}
	names, _, err := migrations.Migrate(ctx, db, discard)
	if err != nil || !slices.Equal(names, []string{"0001_two_steps"}) {
		t.Fatalf("resumed migrate: applied = %v, err = %v", names, err)
	}
	if n := applied(); n != 2 {
		t.Fatalf("statements_applied = %d, want 2", n)
	}
	if !db.Migrator().HasTable("second_table") {
		t.Fatal("second_table was not created")
	}
	if _, err := migrations.Check(ctx, db); err != nil {
		t.Fatal(err)
	}
}

// TestMigrateInterruptedWhileWaitingForTheTableLock：长事务读过 tenuto_schedules，0009 的 ALTER 排队等元数据锁时 migrate 退出。
// ALTER 留在 MySQL 里，长事务结束后生效，进度没有记录；再次执行 migrate 接着完成。
func TestMigrateInterruptedWhileWaitingForTheTableLock(t *testing.T) {
	all := tenutosql.Migrations{Component: tenutosql.TenutoMigrations.Component, List: tenutosql.TenutoMigrations.List[:9]}
	db := mysqltest.NewEmptyDB(t)
	if _, _, err := (tenutosql.Migrations{Component: all.Component, List: all.List[:8]}).Migrate(t.Context(), db, discard); err != nil {
		t.Fatal(err)
	}
	reader := db.Begin()
	defer reader.Rollback()
	if err := reader.Exec("SELECT COUNT(*) FROM tenuto_schedules").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, _, err := all.Migrate(ctx, db, discard); err == nil {
		t.Fatal("migrate finished while another transaction held the table")
	}
	if err := reader.Commit().Error; err != nil {
		t.Fatal(err)
	}
	applied, _, err := all.Migrate(t.Context(), db, discard)
	if err != nil || !slices.Equal(applied, []string{"0009_schedule_last_workflow_id"}) {
		t.Fatalf("resumed migrate: applied = %v, err = %v", applied, err)
	}
	if _, err := all.Check(t.Context(), db); err != nil {
		t.Fatal(err)
	}
}

// TestMigrateReportsAnExistingColumnOnTheFirstRun：没有中断过的迁移遇到同名列时报错。
func TestMigrateReportsAnExistingColumnOnTheFirstRun(t *testing.T) {
	migrations, err := tenutosql.LoadMigrations("existing_column_test", fstest.MapFS{
		"m/0001_add_column.sql": {Data: []byte("ALTER TABLE existing ADD COLUMN extra INT;\n")},
	}, "m")
	if err != nil {
		t.Fatal(err)
	}
	db := mysqltest.NewEmptyDB(t)
	if err := db.Exec("CREATE TABLE existing (id INT, extra INT)").Error; err != nil {
		t.Fatal(err)
	}
	if _, _, err := migrations.Migrate(t.Context(), db, discard); err == nil || !strings.Contains(err.Error(), "Duplicate column name") {
		t.Fatalf("migrate: %v, want the duplicate column error", err)
	}
}

// TestMigrateBackfillsScheduleLastWorkflowID：0009 按 last_run_id 的 Run 回填 last_workflow_id，Run 已回收与从未启动过的
// 行留空；加列之后回填之前中断时，续跑只执行回填，已经有值的行保持不变。
func TestMigrateBackfillsScheduleLastWorkflowID(t *testing.T) {
	ctx := context.Background()
	all := tenutosql.TenutoMigrations
	before := tenutosql.Migrations{Component: all.Component, List: all.List[:8]}
	// interrupted 是中断前已执行的语句数。
	for _, interrupted := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("interrupted=%d", interrupted), func(t *testing.T) {
			db := mysqltest.NewEmptyDB(t)
			if _, _, err := before.Migrate(ctx, db, discard); err != nil {
				t.Fatal(err)
			}
			exec := func(statement string, args ...any) {
				t.Helper()
				if err := db.Exec(statement, args...).Error; err != nil {
					t.Fatal(err)
				}
			}
			for _, run := range []struct{ id, namespace, workflowID, status string }{
				{"run-kept", "default", "schedule-kept-2026-11-10T09:00:00Z", "completed"},
				// 第一代已回收、执行链还在运行：两条链重叠时取最晚启动的一条。
				{"run-chain-1", "default", "schedule-chain-9-2026-11-10T09:00:00Z", "running"},
				{"run-chain-2", "default", "schedule-chain-9-2026-11-11T09:00:00Z", "running"},
				// 启动后没有记下 last_run_id 的链。
				{"run-unrecorded", "default", "schedule-unrecorded-2026-11-11T09:00:00Z", "running"},
				{"run-first", "default", "schedule-first-2026-11-11T09:00:00Z", "running"},
				{"run-before", "default", "schedule-unrecorded-2026-11-10T09:00:00Z", "completed"},
				// 同名的其他 Schedule、已结束的链与用户自己的 Workflow ID 不取。
				{"run-other-ns", "tenant-a", "schedule-reclaimed-2026-11-10T09:00:00Z", "running"},
				{"run-prefix", "default", "schedule-chain-2026-11-12T09:00:00Z", "running"},
				{"run-ended", "default", "schedule-reclaimed-2026-11-10T09:00:00Z", "completed"},
				{"run-user", "default", "schedule-Z", "running"},
			} {
				exec("INSERT INTO tenuto_runs (id, namespace, workflow_id, is_current, workflow_type, status, workflow_config_version, created_at) VALUES (?, ?, ?, 1, 'wf', ?, 'v1', NOW(3))", run.id, run.namespace, run.workflowID, run.status)
			}
			for id, lastRunID := range map[string]string{"kept": "run-kept", "chain-9": "run-gone", "unrecorded": "run-before", "first": "", "reclaimed": "run-gone", "never": ""} {
				exec("INSERT INTO tenuto_schedules (id, namespace, workflow_type, cron_expression, last_run_id, catchup_window_ns, created_at, updated_at) VALUES (?, 'default', 'wf', '* * * * *', ?, 1, NOW(3), NOW(3))", id, lastRunID)
			}
			if interrupted > 0 {
				step := all.List[8]
				for _, statement := range tenutosql.Statements(step.Script)[:interrupted] {
					exec(statement)
				}
				exec("INSERT INTO "+tenutosql.MigrationTable+" (component, version, name, checksum, statements_applied) VALUES (?, ?, ?, ?, ?)",
					all.Component, step.Version, step.Name, step.Checksum, interrupted)
			}
			through9 := tenutosql.Migrations{Component: all.Component, List: all.List[:9]}
			for _, want := range [][]string{{"0009_schedule_last_workflow_id"}, nil} {
				applied, _, err := through9.Migrate(ctx, db, discard)
				if err != nil || !slices.Equal(applied, want) {
					t.Fatalf("migrate: applied = %v, want %v, err = %v", applied, want, err)
				}
			}
			var rows []struct{ ID, LastWorkflowID string }
			if err := db.Raw("SELECT id, last_workflow_id FROM tenuto_schedules ORDER BY id").Scan(&rows).Error; err != nil {
				t.Fatal(err)
			}
			got := map[string]string{}
			for _, row := range rows {
				got[row.ID] = row.LastWorkflowID
			}
			want := map[string]string{"kept": "schedule-kept-2026-11-10T09:00:00Z", "chain-9": "schedule-chain-9-2026-11-11T09:00:00Z",
				"unrecorded": "schedule-unrecorded-2026-11-11T09:00:00Z", "first": "schedule-first-2026-11-11T09:00:00Z", "reclaimed": "", "never": ""}
			if !maps.Equal(got, want) {
				t.Fatalf("last_workflow_id = %v, want %v", got, want)
			}
		})
	}
}
