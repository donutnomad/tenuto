package app

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/server/infra/persistence/mysqltest"
	"gorm.io/gorm"
)

// recordingHandler 收集写入 slog 的记录，供断言级别与内容。
type recordingHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}
func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

func (h *recordingHandler) snapshot() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]slog.Record(nil), h.records...)
}

func recordText(r slog.Record) string {
	var b strings.Builder
	b.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		b.WriteString(" ")
		b.WriteString(a.String())
		return true
	})
	return b.String()
}

// record not found 与普通 SQL 不记；SQL 错误记 Error；慢查询记 Warn。
func TestGormLoggerLevels(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sql := func() (string, int64) { return "SELECT * FROM t WHERE id = ?", 0 }
	tests := []struct {
		name      string
		begin     time.Time
		err       error
		wantLevel *slog.Level
	}{
		{name: "fast ok", begin: time.Now()},
		{name: "record not found", begin: time.Now(), err: gorm.ErrRecordNotFound},
		{name: "wrapped record not found", begin: time.Now(), err: errors.Join(errors.New("ctx"), gorm.ErrRecordNotFound)},
		{name: "error", begin: time.Now(), err: errors.New("deadlock"), wantLevel: ptr(slog.LevelError)},
		{name: "slow", begin: time.Now().Add(-2 * gormSlowThreshold), wantLevel: ptr(slog.LevelWarn)},
		{name: "slow record not found", begin: time.Now().Add(-2 * gormSlowThreshold), err: gorm.ErrRecordNotFound, wantLevel: ptr(slog.LevelWarn)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := &recordingHandler{}
			newGormLogger(slog.New(handler)).Trace(ctx, tt.begin, sql, tt.err)
			records := handler.snapshot()
			if tt.wantLevel == nil {
				if len(records) != 0 {
					t.Fatalf("got %d records, want none: %s", len(records), recordText(records[0]))
				}
				return
			}
			if len(records) != 1 {
				t.Fatalf("got %d records, want 1", len(records))
			}
			if records[0].Level != *tt.wantLevel {
				t.Fatalf("level = %v, want %v", records[0].Level, *tt.wantLevel)
			}
			if text := recordText(records[0]); !strings.Contains(text, "SELECT * FROM t WHERE id = ?") {
				t.Fatalf("record lacks SQL: %s", text)
			}
		})
	}
}

func ptr[T any](v T) *T { return &v }

// 真实 MySQL：openMySQL 打开的句柄把 SQL 错误写进注入的 slog Logger，不存在的行与普通查询不记，
// 参数值不进日志（TENUTO_TEST_MYSQL=1）。
func TestOpenMySQLLogsThroughSlog(t *testing.T) {
	t.Parallel()
	mysqltest.Require(t)
	ctx := context.Background()
	base, err := mysqltest.AdminDSN(ctx)
	if err != nil {
		t.Fatal(err)
	}
	handler := &recordingHandler{}
	db, sqlDB, err := openMySQL(ctx, base, defaultPool(), slog.New(handler))
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()

	var row struct{ N int }
	if err := db.WithContext(ctx).Raw("SELECT 1 AS n").Scan(&row).Error; err != nil {
		t.Fatal(err)
	}
	err = db.WithContext(ctx).Table("information_schema.schemata").
		Where("schema_name = ?", "tenuto_secret_absent").Select("schema_name").Take(&struct{ SchemaName string }{}).Error
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("Take err = %v, want ErrRecordNotFound", err)
	}
	if records := handler.snapshot(); len(records) != 0 {
		t.Fatalf("got %d records before the failing query, want none: %s", len(records), recordText(records[0]))
	}

	if err := db.WithContext(ctx).Exec("SELECT * FROM tenuto_no_such_table WHERE id = ?", "tenuto-secret-param").Error; err == nil {
		t.Fatal("query on a missing table succeeded")
	}
	records := handler.snapshot()
	if len(records) != 1 || records[0].Level != slog.LevelError {
		t.Fatalf("records = %d (want 1 Error)", len(records))
	}
	text := recordText(records[0])
	if !strings.Contains(text, "tenuto_no_such_table") {
		t.Fatalf("error record lacks SQL: %s", text)
	}
	if strings.Contains(text, "tenuto-secret-param") {
		t.Fatalf("error record leaks a parameter value: %s", text)
	}
}
