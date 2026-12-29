package app

import (
	"cmp"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/donutnomad/tenuto/server/infra/persistence/mysqltest"
)

func defaultPool() DatabaseConfig {
	return DatabaseConfig{
		MaxOpenConns: 2, MaxIdleConns: 1,
		ConnMaxIdleTime: defaultDatabaseConnMaxIdleTime,
		ReadTimeout:     defaultDatabaseReadTimeout, WriteTimeout: defaultDatabaseWriteTimeout,
	}
}

// 缺省的会话 wait_timeout 是 ConnMaxIdleTime + 1 分钟；DSN 显式给出的更大值保留；
// 不大于 ConnMaxIdleTime 的值与非法值启动报错；idle 为 0（迁移）时不设置。
func TestMySQLConfigWaitTimeout(t *testing.T) {
	t.Parallel()
	const dsn = "u:p@tcp(db:3306)/tenuto"
	tests := []struct {
		name    string
		dsn     string
		pool    DatabaseConfig
		want    string // 空表示不设置
		wantErr string
		key     string // 期望的参数名，缺省 wait_timeout
	}{
		{name: "default", dsn: dsn, pool: defaultPool(), want: "120"},
		{name: "custom idle", dsn: dsn, pool: DatabaseConfig{ConnMaxIdleTime: 5 * time.Minute}, want: "360"},
		{name: "fractional idle rounds up", dsn: dsn, pool: DatabaseConfig{ConnMaxIdleTime: 1500 * time.Millisecond}, want: "62"},
		{name: "user value kept", dsn: dsn + "?wait_timeout=900", pool: defaultPool(), want: "900"},
		{name: "user value other case kept", dsn: dsn + "?Wait_Timeout=900", pool: defaultPool(), want: "900", key: "Wait_Timeout"},
		{name: "user value other case below idle", dsn: dsn + "?WAIT_TIMEOUT=10", pool: defaultPool(), wantErr: "must be greater"},
		{name: "user value equal to idle", dsn: dsn + "?wait_timeout=60", pool: defaultPool(), wantErr: "must be greater"},
		{name: "user value below idle", dsn: dsn + "?wait_timeout=10", pool: defaultPool(), wantErr: "must be greater"},
		{name: "user value not a number", dsn: dsn + "?wait_timeout=abc", pool: defaultPool(), wantErr: "positive number"},
		{name: "user value zero", dsn: dsn + "?wait_timeout=0", pool: defaultPool(), wantErr: "positive number"},
		{name: "migration unset", dsn: dsn, pool: DatabaseConfig{MaxOpenConns: 2, MaxIdleConns: 1}, want: ""},
		{name: "migration keeps user value", dsn: dsn + "?wait_timeout=10", pool: DatabaseConfig{}, want: "10"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parsed, err := mysqlConfig(tt.dsn, tt.pool)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			key := cmp.Or(tt.key, "wait_timeout")
			if got := parsed.Params[key]; got != tt.want {
				t.Fatalf("%s = %q, want %q", key, got, tt.want)
			}
			if len(parsed.Params) > 1 {
				t.Fatalf("Params = %v, want a single wait_timeout entry", parsed.Params)
			}
			if tt.want != "" && !strings.Contains(parsed.FormatDSN(), key+"="+tt.want) {
				t.Fatalf("FormatDSN lacks wait_timeout: %s", parsed.FormatDSN())
			}
		})
	}
}

// 真实 MySQL：新连接的会话 wait_timeout 等于期望值（TENUTO_TEST_MYSQL=1）。
func TestOpenMySQLSetsSessionWaitTimeout(t *testing.T) {
	t.Parallel()
	mysqltest.Require(t)
	ctx := context.Background()
	base, err := mysqltest.AdminDSN(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sep := "?"
	if strings.Contains(base, "?") {
		sep = "&"
	}
	for _, tt := range []struct {
		dsn  string
		want int
	}{{base, 120}, {base + sep + "wait_timeout=900", 900}} {
		_, sqlDB, err := openMySQL(ctx, tt.dsn, defaultPool(), slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		var got int
		if err := sqlDB.QueryRowContext(ctx, "SELECT @@SESSION.wait_timeout").Scan(&got); err != nil {
			t.Fatal(err)
		}
		_ = sqlDB.Close()
		if got != tt.want {
			t.Fatalf("@@SESSION.wait_timeout = %d, want %d", got, tt.want)
		}
	}
}
