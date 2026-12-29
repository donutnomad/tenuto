package app

import (
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/donutnomad/tenuto/telemetry"
)

type stopperFunc func()

func (f stopperFunc) Stop() { f() }

// 数据库连接还在但不再应答时，后台任务的 Stop 停在自己的查询上：close 在 closeTimeout 到期后返回，进程得以退出。
func TestCloseGivesUpOnAComponentThatDoesNotStop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		answered := make(chan struct{})
		laterStopped := false
		app := &application{
			telemetry:   telemetry.Providers{Logger: slog.New(slog.DiscardHandler)},
			batchDriver: stopperFunc(func() { <-answered }),
			retentionGC: stopperFunc(func() { laterStopped = true }),
		}
		began := time.Now()
		app.close()
		if waited := time.Since(began); waited != closeTimeout {
			t.Fatalf("close returned after %s, want %s", waited, closeTimeout)
		}
		if laterStopped {
			t.Fatal("a later component was stopped before the earlier one")
		}
		close(answered)
		synctest.Wait()
		if !laterStopped {
			t.Fatal("the remaining components were not stopped after the query was answered")
		}
	})
}
