package paralleltime

import (
	"testing"
	"time"
)

func TestParallel(t *testing.T) {
	t.Parallel()
	started := time.Now()
	if time.Since(started) > time.Second { // want `耗时上限`
		t.Fatal()
	}
	if elapsed := time.Since(started); elapsed >= 2*time.Second { // want `耗时上限`
		t.Fatal()
	}
	if time.Since(started) > 30*time.Second {
		t.Fatal()
	}
	if time.Since(started) < time.Second {
		t.Fatal()
	}
}

func TestSubtest(t *testing.T) {
	started := time.Now()
	t.Run("parallel", func(t *testing.T) {
		t.Parallel()
		if time.Since(started) > time.Second { // want `耗时上限`
			t.Fatal()
		}
	})
	if time.Since(started) > time.Second {
		t.Fatal()
	}
}
