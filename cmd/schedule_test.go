package cmd

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-co-op/gocron"
	"github.com/stretchr/testify/assert"
)

// A run that is due while the previous run is still in progress must be dropped, not queued to start as soon as the previous run ends.
func TestScheduleDumpDoesNotOverlapRuns(t *testing.T) {
	var running, maxRunning, runs atomic.Int32

	started := make(chan struct{}, 1)
	release := make(chan struct{})

	dump := func() error {
		current := running.Add(1)
		defer running.Add(-1)

		for {
			previous := maxRunning.Load()
			if current <= previous || maxRunning.CompareAndSwap(previous, current) {
				break
			}
		}

		if runs.Add(1) == 1 {
			started <- struct{}{}
			<-release
		}

		return nil
	}

	interval := 400 * time.Millisecond

	scheduler := gocron.NewScheduler(time.UTC)
	_, err := scheduleDump(scheduler, interval, dump)
	assert.NoError(t, err)

	scheduler.StartAsync()
	defer scheduler.Stop()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the first run did not start")
	}

	// The first run started on a tick. Keep it blocked past the next tick, which must be dropped, then finish it halfway between two ticks
	// so that neither a late tick nor an early check can fall on the boundary.
	time.Sleep(interval + interval/2)
	close(release)
	time.Sleep(interval / 8)

	assert.Equal(t, int32(1), runs.Load(), "a run that was due while the previous one was in progress must be skipped, not queued")

	assert.Eventually(t, func() bool { return runs.Load() >= 2 }, 5*time.Second, 10*time.Millisecond, "scheduling resumes after the previous run finished")
	assert.Equal(t, int32(1), maxRunning.Load())
}
