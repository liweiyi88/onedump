package cmd

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-co-op/gocron"
	"github.com/stretchr/testify/assert"
)

func TestScheduleDumpDoesNotOverlapRuns(t *testing.T) {
	var running, maxRunning, runs atomic.Int32

	dump := func() {
		current := running.Add(1)
		defer running.Add(-1)

		runs.Add(1)

		for {
			previous := maxRunning.Load()
			if current <= previous || maxRunning.CompareAndSwap(previous, current) {
				break
			}
		}

		time.Sleep(150 * time.Millisecond)
	}

	scheduler := gocron.NewScheduler(time.UTC)
	_, err := scheduleDump(scheduler, 20*time.Millisecond, dump)
	assert.NoError(t, err)

	scheduler.StartAsync()
	time.Sleep(700 * time.Millisecond)
	scheduler.Stop()

	assert.GreaterOrEqual(t, runs.Load(), int32(2), "later runs must still happen once the previous run finished")
	assert.Equal(t, int32(1), maxRunning.Load(), "a run must not start while the previous one is still in progress")
}
