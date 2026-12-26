package modules

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	types "github.com/atframework/libatapp-go/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
)

type fakeWorkerOwner struct {
	types.AppImpl
	cfg types.AppConfig
}

func newFakeWorkerOwner(wp *pb.AtappWorkerPool) *fakeWorkerOwner {
	o := &fakeWorkerOwner{}
	o.cfg.ConfigPb = &pb.AtappConfigure{WorkerPool: wp}
	return o
}

func (o *fakeWorkerOwner) GetConfig() *types.AppConfig { return &o.cfg }
func (o *fakeWorkerOwner) GetSysNow() time.Time        { return time.Now() }

func TestWorkerPoolReloadTickBoundaries(t *testing.T) {
	// The minimum accepts exactly 1 ms, but the maximum must exceed it.
	for _, tt := range []struct {
		name                    string
		input, wantMin, wantMax time.Duration
	}{
		{"below floor", 999 * time.Microsecond, 4 * time.Millisecond, 128 * time.Millisecond},
		{"at floor", time.Millisecond, time.Millisecond, 128 * time.Millisecond},
		{"above floor", 1001 * time.Microsecond, 1001 * time.Microsecond, 1001 * time.Microsecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			owner := newFakeWorkerOwner(&pb.AtappWorkerPool{
				TickMinInterval: durationpb.New(tt.input),
				TickMaxInterval: durationpb.New(tt.input),
			})
			pool := NewWorkerPoolModule(owner)

			require.NoError(t, pool.Reload())

			require.Equal(t, tt.wantMin, pool.GetConfigureTickMinInterval())
			require.Equal(t, tt.wantMax, pool.GetConfigureTickMaxInterval())
		})
	}
}

func TestWorkerPoolBasicSpawnAndStopDrain(t *testing.T) {
	owner := newFakeWorkerOwner(&pb.AtappWorkerPool{
		WorkerNumberMin: 2,
		WorkerNumberMax: 2,
		QueueSize:       4,
	})
	m := NewWorkerPoolModule(owner)
	require.NoError(t, m.Reload())
	require.NoError(t, m.Init(context.Background()))
	m.Active()

	// C++ keeps the configured slots idle until the first worker request.
	m.Tick(t.Context())
	require.Zero(t, m.GetCurrentWorkerCount())
	require.Equal(t, 2, m.GetConfigureWorkerMinCount())
	require.Equal(t, 2, m.GetConfigureWorkerMaxCount())
	require.Equal(t, 4, m.GetConfigureWorkerQueueSize())

	done := make(chan WorkerContext, 1)
	var selected WorkerContext
	code := m.SpawnWithSelected(func(ctx WorkerContext) {
		done <- ctx
	}, &selected)
	require.Equal(t, types.EN_ATAPP_ERR_SUCCESS, code)
	require.NotZero(t, selected.WorkerID)
	require.Equal(t, 2, m.GetCurrentWorkerCount())

	got := <-done
	require.Equal(t, selected.WorkerID, got.WorkerID)

	// Invalid worker target must fail with EN_ATAPP_ERR_WORKER_POOL_NO_AVAILABLE_WORKER.
	code = m.SpawnOnWorker(func(WorkerContext) {}, WorkerContext{WorkerID: 999999, WorkerUniqueID: 999999})
	require.Equal(t, types.EN_ATAPP_ERR_WORKER_POOL_NO_AVAILABLE_WORKER, code)

	// Block selected worker so we can test queue limit and Stop() draining private jobs on main thread.
	block := make(chan struct{})
	started := make(chan struct{})
	require.Equal(t, types.EN_ATAPP_ERR_SUCCESS, m.SpawnOnWorker(func(WorkerContext) {
		close(started)
		<-block
	}, selected))
	<-started

	var drainedCount atomic.Int32
	var drainedWorkerIDs []uint32
	var drainMu sync.Mutex
	for range 4 {
		require.Equal(t, types.EN_ATAPP_ERR_SUCCESS, m.SpawnOnWorker(func(ctx WorkerContext) {
			drainedCount.Add(1)
			drainMu.Lock()
			drainedWorkerIDs = append(drainedWorkerIDs, ctx.WorkerID)
			drainMu.Unlock()
		}, selected))
	}
	// QueueSize is 4: 5th queued job on the blocked worker must return BUSY.
	code = m.SpawnOnWorker(func(WorkerContext) {}, selected)
	require.Equal(t, types.EN_ATAPP_ERR_WORKER_POOL_BUSY, code)

	// Initiate graceful Stop(): selected worker is still blocked, so Stop returns false initially,
	// while its 4 queued private jobs are moved to sharedJobs and drained on main Tick!
	stopped, err := m.Stop()
	require.NoError(t, err)
	require.False(t, stopped)

	// During graceful Stop(): SpawnOnWorker is rejected with CLOSED, while generic Spawn
	// falls back to sharedJobs (WorkerTypeMain) and drains on Tick!
	require.Equal(t, types.EN_ATAPP_ERR_WORKER_POOL_CLOSED, m.SpawnOnWorker(func(WorkerContext) {}, selected))
	var stopSpawnMain WorkerContext
	var stopSpawnRan atomic.Bool
	require.Equal(t, types.EN_ATAPP_ERR_SUCCESS, m.SpawnWithSelected(func(WorkerContext) {
		stopSpawnRan.Store(true)
	}, &stopSpawnMain))
	require.Equal(t, uint32(WorkerTypeMain), stopSpawnMain.WorkerID)

	close(block)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		m.Tick(context.Background())
		ok, stopErr := m.Stop()
		require.NoError(t, stopErr)
		if ok && drainedCount.Load() == 4 && stopSpawnRan.Load() {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	require.Equal(t, int32(4), drainedCount.Load())
	require.True(t, stopSpawnRan.Load())
	m.Cleanup()
	require.Zero(t, m.GetCurrentWorkerCount())
	// After Cleanup(), generic Spawn also returns CLOSED.
	require.Equal(t, types.EN_ATAPP_ERR_WORKER_POOL_CLOSED, m.Spawn(func(WorkerContext) {}))
}

func TestForeachWorkerQuicklyAllowsReentry(t *testing.T) {
	// Use real worker slots without background goroutines contending for workerMu.
	m := NewWorkerPoolModule(newFakeWorkerOwner(nil))
	m.workers = []*poolWorker{newPoolWorker(m, 1, 10), newPoolWorker(m, 2, 20)}
	var visited int
	m.ForeachWorkerQuickly(func(ctx WorkerContext, _ WorkerMeta) bool {
		// Fail immediately instead of hanging if the callback still holds the lock.
		require.True(t, m.workerMu.TryLock())
		m.workerMu.Unlock()
		require.Equal(t, 2, m.GetCurrentWorkerCount())
		require.Equal(t, uint64(10), ctx.WorkerUniqueID)
		visited++
		return false
	})
	require.Equal(t, 1, visited)
}

func TestWorkerPoolForeachStableAndEventCallbacks(t *testing.T) {
	owner := newFakeWorkerOwner(&pb.AtappWorkerPool{
		WorkerNumberMin: 3,
		WorkerNumberMax: 4,
		QueueSize:       16,
	})
	m := NewWorkerPoolModule(owner)
	require.NoError(t, m.Reload())

	// Before Init(), CurrentWorkerCount is 0, but ForeachWorker / ForeachWorkerQuickly
	// must still visit minCount (3) stable slots just like C++.
	require.Zero(t, m.GetCurrentWorkerCount())
	var preInitVisited int
	m.ForeachWorker(func(_ WorkerContext, meta WorkerMeta) bool {
		require.Equal(t, WorkerScalingModeStable, meta.ScalingMode)
		preInitVisited++
		return true
	})
	require.Equal(t, 3, preInitVisited)

	var quickVisited int
	m.ForeachWorkerQuickly(func(WorkerContext, WorkerMeta) bool {
		quickVisited++
		return quickVisited < 2
	})
	require.Equal(t, 2, quickVisited)

	var created, startedCount, exiting, removed atomic.Int32
	hCreated := m.AddEventCallbackOnWorkerCreated(func(WorkerContext) { created.Add(1) })
	hStarted := m.AddEventCallbackOnWorkerStarted(func(WorkerContext) { startedCount.Add(1) })
	hExiting := m.AddEventCallbackOnWorkerExiting(func(WorkerContext) { exiting.Add(1) })
	hRemoved := m.AddEventCallbackOnWorkerRemoved(func(WorkerContext) { removed.Add(1) })

	// Removing a handle on a different WorkerPoolModule must be a safe no-op.
	other := NewWorkerPoolModule(owner)
	other.RemoveEventCallbackOnWorkerCreated(hCreated)

	require.NoError(t, m.Init(context.Background()))
	require.Zero(t, created.Load())
	require.Equal(t, types.EN_ATAPP_ERR_SUCCESS, m.Spawn(func(WorkerContext) {}))
	require.Equal(t, int32(3), created.Load())
	require.Eventually(t, func() bool {
		return startedCount.Load() == 3
	}, 2*time.Second, 5*time.Millisecond)

	m.Cleanup()
	require.Equal(t, int32(3), exiting.Load())
	require.Equal(t, int32(3), removed.Load())

	// Removing callbacks after Cleanup() must also be safe.
	m.RemoveEventCallbackOnWorkerCreated(hCreated)
	m.RemoveEventCallbackOnWorkerStarted(hStarted)
	m.RemoveEventCallbackOnWorkerExiting(hExiting)
	m.RemoveEventCallbackOnWorkerRemoved(hRemoved)
}

func TestWorkerPoolAdaptiveTickAndNonExitDuringStop(t *testing.T) {
	owner := newFakeWorkerOwner(&pb.AtappWorkerPool{
		WorkerNumberMin: 1,
		WorkerNumberMax: 2,
		QueueSize:       16,
		TickMinInterval: durationpb.New(4 * time.Millisecond),
		TickMaxInterval: durationpb.New(32 * time.Millisecond),
	})
	m := NewWorkerPoolModule(owner)
	require.NoError(t, m.Reload())
	require.NoError(t, m.Init(context.Background()))

	var workerCtx WorkerContext
	gotWorker := make(chan struct{})
	require.Equal(t, types.EN_ATAPP_ERR_SUCCESS, m.Spawn(func(ctx WorkerContext) {
		workerCtx = ctx
		close(gotWorker)
	}))
	<-gotWorker

	var ticks atomic.Int32
	handle := m.AddTickCallback(func(WorkerContext) {
		ticks.Add(1)
	}, WorkerContext{})
	require.NotNil(t, handle)

	require.True(t, m.ResetTickInterval(workerCtx, 16*time.Millisecond))
	require.Greater(t, m.GetTickInterval(workerCtx), time.Duration(0))

	require.Eventually(t, func() bool {
		return ticks.Load() >= 3
	}, 2*time.Second, 5*time.Millisecond)

	// During Stop(), a worker that holds a tick callback intentionally stays alive
	// (non-exit guard) and keeps firing tick callbacks until Cleanup() is called!
	_, err := m.Stop()
	require.NoError(t, err)
	beforeStopTicks := ticks.Load()
	require.Eventually(t, func() bool {
		return ticks.Load() > beforeStopTicks
	}, 2*time.Second, 5*time.Millisecond)
	require.GreaterOrEqual(t, m.GetCurrentWorkerCount(), 1)

	require.True(t, m.RemoveTickCallback(handle))
	m.Cleanup()
	require.Zero(t, m.GetCurrentWorkerCount())
}

func TestWorkerPoolDynamicScalingAndCpuStats(t *testing.T) {
	owner := newFakeWorkerOwner(&pb.AtappWorkerPool{
		WorkerNumberMin: 1,
		WorkerNumberMax: 3,
		QueueSize:       32,
		ScalingRules: &pb.AtappWorkerScaling{
			ScalingUpQueueSize:             2,
			ScalingDownQueueSize:           0,
			ScalingUpStabilizationWindow:   durationpb.New(time.Second),
			ScalingDownStabilizationWindow: durationpb.New(5 * time.Second),
		},
	})
	m := NewWorkerPoolModule(owner)
	require.NoError(t, m.Reload())
	require.NoError(t, m.Init(context.Background()))

	require.Zero(t, m.GetCurrentWorkerCount())
	require.Equal(t, types.EN_ATAPP_ERR_SUCCESS, m.Spawn(func(WorkerContext) {}))
	require.Equal(t, 1, m.GetCurrentWorkerCount())

	base := time.Now()
	// Sync checkpoints to base while idle.
	m.TickAt(base)

	release := make(chan struct{})
	for range 6 {
		require.Equal(t, types.EN_ATAPP_ERR_SUCCESS, m.Spawn(func(WorkerContext) {
			start := time.Now()
			for time.Since(start) < 2*time.Millisecond {
			}
			<-release
		}))
	}

	// After 2s (>= 1s scale-up window, < 5s scale-down window), queue backlog triggers scale-up!
	m.TickAt(base.Add(2 * time.Second))
	require.Greater(t, m.GetConfigureWorkerExceptCount(), 1)
	require.Equal(t, types.EN_ATAPP_ERR_SUCCESS, m.Spawn(func(WorkerContext) {}))
	require.Greater(t, m.GetCurrentWorkerCount(), 1)

	close(release)
	require.Eventually(t, func() bool {
		m.TickAt(base.Add(10 * time.Second))
		return m.GetCurrentWorkerCount() == 1
	}, 2*time.Second, 10*time.Millisecond)

	// Advance second bucket to record busy CPU statistics.
	m.TickAt(base.Add(15 * time.Second))
	_ = m.GetStatisticsLastSecondBusyCpuTime()
	_ = m.GetStatisticsLastMinuteBusyCpuTime()

	m.Cleanup()
}
