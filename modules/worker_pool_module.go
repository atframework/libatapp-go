package modules

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	types "github.com/atframework/libatapp-go/types"
	ec "github.com/atframework/libatbus-go/error_code"
)

const (
	workerPoolModuleName    = "atapp: worker pool module"
	defaultWorkerQueueSize  = 20480
	defaultWorkerMinCount   = 2
	defaultWorkerMaxCount   = 4
	minBackgroundWorkers    = 1
	workerStartupTimeout    = 30 * time.Second
	workerStopBackoffFactor = 2
)

const (
	minWorkerTickInterval             = time.Millisecond
	defaultWorkerTickMinInterval      = 4 * time.Millisecond
	defaultWorkerTickMaxInterval      = 128 * time.Millisecond
	defaultWorkerTickPreserveInterval = 8 * time.Millisecond
	workerTickScaleFactor             = 2
	workerNoActionCheckLimit          = 256
	// A running worker with an invalid tick uses a separate microsecond floor.
	fallbackBackgroundTickMin = 4 * time.Microsecond
	fallbackMainJobBudget     = 8 * time.Millisecond
)

const (
	secondsPerMinute              = int64(time.Minute / time.Second)
	workerBusyCompareThreshold    = 8 * time.Millisecond
	cpuPermilleScale              = 1000
	defaultScalingUpCPUPermille   = 600
	defaultScalingUpQueueSize     = 16
	defaultScalingUpWindowSec     = 10
	defaultScalingDownCPUPermille = 500
	defaultScalingDownQueueSize   = 12
	defaultScalingDownWindowSec   = 10
	defaultLeakScanIntervalSec    = 300
)

// WorkerContext identifies a worker slot and its unique instance generation.
type WorkerContext struct {
	WorkerID       uint32
	WorkerUniqueID uint64
}

// WorkerScalingMode indicates how a worker slot participates in pool scaling.
type WorkerScalingMode uint8

const (
	WorkerScalingModeStable WorkerScalingMode = iota
	WorkerScalingModeDynamic
	WorkerScalingModePendingToDestroy
)

// WorkerMeta describes scaling metadata for a worker slot.
type WorkerMeta struct {
	ScalingMode WorkerScalingMode
}

// WorkerType defines special worker target selectors.
type WorkerType int32

const (
	WorkerTypeAnyWorker WorkerType = -1
	WorkerTypeMain      WorkerType = 0
)

type WorkerJobActionFunc func(WorkerContext)
type WorkerTickActionFunc func(WorkerContext)
type WorkerEventCallbackFunc func(WorkerContext)

type workerTickHandleType uint32

const (
	workerTickHandleAny workerTickHandleType = iota
	workerTickHandleSpecify
)

// WorkerTickActionHandle references a registered per-worker tick callback.
type WorkerTickActionHandle struct {
	mu            sync.Mutex
	kind          workerTickHandleType
	specifyWorker WorkerContext
	version       uint64
	id            uint64
	owner         *workerTickContainer
}

type workerTickEntry struct {
	id     uint64
	kind   workerTickHandleType
	action WorkerTickActionFunc
}

type workerTickContainer struct {
	mu      sync.Mutex
	version uint64
	nextID  uint64
	entries []workerTickEntry
}

// WorkerEventCallbackHandle references a registered worker lifecycle callback.
type WorkerEventCallbackHandle struct {
	mu    sync.Mutex
	id    uint64
	owner *workerEventList
}

type workerEventEntry struct {
	id       uint64
	callback WorkerEventCallbackFunc
	handle   *WorkerEventCallbackHandle
}

type workerEventList struct {
	mu      sync.Mutex
	nextID  uint64
	entries []*workerEventEntry
}

func (l *workerEventList) add(fn WorkerEventCallbackFunc) *WorkerEventCallbackHandle {
	if fn == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.nextID++
	h := &WorkerEventCallbackHandle{id: l.nextID, owner: l}
	l.entries = append(l.entries, &workerEventEntry{id: l.nextID, callback: fn, handle: h})
	return h
}

func (l *workerEventList) remove(h *WorkerEventCallbackHandle) {
	if h == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.owner != l {
		return
	}
	l.entries = slices.DeleteFunc(l.entries, func(e *workerEventEntry) bool {
		return e.id == h.id
	})
	h.owner = nil
	h.id = 0
}

func (l *workerEventList) collect() []WorkerEventCallbackFunc {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]WorkerEventCallbackFunc, 0, len(l.entries))
	for _, e := range l.entries {
		if e != nil && e.callback != nil {
			out = append(out, e.callback)
		}
	}
	return out
}

func (l *workerEventList) clear() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range l.entries {
		if e != nil && e.handle != nil {
			e.handle.mu.Lock()
			e.handle.owner = nil
			e.handle.id = 0
			e.handle.mu.Unlock()
		}
	}
	l.entries = nil
}

type workerStatus uint8

const (
	workerStatusCreated  workerStatus = 0
	workerStatusRunning  workerStatus = 1
	workerStatusSleeping workerStatus = 2
	workerStatusExiting  workerStatus = 4
	workerStatusExited   workerStatus = 5
)

type workerCompareKey struct {
	pendingJobs      int
	lastSecondBusyUs int64
	lastMinuteBusyUs int64
	workerID         uint32
	uniqueID         uint64
}

func compareWorkerKeys(a, b workerCompareKey) int {
	if c := cmp.Compare(a.pendingJobs, b.pendingJobs); c != 0 {
		return c
	}
	busyThresholdUs := workerBusyCompareThreshold.Microseconds()
	if (a.lastSecondBusyUs >= busyThresholdUs || b.lastSecondBusyUs >= busyThresholdUs) && a.lastSecondBusyUs != b.lastSecondBusyUs {
		return cmp.Compare(a.lastSecondBusyUs, b.lastSecondBusyUs)
	}
	if c := cmp.Compare(a.lastMinuteBusyUs, b.lastMinuteBusyUs); c != 0 {
		return c
	}
	if c := cmp.Compare(a.workerID, b.workerID); c != 0 {
		return c
	}
	return cmp.Compare(a.uniqueID, b.uniqueID)
}

var globalWorkerUniqueID atomic.Uint64

type poolWorker struct {
	owner   *WorkerPoolModule
	ctxMu   sync.RWMutex
	context WorkerContext

	status      atomic.Uint32
	createdNano atomic.Int64

	startOnce sync.Once
	doneCh    chan struct{}
	wakeCh    chan struct{}

	jobsMu      sync.Mutex
	privateJobs []WorkerJobActionFunc
	pendingLen  atomic.Int64

	ticks workerTickContainer

	currentTickIntervalUs atomic.Int64
	currentTickSecondBusy atomic.Int64
	currentTickSecondWait atomic.Int64
	cpuTimeBusyUs         atomic.Int64
	cpuTimeSleepUs        atomic.Int64
	cpuTimeLastSecondBusy atomic.Int64
	cpuTimeLastMinuteBusy atomic.Int64
	cpuCheckpointSecond   int64
	cpuCheckpointMinute   int64
	cpuCollectScalingUpUs atomic.Int64
	cpuCollectScalingDnUs atomic.Int64
}

func newPoolWorker(owner *WorkerPoolModule, workerID uint32, uniqueID uint64) *poolWorker {
	w := &poolWorker{
		owner:   owner,
		context: WorkerContext{WorkerID: workerID, WorkerUniqueID: uniqueID},
		doneCh:  make(chan struct{}),
		wakeCh:  make(chan struct{}, 1),
		ticks:   workerTickContainer{version: 1},
	}
	w.status.Store(uint32(workerStatusCreated))
	w.createdNano.Store(time.Now().UnixNano())
	minUs := owner.tickMinIntervalUs.Load()
	if minUs < minWorkerTickInterval.Microseconds() {
		minUs = defaultWorkerTickMinInterval.Microseconds()
	}
	w.currentTickIntervalUs.Store(minUs)
	return w
}

func (w *poolWorker) getContext() WorkerContext {
	w.ctxMu.RLock()
	defer w.ctxMu.RUnlock()
	return w.context
}

func (w *poolWorker) setWorkerID(id uint32) {
	w.ctxMu.Lock()
	w.context.WorkerID = id
	w.ctxMu.Unlock()
}

func (w *poolWorker) getStatus() workerStatus {
	return workerStatus(w.status.Load())
}

func (w *poolWorker) isExiting() bool {
	st := w.getStatus()
	if st == workerStatusExited || st == workerStatusExiting {
		return true
	}
	if st == workerStatusCreated {
		elapsed := time.Since(time.Unix(0, w.createdNano.Load()))
		if elapsed < -workerStartupTimeout || elapsed > workerStartupTimeout {
			return true
		}
	}
	return false
}

func (w *poolWorker) isExited() bool {
	st := w.getStatus()
	if st == workerStatusExited {
		return true
	}
	if st == workerStatusCreated {
		elapsed := time.Since(time.Unix(0, w.createdNano.Load()))
		if elapsed < -workerStartupTimeout || elapsed > workerStartupTimeout {
			return true
		}
	}
	return false
}

func (w *poolWorker) pendingJobSize() int {
	return int(w.pendingLen.Load())
}

func (w *poolWorker) emplace(job WorkerJobActionFunc) {
	w.jobsMu.Lock()
	wasEmpty := len(w.privateJobs) == 0
	w.privateJobs = append(w.privateJobs, job)
	w.pendingLen.Store(int64(len(w.privateJobs)))
	w.jobsMu.Unlock()
	if wasEmpty {
		w.wakeup()
	}
}

func (w *poolWorker) popJob() (WorkerJobActionFunc, bool) {
	w.jobsMu.Lock()
	defer w.jobsMu.Unlock()
	if len(w.privateJobs) == 0 {
		return nil, false
	}
	job := w.privateJobs[0]
	w.privateJobs[0] = nil
	w.privateJobs = w.privateJobs[1:]
	w.pendingLen.Store(int64(len(w.privateJobs)))
	return job, true
}

func (w *poolWorker) wakeup() {
	select {
	case w.wakeCh <- struct{}{}:
	default:
	}
}

func (w *poolWorker) makeCompareKey() workerCompareKey {
	ctx := w.getContext()
	return workerCompareKey{
		pendingJobs:      w.pendingJobSize(),
		lastSecondBusyUs: w.cpuTimeLastSecondBusy.Load(),
		lastMinuteBusyUs: w.cpuTimeLastMinuteBusy.Load(),
		workerID:         ctx.WorkerID,
		uniqueID:         ctx.WorkerUniqueID,
	}
}

func (w *poolWorker) collectScalingUpBusy() time.Duration {
	cur := w.cpuTimeBusyUs.Load()
	prev := w.cpuCollectScalingUpUs.Swap(cur)
	if cur > prev {
		return time.Duration(cur-prev) * time.Microsecond
	}
	return 0
}

func (w *poolWorker) collectScalingDownBusy() time.Duration {
	cur := w.cpuTimeBusyUs.Load()
	prev := w.cpuCollectScalingDnUs.Swap(cur)
	if cur > prev {
		return time.Duration(cur-prev) * time.Microsecond
	}
	return 0
}

func (w *poolWorker) addTickCallback(kind workerTickHandleType, action WorkerTickActionFunc) *WorkerTickActionHandle {
	if action == nil {
		return nil
	}
	w.ticks.mu.Lock()
	w.ticks.nextID++
	id := w.ticks.nextID
	version := w.ticks.version
	var specify WorkerContext
	if kind == workerTickHandleSpecify {
		specify = w.getContext()
	}
	w.ticks.entries = append(w.ticks.entries, workerTickEntry{id: id, kind: kind, action: action})
	w.ticks.mu.Unlock()
	w.wakeup()
	return &WorkerTickActionHandle{
		kind:          kind,
		specifyWorker: specify,
		version:       version,
		id:            id,
		owner:         &w.ticks,
	}
}

func (w *poolWorker) removeTickCallback(handle *WorkerTickActionHandle) bool {
	if handle == nil {
		return false
	}
	w.ticks.mu.Lock()
	defer w.ticks.mu.Unlock()
	handle.mu.Lock()
	defer handle.mu.Unlock()
	if handle.owner != &w.ticks || handle.version != w.ticks.version || handle.id == 0 {
		handle.id = 0
		return false
	}
	before := len(w.ticks.entries)
	w.ticks.entries = slices.DeleteFunc(w.ticks.entries, func(e workerTickEntry) bool {
		return e.id == handle.id
	})
	handle.id = 0
	handle.version = 0
	handle.owner = nil
	if len(w.ticks.entries) == 0 {
		w.wakeup()
	}
	return len(w.ticks.entries) < before
}

func (w *poolWorker) hasTickCallbacks() bool {
	w.ticks.mu.Lock()
	defer w.ticks.mu.Unlock()
	return len(w.ticks.entries) > 0
}

func (w *poolWorker) start() {
	w.startOnce.Do(func() {
		go w.run()
	})
}

func (w *poolWorker) sleepFor(d time.Duration) {
	if d <= 0 {
		return
	}
	start := time.Now()
	w.status.Store(uint32(workerStatusSleeping))
	timer := time.NewTimer(d)
	select {
	case <-w.wakeCh:
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	case <-timer.C:
	}
	w.status.Store(uint32(workerStatusRunning))
	if elapsed := time.Since(start).Microseconds(); elapsed > 0 {
		w.cpuTimeSleepUs.Add(elapsed)
		w.currentTickSecondWait.Add(elapsed)
	}
}

func (w *poolWorker) run() {
	defer close(w.doneCh)
	m := w.owner
	w.status.Store(uint32(workerStatusRunning))
	ctx := w.getContext()
	for _, fn := range m.onWorkerStarted.collect() {
		fn(ctx)
	}

	for !m.cleaning.Load() {
		curCtx := w.getContext()
		if (curCtx.WorkerID > m.expectWorkers.Load() || m.closing.Load()) && !w.hasTickCallbacks() {
			break
		}
		tickInterval := time.Duration(w.currentTickIntervalUs.Load()) * time.Microsecond
		tickMin := time.Duration(m.tickMinIntervalUs.Load()) * time.Microsecond
		tickMax := time.Duration(m.tickMaxIntervalUs.Load()) * time.Microsecond

		start := time.Now()
		ranWork := w.backgroundJobTick(tickInterval, tickMin, tickMax)
		end := time.Now()
		busyUs := max(int64(0), end.Sub(start).Microseconds())
		if ranWork && busyUs == 0 {
			// Preserve sub-microsecond busy signal on coarse Windows timers.
			busyUs = 1
		}
		w.cpuTimeBusyUs.Add(busyUs)

		sec := end.Unix()
		if sec != w.cpuCheckpointSecond {
			w.cpuCheckpointSecond = sec
			secStart := time.Unix(sec, 0)
			secBusy := max(busyUs, end.Sub(secStart).Microseconds())
			w.cpuTimeLastSecondBusy.Store(secBusy)
			if w.cpuCheckpointMinute > sec || w.cpuCheckpointMinute+secondsPerMinute < sec {
				w.cpuCheckpointMinute = sec - (sec % secondsPerMinute)
				minStart := time.Unix(w.cpuCheckpointMinute, 0)
				w.cpuTimeLastMinuteBusy.Store(max(busyUs, end.Sub(minStart).Microseconds()))
			} else {
				w.cpuTimeLastMinuteBusy.Add(busyUs)
			}
		} else {
			w.cpuTimeLastSecondBusy.Add(busyUs)
			w.cpuTimeLastMinuteBusy.Add(busyUs)
		}

		w.currentTickSecondBusy.Add(busyUs)
		elapsed := end.Sub(start)
		if elapsed < tickInterval {
			w.sleepFor(tickInterval - elapsed)
		}
		if w.currentTickSecondBusy.Load()+w.currentTickSecondWait.Load() >= time.Second.Microseconds() {
			w.currentTickSecondBusy.Store(0)
			w.currentTickSecondWait.Store(0)
			preserveUs := m.tickPreserveUs.Load()
			if preserveUs <= 0 {
				preserveUs = defaultWorkerTickPreserveInterval.Microseconds()
			}
			w.sleepFor(time.Duration(preserveUs) * time.Microsecond)
		}
	}

	m.workerMu.Lock()
	w.status.Store(uint32(workerStatusExiting))
	// Stop must see pending work either on the worker or in the shared queue.
	w.jobsMu.Lock()
	if len(w.privateJobs) > 0 {
		m.sharedMu.Lock()
		m.sharedJobs = append(m.sharedJobs, w.privateJobs...)
		m.sharedMu.Unlock()
		w.privateJobs = nil
		w.pendingLen.Store(0)
	}
	w.jobsMu.Unlock()
	m.workerMu.Unlock()

	exitCtx := w.getContext()
	for _, fn := range m.onWorkerExiting.collect() {
		fn(exitCtx)
	}
	w.status.Store(uint32(workerStatusExited))
}

func (w *poolWorker) backgroundJobTick(tickCurrent, tickMin, tickMax time.Duration) bool {
	start := time.Now()
	ranWork := false
	noActionCounter := workerNoActionCheckLimit
	for {
		job, ok := w.popJob()
		if !ok {
			break
		}
		if job != nil {
			noActionCounter = 0
			ranWork = true
			job(w.getContext())
		} else {
			noActionCounter--
		}
		if noActionCounter <= 0 && time.Since(start) >= tickCurrent {
			break
		}
	}

	w.ticks.mu.Lock()
	snapshot := slices.Clone(w.ticks.entries)
	w.ticks.mu.Unlock()

	if len(snapshot) > 0 {
		ctx := w.getContext()
		for _, entry := range snapshot {
			if entry.action != nil {
				ranWork = true
				entry.action(ctx)
			}
		}
		cost := time.Since(start)
		if cost*workerTickScaleFactor <= tickCurrent {
			tickCurrent /= workerTickScaleFactor
		} else if cost >= tickCurrent {
			tickCurrent *= workerTickScaleFactor
		}
		if tickMin < time.Microsecond {
			tickMin = fallbackBackgroundTickMin
		}
		if tickMax < tickMin {
			tickMax = tickMin
		}
		if tickCurrent < tickMin {
			tickCurrent = tickMin
		}
		if tickCurrent > tickMax {
			tickCurrent = tickMax
		}
		w.currentTickIntervalUs.Store(tickCurrent.Microseconds())
	}
	return ranWork
}

type scalingConfigure struct {
	queueSizeLimit         int
	maxWorkers             uint32
	minWorkers             uint32
	scalingUpCpuPermil     int64
	scalingUpQueueSize     uint32
	scalingUpWindowSec     int64
	scalingDownCpuPermil   int64
	scalingDownQueueSize   uint32
	scalingDownWindowSec   int64
	leakScanIntervalSecond int64
}

func defaultScalingConfigure() scalingConfigure {
	return scalingConfigure{
		queueSizeLimit:         defaultWorkerQueueSize,
		maxWorkers:             defaultWorkerMaxCount,
		minWorkers:             defaultWorkerMinCount,
		scalingUpCpuPermil:     defaultScalingUpCPUPermille,
		scalingUpQueueSize:     defaultScalingUpQueueSize,
		scalingUpWindowSec:     defaultScalingUpWindowSec,
		scalingDownCpuPermil:   defaultScalingDownCPUPermille,
		scalingDownQueueSize:   defaultScalingDownQueueSize,
		scalingDownWindowSec:   defaultScalingDownWindowSec,
		leakScanIntervalSecond: defaultLeakScanIntervalSec,
	}
}

// WorkerPoolModule ports C++ atframework::atapp::worker_pool_module.
type WorkerPoolModule struct {
	types.AppModuleBase

	needScalingUp     atomic.Bool
	closing           atomic.Bool
	cleaning          atomic.Bool
	expectWorkers     atomic.Uint32
	tickMinIntervalUs atomic.Int64
	tickMaxIntervalUs atomic.Int64
	tickPreserveUs    atomic.Int64

	cfgMu      sync.RWMutex
	scalingCfg scalingConfigure

	statsMu                     sync.Mutex
	lastScalingUpCheckpoint     time.Time
	lastScalingDownCheckpoint   time.Time
	leakScanCheckpoint          time.Time
	removedWorkersScalingUpBusy time.Duration
	removedWorkersScalingDnBusy time.Duration

	workerMu sync.Mutex
	workers  []*poolWorker

	sharedMu   sync.Mutex
	sharedJobs []WorkerJobActionFunc

	onWorkerCreated workerEventList
	onWorkerRemoved workerEventList
	onWorkerStarted workerEventList
	onWorkerExiting workerEventList
}

// NewWorkerPoolModule constructs a built-in worker pool module bound to owner.
func NewWorkerPoolModule(owner types.AppImpl) *WorkerPoolModule {
	now := time.Now()
	m := &WorkerPoolModule{
		AppModuleBase:             types.CreateAppModuleBase(owner),
		scalingCfg:                defaultScalingConfigure(),
		lastScalingUpCheckpoint:   now,
		lastScalingDownCheckpoint: now,
		leakScanCheckpoint:        now,
	}
	m.expectWorkers.Store(defaultWorkerMinCount)
	m.tickMinIntervalUs.Store(defaultWorkerTickMinInterval.Microseconds())
	m.tickMaxIntervalUs.Store(defaultWorkerTickMaxInterval.Microseconds())
	m.tickPreserveUs.Store(defaultWorkerTickPreserveInterval.Microseconds())
	return m
}

func (m *WorkerPoolModule) Name() string { return workerPoolModuleName }

// IsWorkerContextValid reports whether context addresses a background worker slot.
func IsWorkerContextValid(ctx WorkerContext) bool {
	return ctx.WorkerID > 0
}

func (*WorkerPoolModule) IsValid(ctx WorkerContext) bool {
	return IsWorkerContextValid(ctx)
}

func (m *WorkerPoolModule) Init(context.Context) error {
	m.applyConfigure()
	return nil
}

func durationMicroseconds(d interface{ AsDuration() time.Duration }) int64 {
	if d == nil {
		return 0
	}
	return d.AsDuration().Microseconds()
}

func (m *WorkerPoolModule) Reload() error {
	var cfg *pb.AtappWorkerPool
	if app := m.GetApp(); app != nil && app.GetConfig() != nil && app.GetConfig().ConfigPb != nil {
		cfg = app.GetConfig().ConfigPb.GetWorkerPool()
	}

	maxTickUs := durationMicroseconds(cfg.GetTickMaxInterval())
	if maxTickUs <= minWorkerTickInterval.Microseconds() {
		maxTickUs = defaultWorkerTickMaxInterval.Microseconds()
	}
	m.tickMaxIntervalUs.Store(maxTickUs)

	minTickUs := durationMicroseconds(cfg.GetTickMinInterval())
	if minTickUs < minWorkerTickInterval.Microseconds() {
		minTickUs = defaultWorkerTickMinInterval.Microseconds()
	}
	m.tickMinIntervalUs.Store(minTickUs)

	preserveUs := durationMicroseconds(cfg.GetTickPreserveInterval())
	if preserveUs < minWorkerTickInterval.Microseconds() {
		preserveUs = defaultWorkerTickPreserveInterval.Microseconds()
	}
	m.tickPreserveUs.Store(preserveUs)

	sc := defaultScalingConfigure()
	if cfg != nil {
		if cfg.GetQueueSize() > 0 {
			sc.queueSizeLimit = int(cfg.GetQueueSize())
		} else if cfg.QueueSize == 0 && (cfg.WorkerNumberMin != 0 || cfg.WorkerNumberMax != 0) {
			sc.queueSizeLimit = int(cfg.GetQueueSize())
		}
		if cfg.GetWorkerNumberMax() > 0 || cfg.GetWorkerNumberMin() > 0 {
			sc.maxWorkers = cfg.GetWorkerNumberMax()
			sc.minWorkers = cfg.GetWorkerNumberMin()
		}
		if sc.minWorkers > sc.maxWorkers && sc.maxWorkers > 0 {
			sc.minWorkers = sc.maxWorkers
		}
		if sc.minWorkers == 0 {
			sc.minWorkers = minBackgroundWorkers
		}
		if sc.minWorkers > sc.maxWorkers {
			sc.maxWorkers = sc.minWorkers
		}

		rules := cfg.GetScalingRules()
		upPermil := rules.GetScalingUpCpuPermillage()
		if upPermil <= 0 {
			upPermil = rules.GetScalingDownCpuPermillage()
		}
		if upPermil <= 0 {
			upPermil = defaultScalingUpCPUPermille
		}
		sc.scalingUpCpuPermil = upPermil
		sc.scalingUpQueueSize = rules.GetScalingUpQueueSize()
		if win := rules.GetScalingUpStabilizationWindow().GetSeconds(); win > 0 {
			sc.scalingUpWindowSec = win
		}

		downPermil := rules.GetScalingDownCpuPermillage()
		if downPermil <= 0 {
			downPermil = defaultScalingDownCPUPermille
		}
		sc.scalingDownCpuPermil = min(downPermil, sc.scalingUpCpuPermil)
		sc.scalingDownQueueSize = rules.GetScalingDownQueueSize()
		if win := rules.GetScalingDownStabilizationWindow().GetSeconds(); win > 0 {
			sc.scalingDownWindowSec = win
		}
		if leak := rules.GetLeakScanInterval().GetSeconds(); leak > 0 {
			sc.leakScanIntervalSecond = leak
		}
	}

	m.cfgMu.Lock()
	m.scalingCfg = sc
	m.cfgMu.Unlock()

	if !m.closing.Load() {
		m.workerMu.Lock()
		hasWorkers := len(m.workers) > 0
		m.workerMu.Unlock()
		cur := m.expectWorkers.Load()
		if !hasWorkers || cur < sc.minWorkers {
			m.expectWorkers.Store(sc.minWorkers)
		} else if cur > sc.maxWorkers {
			m.expectWorkers.Store(sc.maxWorkers)
		}
	}

	if m.IsActived() {
		m.applyConfigure()
	} else {
		m.needScalingUp.Store(true)
	}
	return nil
}

func (m *WorkerPoolModule) applyConfigure() {
	m.statsMu.Lock()
	m.lastScalingUpCheckpoint = time.Unix(0, 0)
	m.lastScalingDownCheckpoint = time.Unix(0, 0)
	m.statsMu.Unlock()
	// As in libatapp, selecting a worker or rebalancing queued jobs starts it.
	m.needScalingUp.Store(true)
}

func (m *WorkerPoolModule) getScalingConfig() scalingConfigure {
	m.cfgMu.RLock()
	defer m.cfgMu.RUnlock()
	return m.scalingCfg
}

func (m *WorkerPoolModule) Tick(ctx context.Context) bool {
	if ctx != nil && ctx.Err() != nil && !m.closing.Load() {
		return false
	}
	now := time.Now()
	if app := m.GetApp(); app != nil {
		now = app.GetSysNow()
	}
	return m.TickAt(now) > 0
}

// TickAt drives worker scaling, exited worker reclamation, and shared-job draining at now.
func (m *WorkerPoolModule) TickAt(now time.Time) int {
	if m.closing.Load() {
		m.internalReduceWorkers()
		m.rebalanceJobs()
		return m.doSharedJobOnMainThread()
	}

	sc := m.getScalingConfig()
	expectWorkers := m.expectWorkers.Load()
	if expectWorkers == 0 {
		expectWorkers = sc.minWorkers
	}

	m.statsMu.Lock()
	if now.Before(m.lastScalingUpCheckpoint) {
		m.lastScalingUpCheckpoint = now
	} else if !now.Before(m.lastScalingUpCheckpoint.Add(time.Duration(sc.scalingUpWindowSec) * time.Second)) {
		offset := now.Sub(m.lastScalingUpCheckpoint)
		m.lastScalingUpCheckpoint = now
		if offset > 0 {
			collectBusy := m.removedWorkersScalingUpBusy
			m.removedWorkersScalingUpBusy = 0
			queueSize := 0
			m.workerMu.Lock()
			for _, w := range m.workers {
				if w != nil {
					collectBusy += w.collectScalingUpBusy()
					queueSize += w.pendingJobSize()
				}
			}
			m.workerMu.Unlock()

			target := uint32(((collectBusy.Nanoseconds()*cpuPermilleScale)/offset.Nanoseconds())/sc.scalingUpCpuPermil) + 1
			if sc.scalingUpQueueSize > 0 {
				byQueue := uint32(queueSize)/sc.scalingUpQueueSize + 1
				if byQueue > target {
					target = byQueue
				}
			}
			if target > sc.maxWorkers {
				target = sc.maxWorkers
			}
			if target > expectWorkers {
				expectWorkers = target
			}
		}
	}

	if now.Before(m.lastScalingDownCheckpoint) {
		m.lastScalingDownCheckpoint = now
	} else if !now.Before(m.lastScalingDownCheckpoint.Add(time.Duration(sc.scalingDownWindowSec) * time.Second)) {
		offset := now.Sub(m.lastScalingDownCheckpoint)
		m.lastScalingDownCheckpoint = now
		if offset > 0 {
			collectBusy := m.removedWorkersScalingDnBusy
			m.removedWorkersScalingDnBusy = 0
			queueSize := 0
			m.workerMu.Lock()
			for _, w := range m.workers {
				if w != nil {
					collectBusy += w.collectScalingDownBusy()
					queueSize += w.pendingJobSize()
				}
			}
			m.workerMu.Unlock()

			target := uint32(((collectBusy.Nanoseconds() * cpuPermilleScale) / offset.Nanoseconds()) / sc.scalingDownCpuPermil)
			if sc.scalingDownQueueSize > 0 {
				byQueue := uint32(queueSize) / sc.scalingDownQueueSize
				if byQueue > target {
					target = byQueue
				}
			}
			if target < sc.minWorkers {
				target = sc.minWorkers
			}
			if target < expectWorkers {
				expectWorkers = target
			}
		}
	}

	leakWindow := time.Duration(sc.leakScanIntervalSecond) * time.Second
	needAutofix := now.Before(m.leakScanCheckpoint.Add(-leakWindow)) || !now.Before(m.leakScanCheckpoint.Add(leakWindow))
	if needAutofix {
		m.leakScanCheckpoint = now
	}
	m.statsMu.Unlock()

	if m.expectWorkers.Swap(expectWorkers) != expectWorkers {
		m.needScalingUp.Store(true)
	}
	if needAutofix {
		m.internalAutofixWorkers()
	} else {
		m.internalReduceWorkers()
	}
	m.rebalanceJobs()
	return 0
}

func (m *WorkerPoolModule) Stop() (bool, error) {
	if !m.closing.Swap(true) {
		m.expectWorkers.Store(0)
		m.workerMu.Lock()
		for _, w := range m.workers {
			if w != nil {
				w.wakeup()
			}
		}
		m.workerMu.Unlock()
	}

	m.internalReduceWorkers()

	m.workerMu.Lock()
	for _, w := range m.workers {
		if w != nil && !w.isExiting() && w.pendingJobSize() > 0 {
			m.workerMu.Unlock()
			return false, nil
		}
	}
	m.workerMu.Unlock()

	if m.sharedJobLen() > 0 {
		return false, nil
	}
	return true, nil
}

func (m *WorkerPoolModule) Cleanup() {
	m.internalCleanup()
}

func (m *WorkerPoolModule) internalCleanup() {
	m.closing.Store(true)
	m.cleaning.Store(true)
	m.expectWorkers.Store(0)

	m.workerMu.Lock()
	snapshot := slices.Clone(m.workers)
	m.workerMu.Unlock()
	for _, w := range snapshot {
		if w != nil {
			w.wakeup()
		}
	}

	sleepInterval := max(time.Millisecond, time.Duration(m.tickMinIntervalUs.Load())*time.Microsecond)
	maxSleep := max(sleepInterval, time.Duration(m.tickMaxIntervalUs.Load())*time.Microsecond)
	for m.internalReduceWorkers() {
		time.Sleep(sleepInterval)
		sleepInterval = min(maxSleep, sleepInterval*workerStopBackoffFactor)
	}

	m.onWorkerCreated.clear()
	m.onWorkerRemoved.clear()
	m.onWorkerStarted.clear()
	m.onWorkerExiting.clear()
}

func (m *WorkerPoolModule) pushSharedJob(job WorkerJobActionFunc) {
	m.sharedMu.Lock()
	m.sharedJobs = append(m.sharedJobs, job)
	m.sharedMu.Unlock()
}

func (m *WorkerPoolModule) popSharedJob() (WorkerJobActionFunc, bool) {
	m.sharedMu.Lock()
	defer m.sharedMu.Unlock()
	if len(m.sharedJobs) == 0 {
		return nil, false
	}
	job := m.sharedJobs[0]
	m.sharedJobs[0] = nil
	m.sharedJobs = m.sharedJobs[1:]
	return job, true
}

func (m *WorkerPoolModule) sharedJobLen() int {
	m.sharedMu.Lock()
	defer m.sharedMu.Unlock()
	return len(m.sharedJobs)
}

func (m *WorkerPoolModule) doSharedJobOnMainThread() int {
	tickMaxUs := m.tickMaxIntervalUs.Load()
	if tickMaxUs <= 0 {
		tickMaxUs = fallbackMainJobBudget.Microseconds()
	}
	budget := time.Duration(tickMaxUs) * time.Microsecond
	start := time.Now()
	noActionCounter := workerNoActionCheckLimit
	ran := 0
	mainCtx := WorkerContext{WorkerID: uint32(WorkerTypeMain), WorkerUniqueID: 0}
	for {
		job, ok := m.popSharedJob()
		if !ok {
			break
		}
		if job != nil {
			noActionCounter = 0
			ran++
			job(mainCtx)
		} else {
			noActionCounter--
		}
		if noActionCounter <= 0 && time.Since(start) >= budget {
			break
		}
	}
	return ran
}

func (m *WorkerPoolModule) doScalingUp() {
	if !m.needScalingUp.Load() || m.closing.Load() {
		return
	}
	var created []*poolWorker
	m.workerMu.Lock()
	if m.closing.Load() || !m.needScalingUp.Swap(false) {
		m.workerMu.Unlock()
		return
	}
	expect := int(m.expectWorkers.Load())
	for i := len(m.workers); i < expect; i++ {
		uid := globalWorkerUniqueID.Add(1)
		w := newPoolWorker(m, uint32(i+1), uid)
		m.workers = append(m.workers, w)
		created = append(created, w)
	}
	m.workerMu.Unlock()

	if len(created) > 0 {
		callbacks := m.onWorkerCreated.collect()
		for _, w := range created {
			ctx := w.getContext()
			for _, fn := range callbacks {
				fn(ctx)
			}
			w.start()
		}
	}
}

func (m *WorkerPoolModule) internalReduceWorkers() bool {
	expect := 0
	if !m.closing.Load() {
		expect = int(m.expectWorkers.Load())
	}

	var removed []*poolWorker
	var upBusy, downBusy time.Duration

	m.workerMu.Lock()
	for len(m.workers) > expect {
		last := m.workers[len(m.workers)-1]
		if last == nil {
			m.workers = m.workers[:len(m.workers)-1]
			continue
		}
		if !last.isExited() {
			break
		}
		upBusy += last.collectScalingUpBusy()
		downBusy += last.collectScalingDownBusy()
		removed = append(removed, last)
		m.workers[len(m.workers)-1] = nil
		m.workers = m.workers[:len(m.workers)-1]
	}
	for i := expect; i < len(m.workers); i++ {
		if m.workers[i] != nil {
			m.workers[i].wakeup()
		}
	}
	hasRemaining := len(m.workers) > 0
	m.workerMu.Unlock()

	if upBusy > 0 || downBusy > 0 {
		m.statsMu.Lock()
		m.removedWorkersScalingUpBusy += upBusy
		m.removedWorkersScalingDnBusy += downBusy
		m.statsMu.Unlock()
	}

	if len(removed) > 0 {
		callbacks := m.onWorkerRemoved.collect()
		for _, w := range removed {
			<-w.doneCh
			ctx := w.getContext()
			for _, fn := range callbacks {
				fn(ctx)
			}
		}
	}
	return hasRemaining
}

func (m *WorkerPoolModule) internalAutofixWorkers() {
	expect := 0
	if !m.closing.Load() {
		expect = int(m.expectWorkers.Load())
	}

	var removed []*poolWorker
	var upBusy, downBusy time.Duration

	m.workerMu.Lock()
	needAutofix := false
	for i := 0; i < len(m.workers) && i < expect; i++ {
		if m.workers[i] != nil && m.workers[i].isExited() {
			needAutofix = true
			break
		}
	}
	if !needAutofix {
		m.workerMu.Unlock()
		return
	}
	kept := make([]*poolWorker, 0, len(m.workers))
	for _, w := range m.workers {
		if w == nil {
			continue
		}
		if w.isExited() {
			upBusy += w.collectScalingUpBusy()
			downBusy += w.collectScalingDownBusy()
			removed = append(removed, w)
			continue
		}
		kept = append(kept, w)
	}
	for i, w := range kept {
		w.setWorkerID(uint32(i + 1))
	}
	m.workers = kept
	m.workerMu.Unlock()

	if upBusy > 0 || downBusy > 0 {
		m.statsMu.Lock()
		m.removedWorkersScalingUpBusy += upBusy
		m.removedWorkersScalingDnBusy += downBusy
		m.statsMu.Unlock()
	}
	if len(removed) > 0 {
		callbacks := m.onWorkerRemoved.collect()
		for _, w := range removed {
			<-w.doneCh
			ctx := w.getContext()
			for _, fn := range callbacks {
				fn(ctx)
			}
		}
	}
}

// Spawn enqueues action onto the least-loaded available worker (or shared fallback queue).
func (m *WorkerPoolModule) Spawn(action WorkerJobActionFunc) types.ErrorType {
	return m.enqueueJob(action, nil, nil)
}

// SpawnWithSelected enqueues action and writes the chosen worker context to selected.
func (m *WorkerPoolModule) SpawnWithSelected(action WorkerJobActionFunc, selected *WorkerContext) types.ErrorType {
	return m.enqueueJob(action, nil, selected)
}

// SpawnOnWorker enqueues action onto the specific worker identified by requested.
func (m *WorkerPoolModule) SpawnOnWorker(action WorkerJobActionFunc, requested WorkerContext) types.ErrorType {
	return m.enqueueJob(action, &requested, nil)
}

func (m *WorkerPoolModule) enqueueJob(action WorkerJobActionFunc, requested *WorkerContext, selected *WorkerContext) types.ErrorType {
	if action == nil {
		return types.ErrorType(ec.EN_ATBUS_ERR_PARAMS)
	}
	m.doScalingUp()
	sc := m.getScalingConfig()

	m.workerMu.Lock()
	defer m.workerMu.Unlock()

	var target *poolWorker
	if requested != nil {
		w, errCode := m.selectWorkerLocked(*requested)
		if errCode < 0 {
			return errCode
		}
		target = w
	} else {
		target = m.selectLeastLoadedLocked()
		if target == nil && m.cleaning.Load() {
			return types.EN_ATAPP_ERR_WORKER_POOL_CLOSED
		}
	}

	if target != nil && sc.queueSizeLimit > 0 && target.pendingJobSize() >= sc.queueSizeLimit {
		return types.EN_ATAPP_ERR_WORKER_POOL_BUSY
	}

	if selected != nil {
		if target != nil {
			*selected = target.getContext()
		} else {
			*selected = WorkerContext{WorkerID: uint32(WorkerTypeMain), WorkerUniqueID: 0}
		}
	}

	if target != nil {
		target.emplace(action)
	} else {
		m.pushSharedJob(action)
	}
	return types.EN_ATAPP_ERR_SUCCESS
}

func (m *WorkerPoolModule) selectWorker(ctx WorkerContext) (*poolWorker, types.ErrorType) {
	m.doScalingUp()
	m.workerMu.Lock()
	defer m.workerMu.Unlock()
	return m.selectWorkerLocked(ctx)
}

func (m *WorkerPoolModule) selectWorkerLocked(ctx WorkerContext) (*poolWorker, types.ErrorType) {
	if ctx.WorkerID == 0 {
		return nil, types.ErrorType(ec.EN_ATBUS_ERR_PARAMS)
	}
	expect := m.expectWorkers.Load()
	if ctx.WorkerID > expect {
		if m.closing.Load() {
			return nil, types.EN_ATAPP_ERR_WORKER_POOL_CLOSED
		}
		return nil, types.EN_ATAPP_ERR_WORKER_POOL_NO_AVAILABLE_WORKER
	}

	var out *poolWorker
	if int(ctx.WorkerID) <= len(m.workers) {
		candidate := m.workers[ctx.WorkerID-1]
		if candidate != nil && candidate.getContext().WorkerID == ctx.WorkerID {
			out = candidate
		}
	}
	if out == nil {
		for _, candidate := range m.workers {
			if candidate != nil && candidate.getContext().WorkerID == ctx.WorkerID {
				out = candidate
				break
			}
		}
	}
	if out != nil && out.isExiting() {
		out = nil
	}
	if out != nil {
		return out, types.EN_ATAPP_ERR_SUCCESS
	}
	if m.closing.Load() {
		return nil, types.EN_ATAPP_ERR_WORKER_POOL_CLOSED
	}
	return nil, types.EN_ATAPP_ERR_WORKER_POOL_NO_AVAILABLE_WORKER
}

func (m *WorkerPoolModule) selectLeastLoadedLocked() *poolWorker {
	expect := m.expectWorkers.Load()
	var best *poolWorker
	var bestKey workerCompareKey
	for _, w := range m.workers {
		if w == nil || w.isExiting() {
			continue
		}
		if w.getContext().WorkerID > expect {
			break
		}
		key := w.makeCompareKey()
		if best == nil || compareWorkerKeys(key, bestKey) < 0 {
			best = w
			bestKey = key
		}
	}
	return best
}

func (m *WorkerPoolModule) rebalanceJobs() {
	if m.sharedJobLen() == 0 {
		return
	}
	m.doScalingUp()
	m.workerMu.Lock()
	defer m.workerMu.Unlock()

	expect := m.expectWorkers.Load()
	var available []*poolWorker
	for _, w := range m.workers {
		if w == nil || w.isExiting() {
			continue
		}
		if w.getContext().WorkerID > expect {
			break
		}
		available = append(available, w)
	}
	if len(available) == 0 {
		return
	}
	for {
		job, ok := m.popSharedJob()
		if !ok {
			break
		}
		bestIdx := 0
		bestKey := available[0].makeCompareKey()
		for i := 1; i < len(available); i++ {
			k := available[i].makeCompareKey()
			if compareWorkerKeys(k, bestKey) < 0 {
				bestIdx = i
				bestKey = k
			}
		}
		available[bestIdx].emplace(job)
	}
}

func (m *WorkerPoolModule) AddTickCallback(action WorkerTickActionFunc, ctx ...WorkerContext) *WorkerTickActionHandle {
	var target WorkerContext
	if len(ctx) > 0 {
		target = ctx[0]
	}
	var w *poolWorker
	if target.WorkerID == 0 {
		m.doScalingUp()
		m.workerMu.Lock()
		w = m.selectLeastLoadedLocked()
		m.workerMu.Unlock()
	} else {
		var errCode types.ErrorType
		w, errCode = m.selectWorker(target)
		if errCode < 0 {
			return nil
		}
	}
	if w == nil {
		return nil
	}
	return w.addTickCallback(workerTickHandleSpecify, action)
}

func (m *WorkerPoolModule) RemoveTickCallback(handle *WorkerTickActionHandle) bool {
	if handle == nil || handle.kind != workerTickHandleSpecify {
		return false
	}
	target := handle.specifyWorker
	if target.WorkerID == 0 {
		return false
	}
	m.workerMu.Lock()
	var w *poolWorker
	for _, candidate := range m.workers {
		if candidate != nil && candidate.getContext().WorkerID == target.WorkerID {
			w = candidate
			break
		}
	}
	m.workerMu.Unlock()
	if w == nil || w.isExiting() {
		return false
	}
	removed := w.removeTickCallback(handle)
	if removed {
		w.wakeup()
	}
	return removed
}

func (m *WorkerPoolModule) ResetTickInterval(ctx WorkerContext, newInterval time.Duration) bool {
	w, errCode := m.selectWorker(ctx)
	if errCode < 0 || w == nil {
		return false
	}
	minUs := m.tickMinIntervalUs.Load()
	maxUs := m.tickMaxIntervalUs.Load()
	us := max(minUs, min(maxUs, newInterval.Microseconds()))
	w.currentTickIntervalUs.Store(us)
	w.wakeup()
	return true
}

func (m *WorkerPoolModule) GetTickInterval(ctx WorkerContext) time.Duration {
	w, errCode := m.selectWorker(ctx)
	if errCode < 0 || w == nil {
		return 0
	}
	return time.Duration(w.currentTickIntervalUs.Load()) * time.Microsecond
}

func (m *WorkerPoolModule) AddEventCallbackOnWorkerCreated(action WorkerEventCallbackFunc) *WorkerEventCallbackHandle {
	return m.onWorkerCreated.add(action)
}

func (m *WorkerPoolModule) RemoveEventCallbackOnWorkerCreated(handle *WorkerEventCallbackHandle) {
	m.onWorkerCreated.remove(handle)
}

func (m *WorkerPoolModule) AddEventCallbackOnWorkerRemoved(action WorkerEventCallbackFunc) *WorkerEventCallbackHandle {
	return m.onWorkerRemoved.add(action)
}

func (m *WorkerPoolModule) RemoveEventCallbackOnWorkerRemoved(handle *WorkerEventCallbackHandle) {
	m.onWorkerRemoved.remove(handle)
}

func (m *WorkerPoolModule) AddEventCallbackOnWorkerStarted(action WorkerEventCallbackFunc) *WorkerEventCallbackHandle {
	return m.onWorkerStarted.add(action)
}

func (m *WorkerPoolModule) RemoveEventCallbackOnWorkerStarted(handle *WorkerEventCallbackHandle) {
	m.onWorkerStarted.remove(handle)
}

func (m *WorkerPoolModule) AddEventCallbackOnWorkerExiting(action WorkerEventCallbackFunc) *WorkerEventCallbackHandle {
	return m.onWorkerExiting.add(action)
}

func (m *WorkerPoolModule) RemoveEventCallbackOnWorkerExiting(handle *WorkerEventCallbackHandle) {
	m.onWorkerExiting.remove(handle)
}

func (m *WorkerPoolModule) GetCurrentWorkerCount() int {
	m.workerMu.Lock()
	defer m.workerMu.Unlock()
	return len(m.workers)
}

func (m *WorkerPoolModule) ForeachWorkerQuickly(fn func(WorkerContext, WorkerMeta) bool) {
	if fn == nil {
		return
	}
	expect := uint32(m.GetConfigureWorkerExceptCount())
	minCount := uint32(m.GetConfigureWorkerMinCount())

	// Snapshot IDs before callbacks can reenter the pool or trigger rescaling.
	m.workerMu.Lock()
	contexts := make([]WorkerContext, 0, len(m.workers))
	for _, w := range m.workers {
		if w != nil && !w.isExiting() {
			contexts = append(contexts, w.getContext())
		}
	}
	m.workerMu.Unlock()

	var lastWorkerID uint32
	for _, ctx := range contexts {
		var meta WorkerMeta
		switch {
		case ctx.WorkerID <= minCount:
			meta.ScalingMode = WorkerScalingModeStable
		case ctx.WorkerID <= expect:
			meta.ScalingMode = WorkerScalingModeDynamic
		default:
			meta.ScalingMode = WorkerScalingModePendingToDestroy
		}
		lastWorkerID = ctx.WorkerID
		if !fn(ctx, meta) {
			return
		}
	}

	if m.closing.Load() {
		return
	}
	for workerID := lastWorkerID + 1; workerID <= minCount; workerID++ {
		if !fn(WorkerContext{WorkerID: workerID, WorkerUniqueID: 0}, WorkerMeta{ScalingMode: WorkerScalingModeStable}) {
			break
		}
	}
}

func (m *WorkerPoolModule) ForeachWorker(fn func(WorkerContext, WorkerMeta) bool) {
	if fn == nil {
		return
	}
	m.workerMu.Lock()
	workers := slices.Clone(m.workers)
	m.workerMu.Unlock()

	expect := uint32(m.GetConfigureWorkerExceptCount())
	minCount := uint32(m.GetConfigureWorkerMinCount())

	if !m.closing.Load() {
		for workerID := uint32(1); workerID <= minCount; workerID++ {
			var uniqueID uint64
			if int(workerID) <= len(workers) && workers[workerID-1] != nil {
				uniqueID = workers[workerID-1].getContext().WorkerUniqueID
			}
			if !fn(WorkerContext{WorkerID: workerID, WorkerUniqueID: uniqueID}, WorkerMeta{ScalingMode: WorkerScalingModeStable}) {
				return
			}
		}
	}
	for _, w := range workers {
		if w == nil || w.isExiting() {
			continue
		}
		ctx := w.getContext()
		if ctx.WorkerID <= minCount {
			continue
		}
		mode := WorkerScalingModePendingToDestroy
		if ctx.WorkerID <= expect {
			mode = WorkerScalingModeDynamic
		}
		if !fn(ctx, WorkerMeta{ScalingMode: mode}) {
			break
		}
	}
}

func (m *WorkerPoolModule) GetConfigureWorkerExceptCount() int {
	return int(m.expectWorkers.Load())
}

func (m *WorkerPoolModule) GetConfigureWorkerMinCount() int {
	return int(m.getScalingConfig().minWorkers)
}

func (m *WorkerPoolModule) GetConfigureWorkerMaxCount() int {
	return int(m.getScalingConfig().maxWorkers)
}

func (m *WorkerPoolModule) GetConfigureWorkerQueueSize() int {
	return m.getScalingConfig().queueSizeLimit
}

func (m *WorkerPoolModule) GetConfigureTickMinInterval() time.Duration {
	return time.Duration(m.tickMinIntervalUs.Load()) * time.Microsecond
}

func (m *WorkerPoolModule) GetConfigureTickMaxInterval() time.Duration {
	return time.Duration(m.tickMaxIntervalUs.Load()) * time.Microsecond
}

func (m *WorkerPoolModule) GetStatisticsLastSecondBusyCpuTime() time.Duration {
	m.workerMu.Lock()
	defer m.workerMu.Unlock()
	var total int64
	for _, w := range m.workers {
		if w != nil {
			total += w.cpuTimeLastSecondBusy.Load()
		}
	}
	return time.Duration(total) * time.Microsecond
}

func (m *WorkerPoolModule) GetStatisticsLastMinuteBusyCpuTime() time.Duration {
	m.workerMu.Lock()
	defer m.workerMu.Unlock()
	var total int64
	for _, w := range m.workers {
		if w != nil {
			total += w.cpuTimeLastMinuteBusy.Load()
		}
	}
	return time.Duration(total) * time.Microsecond
}
