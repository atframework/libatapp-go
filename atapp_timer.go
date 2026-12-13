package libatapp

import (
	"container/heap"
	"time"

	libatapp_types "github.com/atframework/libatapp-go/types"
)

// AppTimerHandle identifies an application-owned custom timer.
type AppTimerHandle = libatapp_types.AppTimerHandle

type appCustomTimer struct {
	handle   AppTimerHandle
	index    int
	deadline time.Time
	callback func()
	timer    *time.Timer
}

type customTimerHeap []*appCustomTimer

func (q customTimerHeap) Len() int { return len(q) }
func (q customTimerHeap) Less(i, j int) bool {
	if q[i].deadline.Equal(q[j].deadline) {
		return q[i].handle < q[j].handle
	}
	return q[i].deadline.Before(q[j].deadline)
}
func (q customTimerHeap) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
	q[i].index, q[j].index = i, j
}
func (q *customTimerHeap) Push(v any) {
	entry := v.(*appCustomTimer)
	entry.index = len(*q)
	*q = append(*q, entry)
}
func (q *customTimerHeap) Pop() any {
	i := len(*q) - 1
	entry := (*q)[i]
	(*q)[i] = nil
	*q = (*q)[:i]
	return entry
}

func (app *AppInstance) signalCustomTimer() {
	select {
	case app.customTimerWake <- struct{}{}:
	default:
	}
}

// AddCustomTimer schedules callback on the application event loop.
func (app *AppInstance) AddCustomTimer(delta time.Duration, callback func()) AppTimerHandle {
	return app.AddCustomTimerAt(app.GetSysNow().Add(delta), callback)
}

// AddCustomTimerAt schedules callback on the application event loop at deadline.
func (app *AppInstance) AddCustomTimerAt(deadline time.Time, callback func()) AppTimerHandle {
	if callback == nil || app.CheckFlag(libatapp_types.AppFlagDestroying) {
		return 0
	}
	app.customTimerMu.Lock()
	defer app.customTimerMu.Unlock()
	if app.IsClosed() && !app.IsInited() {
		return 0
	}
	app.nextCustomTimer++
	if app.nextCustomTimer == 0 {
		app.nextCustomTimer++
	}
	handle := app.nextCustomTimer
	entry := &appCustomTimer{handle: handle, deadline: deadline, callback: callback}
	entry.timer = time.AfterFunc(max(0, deadline.Sub(app.GetSysNow())), app.signalCustomTimer)
	app.customTimers[handle] = entry
	heap.Push(&app.timerQueue, entry)
	return handle
}

// RemoveCustomTimer cancels a timer and releases its callback.
func (app *AppInstance) RemoveCustomTimer(handle AppTimerHandle) {
	app.customTimerMu.Lock()
	entry := app.customTimers[handle]
	if entry != nil {
		heap.Remove(&app.timerQueue, entry.index)
		delete(app.customTimers, handle)
	}
	app.customTimerMu.Unlock()
	if entry != nil {
		entry.timer.Stop()
	}
}

// processCustomTimers runs due callbacks in deadline/registration order on the caller's goroutine.
func (app *AppInstance) processCustomTimers(now time.Time) int {
	app.customTimerMu.Lock()
	var due []*appCustomTimer
	for len(app.timerQueue) > 0 && !app.timerQueue[0].deadline.After(now) {
		entry := heap.Pop(&app.timerQueue).(*appCustomTimer)
		delete(app.customTimers, entry.handle)
		due = append(due, entry)
	}
	app.customTimerMu.Unlock()
	for _, entry := range due {
		entry.timer.Stop()
		entry.callback()
	}
	return len(due)
}

// GetNextCustomTimerTickTime returns the earliest scheduled custom timer deadline, or zero time if none.
func (app *AppInstance) GetNextCustomTimerTickTime() time.Time {
	app.customTimerMu.Lock()
	defer app.customTimerMu.Unlock()
	if len(app.timerQueue) == 0 {
		return time.Time{}
	}
	return app.timerQueue[0].deadline
}

// ProcessCustomTimers executes all custom timers due at GetSysNow().
func (app *AppInstance) ProcessCustomTimers() int {
	return app.processCustomTimers(app.GetSysNow())
}

func (app *AppInstance) stopCustomTimers() {
	app.customTimerMu.Lock()
	timers := app.customTimers
	app.timerQueue = nil
	app.customTimers = make(map[AppTimerHandle]*appCustomTimer)
	app.customTimerMu.Unlock()
	for _, entry := range timers {
		entry.timer.Stop()
	}
}
