package libatapp

import (
	"cmp"
	"slices"
	"time"

	libatapp_types "github.com/atframework/libatapp-go/types"
)

// AppTimerHandle identifies an application-owned custom timer.
type AppTimerHandle = libatapp_types.AppTimerHandle

type appCustomTimer struct {
	deadline time.Time
	callback func()
	timer    *time.Timer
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
	entry := &appCustomTimer{deadline: deadline, callback: callback}
	entry.timer = time.AfterFunc(max(0, deadline.Sub(app.GetSysNow())), app.signalCustomTimer)
	app.customTimers[handle] = entry
	return handle
}

// RemoveCustomTimer cancels a timer and releases its callback.
func (app *AppInstance) RemoveCustomTimer(handle AppTimerHandle) {
	app.customTimerMu.Lock()
	entry := app.customTimers[handle]
	delete(app.customTimers, handle)
	app.customTimerMu.Unlock()
	if entry != nil {
		entry.timer.Stop()
	}
}

// processCustomTimers runs due callbacks in deadline/registration order on the caller's goroutine.
func (app *AppInstance) processCustomTimers(now time.Time) int {
	app.customTimerMu.Lock()
	type dueTimer struct {
		handle AppTimerHandle
		entry  *appCustomTimer
	}
	var due []dueTimer
	for handle, entry := range app.customTimers {
		if !now.Before(entry.deadline) {
			due = append(due, dueTimer{handle: handle, entry: entry})
			delete(app.customTimers, handle)
		}
	}
	app.customTimerMu.Unlock()
	if len(due) == 0 {
		return 0
	}
	slices.SortFunc(due, func(a, b dueTimer) int {
		if cmp := a.entry.deadline.Compare(b.entry.deadline); cmp != 0 {
			return cmp
		}
		return cmp.Compare(a.handle, b.handle)
	})
	for _, item := range due {
		item.entry.callback()
	}
	return len(due)
}

// GetNextCustomTimerTickTime returns the earliest scheduled custom timer deadline, or zero time if none.
func (app *AppInstance) GetNextCustomTimerTickTime() time.Time {
	app.customTimerMu.Lock()
	defer app.customTimerMu.Unlock()
	var earliest time.Time
	for _, entry := range app.customTimers {
		if earliest.IsZero() || entry.deadline.Before(earliest) {
			earliest = entry.deadline
		}
	}
	return earliest
}

// ProcessCustomTimers executes all custom timers due at GetSysNow().
func (app *AppInstance) ProcessCustomTimers() int {
	return app.processCustomTimers(app.GetSysNow())
}

func (app *AppInstance) stopCustomTimers() {
	app.customTimerMu.Lock()
	timers := app.customTimers
	app.customTimers = make(map[AppTimerHandle]*appCustomTimer)
	app.customTimerMu.Unlock()
	for _, entry := range timers {
		entry.timer.Stop()
	}
}
