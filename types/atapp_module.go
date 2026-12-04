package libatapp_types

import (
	"context"
	"sync"
	"time"

	lu "github.com/atframework/atframe-utils-go/lang_utility"
)

// App 应用接口
type AppModuleImpl interface {
	GetApp() AppImpl

	Name() string

	// Call this callback when a module is added into atapp for the first time
	OnBind()

	// Call this callback when a module is removed from atapp
	OnUnbind()

	// This callback is called after load configure and before initialization(include log)
	Setup(parent context.Context) error

	// This function will be called after reload and before init
	SetupLog(parent context.Context) error

	// This callback is called to initialize a module
	Init(parent context.Context) error

	// This callback is called after all modules are initialized successfully and the atapp is ready to run
	Ready()

	// This callback is called after configure is reloaded
	Reload() error

	// This callback may be called more than once, when the first return false, or this module will be disabled.
	Stop() (bool, error)

	// This callback only will be call once after all module stopped
	Cleanup()

	// This callback be called if the module can not be stopped even in a long time.
	// After this event, all module and atapp will be forced stopped.
	Timeout()

	// This function will be called in every tick if it's actived. return true when busy.
	Tick(parent context.Context) bool

	IsActived() bool
	Active()
	Unactive()

	IsEnabled() bool
	Enable()
	Disable()
}

// AppModulePrereload is called after configuration is loaded and before it is applied.
type AppModulePrereload interface {
	Prereload(parent context.Context) error
}

// AppModuleInitFailedStop drives rollback for a module whose Init failed.
type AppModuleInitFailedStop interface {
	InitFailedStop() (bool, error)
}

// AppModuleInitFailedTimeout handles rollback timeout for a module whose Init failed.
type AppModuleInitFailedTimeout interface {
	InitFailedTimeout()
}

// AppModuleInitFailedCleanup releases resources for a module whose Init failed.
type AppModuleInitFailedCleanup interface {
	InitFailedCleanup()
}

// AppModuleSuspendStop allows a module to defer Stop while its condition remains true.
type AppModuleSuspendStop interface {
	CheckSuspendStop() bool
}

type AppModuleBase struct {
	_       lu.NoCopy
	owner   AppImpl
	actived bool
	enabled bool

	suspendMu       sync.Mutex
	suspendFn       func() bool
	suspendDeadline time.Time
	suspendDuration time.Duration
}

func CreateAppModuleBase(owner AppImpl) AppModuleBase {
	return AppModuleBase{
		owner:   owner,
		actived: false,
		enabled: true,
	}
}

func (m *AppModuleBase) GetApp() AppImpl {
	return m.owner
}

func (m *AppModuleBase) OnBind() {}

func (m *AppModuleBase) OnUnbind() {}

func (m *AppModuleBase) Setup(_initCtx context.Context) error {
	return nil
}

func (m *AppModuleBase) SetupLog(_initCtx context.Context) error {
	return nil
}

func (m *AppModuleBase) Prereload(_initCtx context.Context) error {
	return nil
}

func (m *AppModuleBase) Ready() {}

func (m *AppModuleBase) Reload() error {
	return nil
}

func (m *AppModuleBase) Stop() (bool, error) {
	return true, nil
}

func (m *AppModuleBase) Cleanup() {}

func (m *AppModuleBase) Timeout() {}

func (m *AppModuleBase) Tick(_initCtx context.Context) bool {
	return false
}

func (m *AppModuleBase) IsActived() bool {
	return m.actived
}

func (m *AppModuleBase) Active() {
	m.actived = true
}

func (m *AppModuleBase) Unactive() {
	m.actived = false
}

func (m *AppModuleBase) IsEnabled() bool {
	return m.enabled
}

func (m *AppModuleBase) Enable() {
	m.enabled = true
}

func (m *AppModuleBase) Disable() {
	m.enabled = false
	m.actived = false
}

func (m *AppModuleBase) GetAppID() uint64 {
	if m.owner == nil {
		return 0
	}
	return m.owner.GetId()
}

func (m *AppModuleBase) GetAppTypeID() uint64 {
	if m.owner == nil {
		return 0
	}
	return m.owner.GetTypeId()
}

func (m *AppModuleBase) GetSysNow() time.Time {
	return m.owner.GetSysNow()
}

// SuspendStop defers the next Stop call while fn returns true or timeout expires.
func (m *AppModuleBase) SuspendStop(timeout time.Duration, fn func() bool) {
	m.suspendMu.Lock()
	m.suspendDuration = timeout
	m.suspendFn = fn
	m.suspendDeadline = time.Time{}
	m.suspendMu.Unlock()
}

// CheckSuspendStop reports whether the module still needs to defer stopping.
func (m *AppModuleBase) CheckSuspendStop() bool {
	m.suspendMu.Lock()
	if m.suspendFn == nil {
		m.suspendMu.Unlock()
		return false
	}
	now := m.GetSysNow()
	if m.suspendDeadline.IsZero() {
		m.suspendDeadline = now.Add(m.suspendDuration)
	}
	if !now.Before(m.suspendDeadline) {
		m.suspendFn = nil
		m.suspendDeadline = time.Time{}
		m.suspendMu.Unlock()
		return false
	}
	fn := m.suspendFn
	m.suspendMu.Unlock()

	if fn() {
		return true
	}
	m.suspendMu.Lock()
	m.suspendFn = nil
	m.suspendDeadline = time.Time{}
	m.suspendMu.Unlock()
	return false
}
