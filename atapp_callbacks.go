package libatapp

import (
	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/modules"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	libatapp_types "github.com/atframework/libatapp-go/types"
	bus "github.com/atframework/libatbus-go"
	bt "github.com/atframework/libatbus-go/types"
	"time"
)

type (
	WorkerPoolModule          = modules.WorkerPoolModule
	WorkerContext             = modules.WorkerContext
	WorkerMeta                = modules.WorkerMeta
	WorkerScalingMode         = modules.WorkerScalingMode
	WorkerType                = modules.WorkerType
	WorkerJobActionFunc       = modules.WorkerJobActionFunc
	WorkerTickActionFunc      = modules.WorkerTickActionFunc
	WorkerEventCallbackFunc   = modules.WorkerEventCallbackFunc
	WorkerTickActionHandle    = modules.WorkerTickActionHandle
	WorkerEventCallbackHandle = modules.WorkerEventCallbackHandle
)

const (
	WorkerScalingModeStable           = modules.WorkerScalingModeStable
	WorkerScalingModeDynamic          = modules.WorkerScalingModeDynamic
	WorkerScalingModePendingToDestroy = modules.WorkerScalingModePendingToDestroy

	WorkerTypeAnyWorker = modules.WorkerTypeAnyWorker
	WorkerTypeMain      = modules.WorkerTypeMain
)

// AppMessageSender mirrors C++ app::message_sender_t for typed forward callbacks.
type AppMessageSender struct {
	DirectSourceID uint64
	ID             uint64
	Name           string
	Remote         *connectors.Endpoint
}

type (
	CallbackOnForwardRequestFunc  func(*AppInstance, AppMessageSender, Message) int32
	CallbackOnForwardResponseFunc func(*AppInstance, AppMessageSender, Message, int32) int32
	CallbackOnConnectedFunc       func(*AppInstance, bt.Endpoint, int32) int32
	CallbackOnDisconnectedFunc    func(*AppInstance, bt.Endpoint, int32) int32
)

func (app *AppInstance) GetWorkerPoolModule() *modules.WorkerPoolModule {
	return app.workerPoolModule
}

func (app *AppInstance) GetBusNode() bus.Node {
	return app.transport.bus.GetBusNode()
}

// Tick executes one deterministic tick cycle (transport, custom timers, modules, and stop state).
func (app *AppInstance) Tick() error {
	if !app.IsInited() && !app.CheckFlag(libatapp_types.AppFlagInitializing) {
		return libatapp_types.EN_ATAPP_ERR_NOT_INITED
	}
	if err := app.tick(); err != nil {
		return err
	}
	return app.advanceStopState()
}

func (app *AppInstance) SetEvtOnForwardRequest(fn CallbackOnForwardRequestFunc) {
	app.eventMutex.Lock()
	app.onForwardRequest = fn
	app.eventMutex.Unlock()
}

func (app *AppInstance) GetEvtOnForwardRequest() CallbackOnForwardRequestFunc {
	app.eventMutex.RLock()
	defer app.eventMutex.RUnlock()
	return app.onForwardRequest
}

func (app *AppInstance) SetEvtOnForwardResponse(fn CallbackOnForwardResponseFunc) {
	app.eventMutex.Lock()
	app.onForwardResponse = fn
	app.eventMutex.Unlock()
}

func (app *AppInstance) GetEvtOnForwardResponse() CallbackOnForwardResponseFunc {
	app.eventMutex.RLock()
	defer app.eventMutex.RUnlock()
	return app.onForwardResponse
}

func (app *AppInstance) SetEvtOnAppConnected(fn CallbackOnConnectedFunc) {
	app.eventMutex.Lock()
	app.onAppConnected = fn
	app.eventMutex.Unlock()
}

func (app *AppInstance) GetEvtOnAppConnected() CallbackOnConnectedFunc {
	app.eventMutex.RLock()
	defer app.eventMutex.RUnlock()
	return app.onAppConnected
}

func (app *AppInstance) SetEvtOnAppDisconnected(fn CallbackOnDisconnectedFunc) {
	app.eventMutex.Lock()
	app.onAppDisconnected = fn
	app.eventMutex.Unlock()
}

func (app *AppInstance) GetEvtOnAppDisconnected() CallbackOnDisconnectedFunc {
	app.eventMutex.RLock()
	defer app.eventMutex.RUnlock()
	return app.onAppDisconnected
}

func (app *AppInstance) GetEvtOnAllModuleInited() EventHandler {
	app.eventMutex.RLock()
	defer app.eventMutex.RUnlock()
	return app.eventHandlers[AppEventAllModuleInited]
}

func (app *AppInstance) GetEvtOnAllModuleCleaned() EventHandler {
	app.eventMutex.RLock()
	defer app.eventMutex.RUnlock()
	return app.eventHandlers[AppEventAllModuleCleaned]
}

func (app *AppInstance) GetLastTickTime() time.Time {
	ns := app.lastTickNano.Load()
	if ns == 0 {
		return app.GetSysNow()
	}
	return time.Unix(0, ns)
}

func (app *AppInstance) GetNextTickTime() time.Time {
	interval := app.runtimeConfig().pb.GetTimer().GetTickInterval().AsDuration()
	if interval <= 0 {
		interval = 32 * time.Millisecond
	}
	return app.GetLastTickTime().Add(interval)
}

// ConvertAppIdByString parses idIn using this app's configured id_mask.
func (app *AppInstance) ConvertAppIdByString(idIn string) uint64 {
	return ConvertAppIdByString(idIn, app.effectiveIDMask())
}

// ConvertAppIdToString formats idIn using this app's configured id_mask.
func (app *AppInstance) ConvertAppIdToString(idIn uint64, hex ...bool) string {
	useHex := len(hex) > 0 && hex[0]
	return ConvertAppIdToString(idIn, SplitIdsByString(app.effectiveIDMask()), useHex)
}

func (app *AppInstance) MutableMetadata() *pb.AtappMetadata {
	if app.config.ConfigPb == nil {
		app.config.ConfigPb = &pb.AtappConfigure{}
	}
	meta := app.config.ConfigPb.MutableMetadata()
	if live := app.liveConfig.Load(); live != nil && live.pb != nil && live.pb != app.config.ConfigPb {
		meta = live.pb.MutableMetadata()
	}
	app.discovery.SetMaybeUpdateKeepaliveDiscoveryMetadata()
	return meta
}

func (app *AppInstance) MutableArea() *pb.AtappArea {
	if app.config.ConfigPb == nil {
		app.config.ConfigPb = &pb.AtappConfigure{}
	}
	area := app.config.ConfigPb.MutableArea()
	if live := app.liveConfig.Load(); live != nil && live.pb != nil && live.pb != app.config.ConfigPb {
		area = live.pb.MutableArea()
	}
	app.discovery.SetMaybeUpdateKeepaliveDiscoveryArea()
	return area
}

// RunNoblock pumps non-blocking transport, custom timer, signal, and tick events without sleeping.
func (app *AppInstance) RunNoblock(maxEventCount ...uint64) (int, error) {
	if !app.IsInited() && !app.CheckFlag(libatapp_types.AppFlagInitializing) {
		return 0, libatapp_types.EN_ATAPP_ERR_NOT_INITED
	}
	if app.CheckFlag(libatapp_types.AppFlagInCallback) {
		return 0, nil
	}
	var limit uint64
	if len(maxEventCount) > 0 {
		limit = maxEventCount[0]
	}
	var total uint64
	for {
		select {
		case sig := <-app.signalChan:
			app.handleSignal(sig)
			total++
		default:
		}
		events := app.processTransportCount()
		timers := app.processCustomTimers(app.GetSysNow())
		if err := app.tick(); err != nil {
			return int(total), err
		}
		step := uint64(events + timers)
		if err := app.advanceStopState(); err != nil {
			return int(total + step), err
		}
		total += step
		if step == 0 || (limit > 0 && total >= limit) || !app.IsInited() || app.IsClosed() {
			break
		}
	}
	return int(total), nil
}
