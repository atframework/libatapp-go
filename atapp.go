package libatapp

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	"github.com/atframework/libatapp-go/modules"
	bus "github.com/atframework/libatbus-go"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	lu "github.com/atframework/atframe-utils-go/lang_utility"
	log "github.com/atframework/atframe-utils-go/log"
	"google.golang.org/protobuf/proto"

	atframe_protocol "github.com/atframework/libatapp-go/protocol/atframe"
	"github.com/panjf2000/ants/v2"
	"github.com/zeebo/xxh3"

	libatapp_types "github.com/atframework/libatapp-go/types"
)

type (
	AppMode         = libatapp_types.AppMode
	AppFlag         = libatapp_types.AppFlag
	AppConfig       = libatapp_types.AppConfig
	Message         = libatapp_types.Message
	EventHandler    = libatapp_types.EventHandler
	AppImpl         = libatapp_types.AppImpl
	AppModuleImpl   = libatapp_types.AppModuleImpl
	AppLog          = libatapp_types.AppLog
	AppActionSender = libatapp_types.AppActionSender
	AppActionData   = libatapp_types.AppActionData
	AppModuleBase   = libatapp_types.AppModuleBase
)

const (
	defaultAppVersion    = "1.0.0"
	fallbackInitTimeout  = 30 * time.Second
	fallbackStopTimeout  = 30 * time.Second
	minStopPollInterval  = time.Millisecond
	fallbackTickInterval = 32 * time.Millisecond
	noFailedModule       = -1
)

const (
	crashDirectoryMode  = 0o755
	crashOutputFileMode = 0o666
	statusFileMode      = 0o644
)

const (
	AppEventAllModuleInited  = libatapp_types.AppEventAllModuleInited
	AppEventAllModuleCleaned = libatapp_types.AppEventAllModuleCleaned
	AppEventFinally          = libatapp_types.AppEventFinally
	AppEventConnected        = libatapp_types.AppEventConnected
	AppEventDisconnected     = libatapp_types.AppEventDisconnected
	AppEventShutdown         = libatapp_types.AppEventShutdown
	AppEventForwardRequest   = libatapp_types.AppEventForwardRequest
	AppEventForwardResponse  = libatapp_types.AppEventForwardResponse
)

// AppFinallyHandle identifies one registered finally callback.
type AppFinallyHandle uint64

type AppLogInstance struct {
	loggers []*log.Logger
	writers []log.LogWriter
}

func (appLog *AppLogInstance) close() {
	for _, w := range appLog.writers {
		w.Close()
		if worker, ok := w.(interface{ AwaitClose() }); ok {
			worker.AwaitClose()
		}
	}
}

func (appLog *AppLogInstance) GetLoggers() []*log.Logger {
	if appLog == nil {
		return nil
	}

	return appLog.loggers
}

func (appLog *AppLogInstance) GetWriters() []log.LogWriter {
	if appLog == nil {
		return nil
	}

	return appLog.writers
}

func CreateAppModuleBase(owner AppImpl) AppModuleBase {
	return libatapp_types.CreateAppModuleBase(owner)
}

type AppInstance struct {
	discovery        *modules.ServiceDiscoveryModule
	workerPoolModule *modules.WorkerPoolModule
	transport        appTransport
	// 基础配置
	config AppConfig
	flags  uint64 // 原子操作的状态标志
	mode   libatapp_types.AppMode

	// 命令行参数处理
	flagSet        *flag.FlagSet
	commandManager *CommandManager
	lastCommand    []string

	// 模块管理
	modules   []AppModuleImpl
	moduleMap map[lu.TypeID]AppModuleImpl

	// 生命周期控制
	appContext    context.Context
	stopAppHandle context.CancelFunc
	stopWake      chan struct{}

	// 定时器和事件
	tickTimer     *time.Ticker
	stopTimepoint time.Time
	stopTimeout   time.Time
	sysNowNano    atomic.Int64
	lastTickNano  atomic.Int64
	ownerPID      atomic.Int64

	customTimerMu   sync.Mutex
	customTimers    map[libatapp_types.AppTimerHandle]*appCustomTimer
	timerQueue      customTimerHeap
	nextCustomTimer libatapp_types.AppTimerHandle
	customTimerWake chan struct{}

	// 事件处理
	eventHandlers     map[string]EventHandler
	onForwardRequest  CallbackOnForwardRequestFunc
	onForwardResponse CallbackOnForwardResponseFunc
	onAppConnected    CallbackOnConnectedFunc
	onAppDisconnected CallbackOnDisconnectedFunc
	finallyHandlers   map[AppFinallyHandle]EventHandler
	finallyOrder      []AppFinallyHandle
	nextFinallyID     AppFinallyHandle
	eventMutex        sync.RWMutex

	// 信号处理
	signalChan chan os.Signal

	// 日志缓存数据
	logFrameInfoCache sync.Map
	logSinkMu         sync.RWMutex
	logSinkMakers     map[string]LogSinkMakerFunc

	// 日志
	logger *AppLogInstance

	// 协程池
	workerPool *ants.PoolWithFunc

	// 统计信息
	stats struct {
		lastProcEventCount uint64
		tickCount          uint64
		moduleReloadCount  uint64
	}

	liveConfig      atomic.Pointer[runtimeConfig]
	upgradeMode     atomic.Bool
	reloadRequested atomic.Bool
	loadMu          sync.Mutex
}

func CreateAppInstance() *AppInstance {
	ret := &AppInstance{
		mode:            libatapp_types.AppModeCustom,
		moduleMap:       make(map[lu.TypeID]AppModuleImpl),
		stopTimepoint:   time.Time{},
		stopTimeout:     time.Time{},
		eventHandlers:   make(map[string]EventHandler),
		finallyHandlers: make(map[AppFinallyHandle]EventHandler),
		customTimers:    make(map[libatapp_types.AppTimerHandle]*appCustomTimer),
		customTimerWake: make(chan struct{}, 1),
		stopWake:        make(chan struct{}, 1),
		signalChan:      make(chan os.Signal, 1),
		logger: &AppLogInstance{
			loggers: make([]*log.Logger, 0),
		},
	}
	ret.ownerPID.Store(int64(os.Getpid()))
	ret.initDefaultLogSinkMakersLocked()

	// 初始化编译信息
	initBuildInfo()

	handler := log.NewLogHandlerImpl(&ret.logFrameInfoCache, defaultLogPrefix)
	handler.AppendWriter(log.CreateLogHandlerWriter(log.NewlogStdoutWriter()))
	ret.logger.loggers = append(ret.logger.loggers, log.NewLogger(handler, ret))

	ret.flagSet = flag.NewFlagSet(
		fmt.Sprintf("%s [options...] <start|stop|reload|run> [<custom command> [command args...]]", filepath.Base(os.Args[0])), flag.ContinueOnError)
	ret.flagSet.Bool(cliFlagUpgrade, false, "preserve the registry lease during upgrade")
	ret.flagSet.Bool(cliFlagVersion, false, "print version and exit")
	ret.flagSet.Bool(cliFlagHelp, false, "print help and exit")
	ret.flagSet.String(cliFlagConfig, "", "config file path")
	ret.flagSet.String(cliFlagPID, "", "pid file path")
	for alias, target := range map[string]string{cliAliasConfig: cliFlagConfig, cliAliasConf: cliFlagConfig, cliAliasPID: cliFlagPID} {
		f := ret.flagSet.Lookup(target)
		ret.flagSet.Var(f.Value, alias, f.Usage)
	}
	ret.flagSet.String(cliFlagStartupLog, "", "startup log output <\"stdout,stderr,stdsys,/path/to/file\">")
	ret.flagSet.String(cliFlagStartupErrorFile, "", "startup error output file")
	ret.flagSet.String(cliFlagCrashOutputFile, "", "crash output file")
	ret.flagSet.String(cliFlagID, "", "set app id (highest priority, overrides config)")
	ret.flagSet.String(cliFlagIDMask, "", "set app id mask (overrides config)")

	ret.appContext, ret.stopAppHandle = context.WithCancel(context.Background())

	// 设置默认配置
	ret.config.ExecutePath = os.Args[0]
	ret.config.AppVersion = defaultAppVersion
	ret.config.BuildVersion = fmt.Sprintf("libatapp-go based atapp %s %s", ret.config.AppVersion, GetBuildInfo().ToString())

	ret.setupTransport()
	ret.workerPoolModule = modules.NewWorkerPoolModule(ret)
	_ = AtappAddModule(ret, ret.workerPoolModule)

	return ret
}

func (app *AppInstance) effectiveIDMask() string {
	if app.config.IdMaskCmd != "" {
		return app.config.IdMaskCmd
	}
	return app.config.ConfigPb.GetIdMask()
}

// Routing reads one published configuration while the next file is being loaded.
type runtimeConfig struct {
	pb                      *atframe_protocol.AtappConfigure
	id, inheritedLabelsHash uint64
	name, hash, host        string
}

func (app *AppInstance) runtimeConfig() runtimeConfig {
	if v := app.liveConfig.Load(); v != nil {
		return *v
	}
	cfg := app.config.ConfigPb
	id := app.config.IdCmd
	if id == "" {
		id = cfg.GetId()
	}
	return runtimeConfig{pb: cfg, id: ConvertAppIdByString(id, app.effectiveIDMask()), name: app.config.AppName, hash: app.config.HashCode}
}

func appNameHash(name string) string {
	h := xxh3.HashString128Seed(name, etcdcli.HashSeed)
	return fmt.Sprintf("%016X%016X", h.Hi, h.Lo)
}

func (app *AppInstance) refreshRuntimeConfigAfterSetup(before *atframe_protocol.AtappDiscovery) {
	app.loadMu.Lock()
	state := app.runtimeConfig()
	cfg := app.config.ConfigPb
	// Preserve setup edits to the loaded config unless the module published a
	// replacement through UpdateMetadata or UpdateArea.
	current := app.localDiscovery().discovery
	if current.Metadata != before.Metadata {
		cfg.Metadata = current.Metadata.Clone()
	}
	if current.Area != before.Area {
		cfg.Area = current.Area.Clone()
	}
	id := app.config.IdCmd
	if id == "" {
		id = cfg.GetId()
	}
	state.id = ConvertAppIdByString(id, app.effectiveIDMask())
	state.pb = cfg
	state.name = cfg.GetName()
	if state.name == "" {
		state.name = app.config.AppName
	}
	if state.name == "" {
		state.name = fmt.Sprintf("%s-0x%x", cfg.GetTypeName(), state.id)
	}
	cfg.Name = state.name
	state.hash = appNameHash(state.name)
	app.config.AppName = state.name
	app.config.HashCode = state.hash
	retired := app.publishRuntimeConfig(&state)
	app.loadMu.Unlock()
	app.refreshSelfEndpoint(retired...)
}

// 状态管理方法
func checkFlag(flags uint64, checked libatapp_types.AppFlag) bool {
	return flags&uint64(checked) != 0
}

func (app *AppInstance) getFlags() uint64 {
	return atomic.LoadUint64(&app.flags)
}

func (app *AppInstance) CheckFlag(flag libatapp_types.AppFlag) bool {
	return checkFlag(app.getFlags(), flag)
}

func (app *AppInstance) SetFlag(flag libatapp_types.AppFlag, value bool) bool {
	for {
		old := atomic.LoadUint64(&app.flags)
		var new uint64
		if value {
			new = old | uint64(flag)
		} else {
			new = old &^ uint64(flag)
		}
		if atomic.CompareAndSwapUint64(&app.flags, old, new) {
			return old&uint64(flag) != 0
		}
	}
}

func (app *AppInstance) InitLog(config *atframe_protocol.AtappLog) (*AppLogInstance, error) {
	if config == nil {
		return nil, fmt.Errorf("log config is nil")
	}

	globalLevel := log.ConvertLogLevel(config.Level)
	appLog := new(AppLogInstance)

	for i := range config.Category {
		catCfg := config.Category[i]
		index := catCfg.Index

		handler := log.NewLogHandlerImpl(&app.logFrameInfoCache, catCfg.Prefix)
		for sinkIndex := range catCfg.Sink {
			sinkCfg := catCfg.Sink[sinkIndex]
			maker := app.getLogSinkMaker(sinkCfg.GetType())
			if maker == nil {
				continue
			}
			out, err := maker(app, index, config, catCfg, sinkCfg)
			if err != nil {
				appLog.close()
				return nil, err
			}
			if out == nil {
				continue
			}
			writer := log.CreateLogHandlerWriter(out)
			writer.MinLevel = max(globalLevel, log.ConvertLogLevel(sinkCfg.GetLevel().GetMin()))
			writer.MaxLevel = log.ConvertLogLevel(sinkCfg.GetLevel().GetMax())
			if stackMin := catCfg.GetStacktrace().GetMin(); stackMin != "" && !strings.EqualFold(stackMin, libatapp_types.LogLevelDisable) {
				writer.EnableStackTrace = true
				writer.StackTraceLevel = log.ConvertLogLevel(stackMin)
			}
			if backendFile := sinkCfg.GetLogBackendFile(); backendFile != nil && backendFile.GetAutoFlush() != "" {
				writer.AutoFlushLevel = log.ConvertLogLevel(backendFile.GetAutoFlush())
			}
			handler.AppendWriter(writer)
			appLog.writers = append(appLog.writers, out)
		}

		if len(appLog.loggers) <= int(index) {
			appLog.loggers = append(appLog.loggers, make([]*log.Logger, int(index)+1-len(appLog.loggers))...)
		}
		appLog.loggers[index] = log.NewLogger(handler, app)
	}

	for i := range appLog.loggers {
		if appLog.loggers[i] == nil {
			handler := log.NewLogHandlerImpl(&app.logFrameInfoCache, defaultLogPrefix)
			handler.AppendWriter(log.CreateLogHandlerWriter(log.NewlogStdoutWriter()))
			appLog.loggers[i] = log.NewLogger(handler, app)
		}
	}
	return appLog, nil
}

func (app *AppInstance) IsInited() bool             { return app.CheckFlag(libatapp_types.AppFlagInitialized) }
func (app *AppInstance) IsRunning() bool            { return app.CheckFlag(libatapp_types.AppFlagRunning) }
func (app *AppInstance) IsCurrentUpgradeMode() bool { return app.upgradeMode.Load() }
func (app *AppInstance) IsClosing() bool            { return app.CheckFlag(libatapp_types.AppFlagStopping) }
func (app *AppInstance) IsClosed() bool             { return app.CheckFlag(libatapp_types.AppFlagStopped) }

func (app *AppInstance) AddModule(typeInst lu.TypeID, module AppModuleImpl) error {
	if lu.IsNil(module) {
		return fmt.Errorf("module is nil")
	}

	flags := app.getFlags()
	if checkFlag(flags, libatapp_types.AppFlagInitialized) || checkFlag(flags, libatapp_types.AppFlagInitializing) {
		return fmt.Errorf("cannot add module when app is initializing or initialized")
	}

	app.modules = append(app.modules, module)
	app.moduleMap[typeInst] = module
	module.OnBind()
	return nil
}

func AtappAddModule[ModuleType AppModuleImpl](app AppImpl, module ModuleType) error {
	if lu.IsNil(app) {
		return fmt.Errorf("app is nil")
	}

	return app.AddModule(lu.GetTypeIDOf[ModuleType](), module)
}

func (app *AppInstance) GetModule(typeInst lu.TypeID) AppModuleImpl {
	mod, ok := app.moduleMap[typeInst]
	if !ok {
		return nil
	}

	return mod
}

func AtappGetModule[ModuleType AppModuleImpl](app AppImpl) ModuleType {
	var zero ModuleType
	if lu.IsNil(app) {
		return zero
	}

	ret := app.GetModule(lu.GetTypeIDOf[ModuleType]())
	if ret == nil {
		return zero
	}

	convertRet, ok := ret.(ModuleType)
	if !ok {
		return zero
	}
	return convertRet
}

func (app *AppInstance) Init(arguments []string) (initErr error) {
	if app.IsInited() {
		return libatapp_types.EN_ATAPP_ERR_ALREADY_INITED
	}

	if app.CheckFlag(libatapp_types.AppFlagInitializing) {
		return fmt.Errorf("recursive initialization detected")
	}

	app.ownerPID.Store(int64(os.Getpid()))
	app.SetFlag(libatapp_types.AppFlagInitializing, true)
	defer app.SetFlag(libatapp_types.AppFlagInitializing, false)

	// 解析命令行参数
	if err := app.setupOptions(arguments); err != nil {
		return fmt.Errorf("setup options failed: %w", err)
	}
	app.setupCommandManager()

	if app.mode == libatapp_types.AppModeInfo {
		return nil
	}

	if app.mode == libatapp_types.AppModeHelp {
		app.flagSet.PrintDefaults()
		return nil
	}

	var initFailedModuleIndex = noFailedModule
	var initDeadline time.Time
	defer func() {
		if initErr != nil {
			timer := app.config.ConfigPb.GetTimer()
			stopDur := timer.GetStopTimeout().AsDuration()
			if stopDur <= 0 {
				stopDur = fallbackStopTimeout
			}
			deadline := time.Now().Add(stopDur)
			if !initDeadline.IsZero() && initDeadline.Before(deadline) {
				deadline = initDeadline
			}
			if app.CheckFlag(libatapp_types.AppFlagTimeout) {
				deadline = time.Now()
			}
			interval := max(minStopPollInterval, timer.GetStopInterval().AsDuration())
			for {
				app.processTransport()
				app.processCustomTimers(app.GetSysNow())
				remaining := time.Until(deadline)
				if app.closeAllModules(remaining <= 0, initFailedModuleIndex) {
					break
				}
				// Rollback has no regular tick to drain jobs handed back by exiting workers.
				if app.workerPoolModule.IsActived() {
					app.workerPoolModule.TickAt(app.GetSysNow())
				}
				time.Sleep(min(interval, max(minStopPollInterval, remaining)))
			}
			if err := app.cleanup(initFailedModuleIndex); err != nil {
				initErr = errors.Join(initErr, err)
			}
		}
	}()

	// 初始化启动流程日志
	if err := app.setupStartupLog(); err != nil {
		if app.mode == libatapp_types.AppModeStart {
			app.writeStartupErrorFile(err)
		}
		return fmt.Errorf("setup startup log failed: %w", err)
	}

	app.GetDefaultLogger().LogWarn("======================== App Initializing(startup log) ========================")

	// 设置信号处理
	if app.mode != libatapp_types.AppModeCustom && app.mode != libatapp_types.AppModeStop && app.mode != libatapp_types.AppModeReload {
		if err := app.setupSignal(); err != nil {
			if app.mode == libatapp_types.AppModeStart {
				app.writeStartupErrorFile(err)
			}
			return fmt.Errorf("setup signal failed: %w", err)
		}
	}

	// 加载配置
	if err := app.LoadConfig(app.config.ConfigFile, configRoot, configEnvPrefix, nil); err != nil {
		if app.mode == libatapp_types.AppModeStart {
			app.writeStartupErrorFile(err)
		}
		return fmt.Errorf("load config failed: %w", err)
	}
	beforeSetup := app.localDiscovery().discovery
	if err := app.prereloadModules(app.appContext); err != nil {
		return fmt.Errorf("module prereload failed: %w", err)
	}

	if app.mode == libatapp_types.AppModeCustom || app.mode == libatapp_types.AppModeStop || app.mode == libatapp_types.AppModeReload {
		if err := app.sendLastCommand(); err != nil {
			return err
		}
		app.stopAppHandle()
		app.logger.close()
		return nil
	}

	// Modules may adjust configuration (including timer.initialize_timeout) and logging before either is applied.
	for _, m := range app.modules {
		if app.appContext.Err() != nil {
			break
		}
		if !m.IsEnabled() {
			continue
		}
		if err := m.Setup(app.appContext); err != nil {
			if app.mode == libatapp_types.AppModeStart {
				app.writeStartupErrorFile(err)
			}
			return fmt.Errorf("module setup failed: %w", err)
		}
	}
	app.refreshRuntimeConfigAfterSetup(beforeSetup)

	initTimeout := app.config.ConfigPb.GetTimer().GetInitializeTimeout().AsDuration()
	if initTimeout <= 0 {
		initTimeout = fallbackInitTimeout
	}
	initContext, initCancel := context.WithTimeout(app.appContext, initTimeout)
	defer initCancel()
	if dl, ok := initContext.Deadline(); ok {
		initDeadline = dl
	}
	stopTimeoutWatcher := context.AfterFunc(initContext, func() {
		if errors.Is(initContext.Err(), context.DeadlineExceeded) {
			app.SetFlag(libatapp_types.AppFlagTimeout, true)
		}
	})
	defer stopTimeoutWatcher()

	// 初始化日志
	if err := app.setupLog(); err != nil {
		if app.mode == libatapp_types.AppModeStart {
			app.writeStartupErrorFile(err)
		}
		return fmt.Errorf("setup log failed: %w", err)
	}

	app.GetDefaultLogger().LogWarn("======================== App Initializing(setup log) ========================")

	for _, m := range app.modules {
		if initContext.Err() != nil {
			break
		}
		if !m.IsEnabled() {
			continue
		}
		if err := m.SetupLog(initContext); err != nil {
			if app.mode == libatapp_types.AppModeStart {
				app.writeStartupErrorFile(err)
			}
			return fmt.Errorf("module setup log failed: %w", err)
		}
	}

	// 设置定时器
	if err := app.setupTickTimer(); err != nil {
		if app.mode == libatapp_types.AppModeStart {
			app.writeStartupErrorFile(err)
		}
		return fmt.Errorf("setup timer failed: %w", err)
	}

	// 初始化协程池大小
	var err error
	app.workerPool, err = ants.NewPoolWithFunc(int(app.config.ConfigPb.GetWorkerPool().GetQueueSize()), func(args interface{}) {
		sender, ok := args.(*AppActionSender)
		if !ok {
			app.GetDefaultLogger().LogError("routine pool args type error, shouldn't happen!")
			return
		}
		app.processAction(sender)
	},
		ants.WithPanicHandler(func(a any) {
			app.GetDefaultLogger().LogError("Goroutine Panic:", logFieldInfo, a)
			panic(a)
		}),
	)
	if err != nil {
		if app.mode == libatapp_types.AppModeStart {
			app.writeStartupErrorFile(err)
		}
		return err
	}

	app.transport.reloadLimits(app.config.ConfigPb)
	app.transport.bus.SetLogger(app.GetDefaultLogger())
	if err := app.transport.bus.StartWithListener(app.appContext, app.GetId(), app.config.ConfigPb, app.listen); err != nil {
		return fmt.Errorf("start atbus: %w", err)
	}

	// Start reload phase
	for _, m := range app.modules {
		if initContext.Err() != nil {
			break
		}
		if !m.IsEnabled() {
			continue
		}
		if err := m.Reload(); err != nil {
			if app.mode == libatapp_types.AppModeStart {
				app.writeStartupErrorFile(err)
			}
			return fmt.Errorf("module reload failed: %w", err)
		}
	}

	// Init phase
	for moduleIndex, m := range app.modules {
		if initContext.Err() != nil {
			break
		}
		if !m.IsEnabled() {
			continue
		}
		initFailedModuleIndex = moduleIndex
		if err := m.Init(initContext); err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(initContext.Err(), context.DeadlineExceeded) {
				app.SetFlag(libatapp_types.AppFlagTimeout, true)
				err = fmt.Errorf("%w: %w", libatapp_types.EN_ATAPP_ERR_OPERATION_TIMEOUT, err)
			}
			if app.mode == libatapp_types.AppModeStart {
				app.writeStartupErrorFile(err)
			}
			return fmt.Errorf("%s module init failed: %w", m.Name(), err)
		}
		initFailedModuleIndex = noFailedModule

		m.Active()
	}

	maybeErr := initContext.Err()
	if maybeErr == nil {
		maybeErr = app.appContext.Err()
	}
	if errors.Is(maybeErr, context.DeadlineExceeded) || (maybeErr == nil && app.CheckFlag(libatapp_types.AppFlagTimeout)) {
		maybeErr = libatapp_types.EN_ATAPP_ERR_OPERATION_TIMEOUT
	}

	if maybeErr == nil {
		app.TriggerEvent(AppEventAllModuleInited, app.newLifecycleAction())

		app.SetFlag(libatapp_types.AppFlagRunning, true)
		app.SetFlag(libatapp_types.AppFlagInitialized, true)
		app.SetFlag(libatapp_types.AppFlagStopped, false)
		app.SetFlag(libatapp_types.AppFlagStopping, false)

		if app.mode == libatapp_types.AppModeStart {
			if err := app.writePidFile(); err != nil {
				app.GetDefaultLogger().LogError("Write PID file failed", logFieldError, err)
				app.writeStartupErrorFile(err)
				return fmt.Errorf("%w: %v", libatapp_types.EN_ATAPP_ERR_WRITE_PID_FILE, err)
			}
			if err := app.cleanupStartupErrorFile(); err != nil && !errors.Is(err, os.ErrNotExist) {
				app.GetDefaultLogger().LogError("Remove startup error file failed", logFieldError, err)
			}
		}

		readyMessage := fmt.Sprintf("======================== App Ready ========================\nApp Version: %s\nBuild Version: %s\nExecute Path: %s\nConfig File: %s\nHash Code: %s",
			app.GetAppVersion(),
			app.GetBuildVersion(),
			app.GetConfig().ExecutePath,
			app.GetConfig().ConfigFile,
			app.GetHashCode(),
		)
		app.GetDefaultLogger().LogWarn(readyMessage)

		// Ready phase
		for _, m := range app.modules {
			if m.IsEnabled() {
				m.Ready()
			}
		}
	} else {
		app.GetDefaultLogger().LogWarn("======================== App Startup Failed ========================")
		app.writeStartupErrorFile(maybeErr)
	}

	return maybeErr
}

func (app *AppInstance) handleSignal(sig os.Signal) {
	if _, ok := atappSignalGetStopSigs()[sig]; ok {
		app.GetDefaultLogger().LogInfo("Received signal, stopping...", slog.Any(logFieldSignal, sig))
		app.upgradeMode.Store(false)
		_ = app.Stop()
	} else if _, ok := atappSignalGetReloadSigs()[sig]; ok {
		app.GetDefaultLogger().LogInfo("Received signal, reloading...", slog.Any(logFieldSignal, sig))
		if err := app.Reload(); err != nil {
			app.GetDefaultLogger().LogError("Reload failed", logFieldError, err)
		}
	}
}

func (app *AppInstance) advanceStopState() error {
	flags := app.getFlags()
	if checkFlag(flags, libatapp_types.AppFlagStopping) && !checkFlag(flags, libatapp_types.AppFlagStopped) {
		now := app.GetSysNow()
		if app.stopTimeout.IsZero() {
			stopDur := app.config.ConfigPb.GetTimer().GetStopTimeout().AsDuration()
			if stopDur <= 0 {
				stopDur = fallbackStopTimeout
			}
			app.stopTimeout = now.Add(stopDur)
		}
		if !now.Before(app.stopTimeout) {
			app.SetFlag(libatapp_types.AppFlagTimeout, true)
		}
		forceTimeout := app.CheckFlag(libatapp_types.AppFlagTimeout)
		if now.After(app.stopTimepoint) || forceTimeout {
			app.stopTimepoint = now.Add(app.config.ConfigPb.GetTimer().GetStopInterval().AsDuration())
			app.closeAllModules(forceTimeout)
		}
	}

	if app.IsClosed() && app.IsInited() {
		return app.cleanup()
	}
	return nil
}

func (app *AppInstance) internalRunOnce(tickTimer *time.Ticker) error {
	if !app.IsInited() && !app.CheckFlag(libatapp_types.AppFlagInitializing) {
		return fmt.Errorf("app is not initialized")
	}

	if app.CheckFlag(libatapp_types.AppFlagInCallback) {
		return nil
	}

	if app.mode != libatapp_types.AppModeCustom && app.mode != libatapp_types.AppModeStart {
		return nil
	}

	var done <-chan struct{}
	if !app.IsClosing() {
		done = app.appContext.Done()
	}
	var tickChannel <-chan time.Time
	if tickTimer != nil {
		tickChannel = tickTimer.C
	}
	select {
	case <-done:
	case <-app.stopWake:
	case sig := <-app.signalChan:
		app.handleSignal(sig)
	case <-app.customTimerWake:
		app.processCustomTimers(app.GetSysNow())
	case <-tickChannel:
		if err := app.tick(); err != nil {
			app.GetDefaultLogger().LogError("Tick error", slog.Any(logFieldErr, err))
		}
	}

	return app.advanceStopState()
}

func (app *AppInstance) RunOnce(tickTimer *time.Ticker) error {
	return app.internalRunOnce(tickTimer)
}

func (app *AppInstance) Run(arguments []string) error {
	if app.IsClosed() && !app.IsInited() {
		return libatapp_types.EN_ATAPP_ERR_ALREADY_CLOSED
	}
	if !app.IsInited() {
		if err := app.Init(arguments); err != nil {
			app.GetDefaultLogger().LogError("App init failed", logFieldErr, err)
			return err
		}
	}

	// 主事件循环
	for app.IsInited() && !app.IsClosed() {
		if err := app.internalRunOnce(app.tickTimer); err != nil {
			return err
		}
	}

	return nil
}

func (app *AppInstance) closeAllModules(forceTimeout bool, initFailedIndex ...int) bool {
	failedIndex := noFailedModule
	if len(initFailedIndex) > 0 {
		failedIndex = initFailedIndex[0]
	}
	allClosed := true

	// C++ stops modules in registration order and cleans them in reverse order.
	for index, m := range app.modules {
		if index == failedIndex {
			if !m.IsEnabled() {
				continue
			}
			hooks, ok := m.(libatapp_types.AppModuleInitFailedStop)
			if !ok {
				m.Disable()
				continue
			}
			closed, err := hooks.InitFailedStop()
			if err != nil {
				app.GetDefaultLogger().LogError("Module %s init-failed stop failed: %v", m.Name(), err)
				m.Disable()
			} else if !closed {
				if forceTimeout {
					if timeout, ok := m.(libatapp_types.AppModuleInitFailedTimeout); ok {
						timeout.InitFailedTimeout()
					}
					m.Disable()
				} else {
					allClosed = false
				}
			} else {
				m.Disable()
			}
			continue
		}
		if !m.IsActived() {
			continue
		}
		if suspended, ok := m.(libatapp_types.AppModuleSuspendStop); ok && !forceTimeout && suspended.CheckSuspendStop() {
			allClosed = false
			continue
		}

		moduleClosed, err := m.Stop()
		if err != nil {
			app.GetDefaultLogger().LogError("Module %s stop failed: %v", m.Name(), err)
			m.Unactive()
		} else if !moduleClosed {
			if forceTimeout {
				m.Timeout()
				m.Unactive()
			} else {
				allClosed = false
			}
		} else {
			m.Unactive()
		}
	}

	if allClosed {
		app.SetFlag(libatapp_types.AppFlagStopped, true)
	}

	return allClosed
}

func (app *AppInstance) cleanup(initFailedIndex ...int) error {
	failedIndex := noFailedModule
	if len(initFailedIndex) > 0 {
		failedIndex = initFailedIndex[0]
	}
	for index := len(app.modules) - 1; index >= 0; index-- {
		if failedIndex >= 0 && index > failedIndex {
			continue
		}
		m := app.modules[index]
		if index == failedIndex {
			if hooks, ok := m.(libatapp_types.AppModuleInitFailedCleanup); ok {
				hooks.InitFailedCleanup()
			} else {
				m.Cleanup()
			}
			m.Disable()
			continue
		}
		if !m.IsEnabled() {
			continue
		}
		m.Cleanup()
		m.Disable()
	}
	app.TriggerEvent(AppEventAllModuleCleaned, app.newLifecycleAction())
	for _, m := range app.modules {
		m.OnUnbind()
	}

	app.closeTransport()
	signal.Stop(app.signalChan)
	if app.workerPool != nil {
		app.workerPool.Release()
	}

	if app.tickTimer != nil {
		app.tickTimer.Stop()
	}
	app.stopCustomTimers()

	err := app.cleanupPidFile()

	app.SetFlag(libatapp_types.AppFlagRunning, false)
	app.SetFlag(libatapp_types.AppFlagInitialized, false)
	app.stopAppHandle()
	app.runFinallyCallbacks()
	app.logger.close()

	return err
}

func (app *AppInstance) RunCommand(arguments []string) error {
	// 分发命令处理逻辑
	if len(arguments) == 0 {
		return libatapp_types.EN_ATAPP_ERR_COMMAND_IS_NULL
	}
	command := arguments[0]
	args := arguments[1:]

	return app.GetCommandManager().ExecuteCommand(app, command, args)
}

func (app *AppInstance) sendLastCommand() error {
	if len(app.lastCommand) == 0 {
		app.GetDefaultLogger().LogError("No command to send")
		return libatapp_types.EN_ATAPP_ERR_COMMAND_IS_NULL
	}
	ctx, cancel := context.WithTimeout(app.appContext, app.config.ConfigPb.GetTimer().GetInitializeTimeout().AsDuration())
	defer cancel()
	reply, err := connectors.RunCommand(ctx, app.GetId(), app.config.ConfigPb, app.lastCommand)
	if err != nil {
		return err
	}
	for _, line := range reply {
		if _, err := fmt.Fprintln(os.Stdout, string(line)); err != nil {
			return err
		}
	}
	return nil
}

func (app *AppInstance) Stop() error {
	if app.SetFlag(libatapp_types.AppFlagStopping, true) {
		return nil
	}
	app.GetDefaultLogger().LogWarn("======================== App Stopping ========================")

	select {
	case app.stopWake <- struct{}{}:
	default:
	}
	return nil
}

func (app *AppInstance) prereloadModules(parent context.Context) error {
	for _, m := range app.modules {
		if hook, ok := m.(libatapp_types.AppModulePrereload); ok {
			if err := hook.Prereload(parent); err != nil {
				return fmt.Errorf("%s: %w", m.Name(), err)
			}
		}
	}
	return nil
}

func (app *AppInstance) Reload() error {
	app.GetDefaultLogger().LogWarn("======================== App Reloading ========================")
	if err := app.LoadConfig(app.config.ConfigFile, configRoot, configEnvPrefix, nil); err != nil {
		return fmt.Errorf("reload config failed: %w", err)
	}
	if err := app.prereloadModules(app.appContext); err != nil {
		return fmt.Errorf("module prereload failed: %w", err)
	}

	if app.IsRunning() {
		if err := app.setupLog(); err != nil {
			return fmt.Errorf("reload log failed: %w", err)
		}
		for _, m := range app.modules {
			if !m.IsEnabled() {
				continue
			}
			if err := m.SetupLog(app.appContext); err != nil {
				return fmt.Errorf("module %s setup log failed: %w", m.Name(), err)
			}
		}
		_ = app.setupTickTimer()
	}

	app.transport.bus.SetLogger(app.GetDefaultLogger())
	if err := app.transport.bus.Reload(app.config.ConfigPb); err != nil {
		return err
	}
	app.transport.reloadLimits(app.config.ConfigPb)
	app.discovery.SetMaybeUpdateKeepaliveTopologyValue()
	app.discovery.SetMaybeUpdateKeepaliveDiscoveryValue()
	var reloadErr error
	for _, m := range app.modules {
		if !m.IsEnabled() {
			continue
		}
		if err := m.Reload(); err != nil {
			reloadErr = errors.Join(reloadErr, fmt.Errorf("module %s reload failed: %w", m.Name(), err))
		}
	}

	atomic.AddUint64(&app.stats.moduleReloadCount, 1)
	return reloadErr
}

// Getter methods
func (app *AppInstance) GetId() uint64           { return app.runtimeConfig().id }
func (app *AppInstance) GetTypeId() uint64       { return app.runtimeConfig().pb.GetTypeId() }
func (app *AppInstance) GetTypeName() string     { return app.runtimeConfig().pb.GetTypeName() }
func (app *AppInstance) GetAppName() string      { return app.runtimeConfig().name }
func (app *AppInstance) GetAppIdentity() string  { return app.runtimeConfig().pb.GetIdentity() }
func (app *AppInstance) GetHashCode() string     { return app.runtimeConfig().hash }
func (app *AppInstance) GetBuildVersion() string { return app.config.BuildVersion }

func (app *AppInstance) GetAppVersion() string {
	if s := app.transport.local.current.Load(); s != nil {
		return s.discovery.Version
	}
	app.transport.local.mu.Lock()
	defer app.transport.local.mu.Unlock()
	return app.config.AppVersion
}

func (app *AppInstance) SetAppVersion(version string) {
	c := &app.transport.local
	c.mu.Lock()
	if app.config.AppVersion == version {
		c.mu.Unlock()
		return
	}
	app.config.AppVersion = version
	if s := c.current.Load(); s != nil {
		c.publish(app.buildLocalDiscovery(app.runtimeConfig(), s))
	}
	c.mu.Unlock()
	if app.discovery != nil {
		app.discovery.SetMaybeUpdateKeepaliveDiscoveryValue()
		app.discovery.SetMaybeUpdateKeepaliveTopologyValue()
	}
	app.refreshSelfEndpoint()
}

func (app *AppInstance) SetBuildVersion(version string) {
	app.config.BuildVersion = version
}

// GetConfig exposes the loaded configuration. Treat it as read-only after setup.
// Use GetMetadata and GetArea for runtime discovery values.
func (app *AppInstance) GetConfig() *AppConfig { return &app.config }
func (app *AppInstance) GetConfigFile() string { return app.config.ConfigFile }

func (app *AppInstance) GetSysNow() time.Time {
	if ns := app.sysNowNano.Load(); ns != 0 {
		return time.Unix(0, ns)
	}
	return time.Now()
}

func (app *AppInstance) SetSysNow(now time.Time) {
	if now.IsZero() {
		app.sysNowNano.Store(0)
		return
	}
	app.sysNowNano.Store(now.UnixNano())
	app.signalCustomTimer()
}

func (app *AppInstance) LoadOriginConfigData(configFile string) (err error) {
	if configFile == "" {
		return
	}

	app.GetDefaultLogger().LogInfo("Loading config from", logFieldConfigFile, configFile)
	var yamlData map[string]interface{}
	yamlData, err = loadConfigFiles(configFile)
	if err != nil {
		app.GetDefaultLogger().LogError("Load config failed", logFieldError, err)
		return
	}

	app.config.ConfigOriginData = yamlData

	if app.config.ConfigFile == "" {
		app.config.ConfigFile = configFile
	}
	return
}

// 配置管理
func LoadConfigFromOriginDataByPath(logger *log.Logger,
	originData interface{}, target proto.Message,
	configurePrefixPath string, loadEnvironemntPrefix string,
	loadOptions *LoadConfigOptions,
	existedKeys *ConfigExistedIndex, existedSetPrefix string,
) (err error) {
	if target == nil {
		return fmt.Errorf("target is nil")
	}

	if existedKeys == nil {
		existedKeys = libatapp_types.CreateConfigExistedIndex()
	}

	if loadEnvironemntPrefix != "" {
		if _, err := LoadConfigFromEnvironemnt(loadEnvironemntPrefix, target, logger,
			loadOptions, existedKeys, existedSetPrefix); err != nil {
			logger.LogError("Load config from environment failed", logFieldError, err,
				logFieldEnvPrefix, loadEnvironemntPrefix, logFieldMessageType, target.ProtoReflect().Descriptor().FullName())
		}
	}

	if originData != nil {
		err = LoadConfigFromOriginData(originData, configurePrefixPath, target, logger,
			loadOptions, existedKeys, existedSetPrefix)
		if err != nil {
			logger.LogError("Load config by path failed", logFieldError, err, logFieldPath, configurePrefixPath,
				logFieldMessageType, target.ProtoReflect().Descriptor().FullName())
			return err
		}
	}

	// 补全Default values
	return LoadDefaultConfigMessageFields(target, logger, existedKeys, existedSetPrefix)
}

func (app *AppInstance) LoadConfigByPath(target proto.Message,
	configurePrefixPath string, loadEnvironemntPrefix string,
	existedKeys *ConfigExistedIndex, existedSetPrefix string,
) error {
	if app == nil {
		return fmt.Errorf("app is nil")
	}

	return LoadConfigFromOriginDataByPath(app.GetDefaultLogger(), app.config.ConfigOriginData, target,
		configurePrefixPath, loadEnvironemntPrefix, nil, existedKeys, existedSetPrefix)
}

func (app *AppInstance) LoadLogConfigByPath(target *atframe_protocol.AtappLog,
	configurePrefixPath string, loadEnvironemntPrefix string,
	existedKeys *ConfigExistedIndex, existedSetPrefix string,
) error {
	if app == nil {
		return fmt.Errorf("app is nil")
	}

	if target == nil {
		return fmt.Errorf("target is nil")
	}

	err := LoadConfigFromOriginDataByPath(app.GetDefaultLogger(), app.config.ConfigOriginData, target,
		configurePrefixPath, loadEnvironemntPrefix, &LoadConfigOptions{
			ReorderListIndexByField: configLogIndex,
		}, existedKeys, existedSetPrefix)
	if err != nil {
		return err
	}

	if loadEnvironemntPrefix == "" {
		return nil
	}

	// 日志Category的环境变量读取支持转义
	for i, category := range target.Category {
		if category.Name == "" {
			continue
		}
		category.Index = int32(i)

		LoadLogCategoryConfigFromEnvironemnt(fmt.Sprintf("%s_%s", loadEnvironemntPrefix, category.Name), category,
			app.GetDefaultLogger(), existedKeys, fmt.Sprintf("%scategory.%d.", existedSetPrefix, i))

		// Force index existed key
		if existedKeys != nil {
			forceIndexKey := fmt.Sprintf("%scategory.%d.index", existedSetPrefix, i)
			existedKeys.MutableExistedSet()[forceIndexKey] = struct{}{}
		}
	}

	return nil
}

func hasExplicitConfigSection(originData interface{}, configurePrefixPath, loadEnvironmentPrefix, fieldName, envInfix string) bool {
	if loadEnvironmentPrefix != "" {
		prefix := loadEnvironmentPrefix + envInfix
		for _, entry := range os.Environ() {
			if strings.HasPrefix(entry, prefix) {
				return true
			}
		}
	}
	current := originData
	if configurePrefixPath != "" {
		for _, part := range strings.Split(configurePrefixPath, configPathSeparator) {
			node, ok := current.(map[string]interface{})
			if !ok {
				return false
			}
			current, ok = node[part]
			if !ok {
				return false
			}
		}
	}
	node, ok := current.(map[string]interface{})
	if !ok {
		return false
	}
	_, ok = node[fieldName]
	return ok
}

func hasExplicitMetadataConfig(originData interface{}, configurePrefixPath, loadEnvironmentPrefix string) bool {
	return hasExplicitConfigSection(originData, configurePrefixPath, loadEnvironmentPrefix, configMetadata, envMetadataSuffix)
}

// 配置管理
func (app *AppInstance) LoadConfig(configFile string, configurePrefixPath string,
	loadEnvironemntPrefix string, existedKeys *ConfigExistedIndex,
) (err error) {
	var retired []*connectors.Endpoint
	app.loadMu.Lock()
	defer func() {
		app.loadMu.Unlock()
		if err == nil {
			app.refreshSelfEndpoint(retired...)
		}
	}()
	err = app.LoadOriginConfigData(configFile)
	if err != nil {
		return
	}

	if existedKeys == nil {
		existedKeys = libatapp_types.CreateConfigExistedIndex()
	}

	configPb := &atframe_protocol.AtappConfigure{}
	err = app.LoadConfigByPath(configPb, configurePrefixPath, loadEnvironemntPrefix, existedKeys, "")
	if err != nil {
		app.GetDefaultLogger().LogError("Load config failed", logFieldError, err)
		return
	}
	explicitMetadata := hasExplicitMetadataConfig(app.config.ConfigOriginData, configurePrefixPath, loadEnvironemntPrefix)
	explicitArea := hasExplicitConfigSection(app.config.ConfigOriginData, configurePrefixPath, loadEnvironemntPrefix, configArea, envAreaSuffix)
	previous := app.config.ConfigPb
	mask := configPb.GetIdMask()
	if app.config.IdMaskCmd != "" {
		mask = app.config.IdMaskCmd
	}
	id := app.runtimeConfig().id
	if app.config.IdCmd != "" {
		id = ConvertAppIdByString(app.config.IdCmd, mask)
	} else if id == 0 {
		id = ConvertAppIdByString(configPb.GetId(), mask)
	}
	name := app.config.AppName
	if name == "" {
		name = configPb.GetName()
	}
	if name == "" {
		name = configPb.GetMetadata().GetName()
	}
	if name == "" {
		name = fmt.Sprintf("%s-0x%x", configPb.GetTypeName(), id)
	}
	configPb.Name = name
	if previous.GetHostname() != "" {
		configPb.Hostname = previous.Hostname
	}
	if configPb.Hostname == "" {
		configPb.Hostname = configPb.GetMetadata().GetName()
	}
	if configPb.Hostname == "" {
		configPb.Hostname = configPb.GetRuntime().GetStatus().GetPodIp()
	}
	if configPb.Hostname == "" {
		for _, ip := range strings.Split(configPb.GetRuntime().GetStatus().GetPodIps(), ",") {
			if ip = strings.TrimSpace(ip); ip != "" {
				configPb.Hostname = ip
				break
			}
		}
	}
	node := bus.NewNode()
	if configPb.Hostname != "" {
		node.SetHostname(configPb.Hostname, false)
	}
	host := node.GetHostname()
	if previous.GetIdentity() != "" {
		configPb.Identity = previous.Identity
	}
	if configPb.Identity == "" {
		exe, _ := filepath.Abs(app.config.ExecutePath)
		_, path := configFileRule(configFile)
		conf, _ := filepath.Abs(path)
		input := fmt.Sprintf("%s\n%s\nid: %d\nname: %s\nhostname: %s\n", exe, conf, id, name, configPb.Hostname)
		configPb.Identity = fmt.Sprintf("%x", sha256.Sum256([]byte(input)))
	}
	hash := appNameHash(name)
	// 日志配置单独处理
	configLog := &atframe_protocol.AtappLog{}
	var logLoadEnvironemntPrefix string
	if loadEnvironemntPrefix != "" {
		logLoadEnvironemntPrefix = loadEnvironemntPrefix + envLogSuffix
	}
	var logConfigurePrefixPath string
	if configurePrefixPath == "" {
		logConfigurePrefixPath = configLogSection
	} else {
		logConfigurePrefixPath = configurePrefixPath + configPathSeparator + configLogSection
	}
	err = app.LoadLogConfigByPath(configLog, logConfigurePrefixPath, logLoadEnvironemntPrefix, existedKeys, configLogSection+configPathSeparator)
	if err != nil {
		app.GetDefaultLogger().LogError("Load log config failed", logFieldError, err)
	} else {
		// Runtime edits and reload share loadMu. Only explicit sections override
		// the most recent published values.
		metadata, area := previous.GetMetadata(), previous.GetArea()
		if s := app.transport.local.current.Load(); s != nil {
			metadata, area = s.discovery.Metadata, s.discovery.Area
		}
		if !explicitMetadata && metadata != nil {
			configPb.Metadata = metadata.Clone()
		}
		if !explicitArea && area != nil {
			configPb.Area = area.Clone()
		}
		app.config.ConfigLog = configLog
		app.config.AppName = name
		app.config.HashCode = hash
		app.config.ConfigPb = configPb
		labels := configPb.GetBus().GetInheritedLabels()
		slices.Sort(labels)
		const (
			hashCombineSalt       = 0x9e3779b97f4a7c15
			hashCombineLeftShift  = 6
			hashCombineRightShift = 2
		)
		var inheritedHash uint64
		for _, label := range labels {
			labelHash := xxh3.HashStringSeed(label, etcdcli.HashSeed)
			inheritedHash ^= labelHash + hashCombineSalt + (inheritedHash << hashCombineLeftShift) + (inheritedHash >> hashCombineRightShift)
		}
		retired = app.publishRuntimeConfig(&runtimeConfig{pb: configPb, id: id, name: name, hash: hash, host: host, inheritedLabelsHash: inheritedHash})
	}

	return
}

// 消息相关
// 事件相关
func (app *AppInstance) SetEventHandler(eventType string, handler EventHandler) {
	app.eventMutex.Lock()
	defer app.eventMutex.Unlock()
	if handler == nil {
		delete(app.eventHandlers, eventType)
		return
	}
	app.eventHandlers[eventType] = handler
}

func (app *AppInstance) newLifecycleAction() *AppActionSender {
	return &AppActionSender{Data: AppActionData{App: app}}
}

func (app *AppInstance) SetEvtOnAllModuleInited(handler EventHandler) {
	app.SetEventHandler(AppEventAllModuleInited, handler)
}

func (app *AppInstance) SetEvtOnAllModuleCleaned(handler EventHandler) {
	app.SetEventHandler(AppEventAllModuleCleaned, handler)
}

func (app *AppInstance) AddEvtOnFinally(handler EventHandler) AppFinallyHandle {
	if handler == nil {
		return 0
	}
	app.eventMutex.Lock()
	defer app.eventMutex.Unlock()
	app.nextFinallyID++
	handle := app.nextFinallyID
	app.finallyHandlers[handle] = handler
	app.finallyOrder = append(app.finallyOrder, handle)
	return handle
}

func (app *AppInstance) RemoveEvtOnFinally(handle AppFinallyHandle) {
	app.eventMutex.Lock()
	defer app.eventMutex.Unlock()
	if _, ok := app.finallyHandlers[handle]; !ok {
		return
	}
	delete(app.finallyHandlers, handle)
	for i, candidate := range app.finallyOrder {
		if candidate == handle {
			app.finallyOrder = append(app.finallyOrder[:i], app.finallyOrder[i+1:]...)
			break
		}
	}
}

func (app *AppInstance) ClearEvtOnFinally() {
	app.eventMutex.Lock()
	app.finallyHandlers = make(map[AppFinallyHandle]EventHandler)
	app.finallyOrder = nil
	app.eventMutex.Unlock()
}

func (app *AppInstance) runFinallyCallbacks() {
	app.eventMutex.Lock()
	order := append([]AppFinallyHandle(nil), app.finallyOrder...)
	handlers := make(map[AppFinallyHandle]EventHandler, len(app.finallyHandlers))
	for handle, handler := range app.finallyHandlers {
		handlers[handle] = handler
	}
	app.finallyHandlers = make(map[AppFinallyHandle]EventHandler)
	app.finallyOrder = nil
	app.eventMutex.Unlock()

	for _, handle := range order {
		if handler := handlers[handle]; handler != nil {
			handler(app, app.newLifecycleAction())
		}
	}
	app.TriggerEvent(AppEventFinally, app.newLifecycleAction())
}

func (app *AppInstance) TriggerEvent(eventType string, args *AppActionSender) int {
	app.eventMutex.RLock()
	handler, exists := app.eventHandlers[eventType]
	app.eventMutex.RUnlock()

	if exists {
		return handler(app, args)
	}
	return 0
}

func (app *AppInstance) GetAppContext() context.Context {
	return app.appContext
}

func (app *AppInstance) GetDefaultLogger() *log.Logger {
	return app.logger.loggers[0]
}

func (app *AppInstance) GetLogger(index int) *log.Logger {
	log := app.logger
	if index >= 0 && len(log.loggers) > index {
		return log.loggers[index]
	}
	return log.loggers[0]
}

// 内部辅助方法
func (app *AppInstance) setupOptions(arguments []string) error {
	// 在测试环境中，如果 arguments 为 nil，跳过参数解析
	if arguments == nil {
		return nil
	}

	// 检查是否在测试环境中
	if err := app.flagSet.Parse(arguments); err != nil {
		return err
	}

	if app.flagSet.Lookup(cliFlagConfig).Value.String() != "" {
		app.GetDefaultLogger().LogInfo("Found Config")
		app.config.ConfigFile = ExpandExpression(app.flagSet.Lookup(cliFlagConfig).Value.String())
	} else {
		app.GetDefaultLogger().LogInfo("Not Found Config")
	}

	if app.flagSet.Lookup(cliFlagVersion).Value.String() == cliBoolTrue {
		app.mode = libatapp_types.AppModeInfo
		println(app.GetBuildVersion())
		return nil
	}

	if app.flagSet.Lookup(cliFlagHelp).Value.String() == cliBoolTrue {
		app.mode = libatapp_types.AppModeHelp
		return nil
	}

	if app.flagSet.Lookup(cliFlagPID).Value.String() != "" {
		app.config.PidFile = ExpandExpression(app.flagSet.Lookup(cliFlagPID).Value.String())
	}

	if app.flagSet.Lookup(cliFlagStartupLog).Value.String() != "" {
		app.config.StartupLog = strings.Split(ExpandExpression(app.flagSet.Lookup(cliFlagStartupLog).Value.String()), ",")
	}

	if app.flagSet.Lookup(cliFlagStartupErrorFile).Value.String() != "" {
		app.config.StartupErrorFile = ExpandExpression(app.flagSet.Lookup(cliFlagStartupErrorFile).Value.String())
	}

	if app.flagSet.Lookup(cliFlagCrashOutputFile).Value.String() != "" {
		app.config.CrashOutputFile = ExpandExpression(app.flagSet.Lookup(cliFlagCrashOutputFile).Value.String())
	}

	if app.flagSet.Lookup(cliFlagID).Value.String() != "" {
		app.config.IdCmd = ExpandExpression(app.flagSet.Lookup(cliFlagID).Value.String())
	}

	if app.flagSet.Lookup(cliFlagIDMask).Value.String() != "" {
		app.config.IdMaskCmd = ExpandExpression(app.flagSet.Lookup(cliFlagIDMask).Value.String())
	}

	// 检查位置参数以确定命令
	args := app.flagSet.Args()
	app.upgradeMode.Store(app.flagSet.Lookup(cliFlagUpgrade).Value.String() == cliBoolTrue)
	if len(args) > 0 {
		switch args[0] {
		case commandStart:
			app.mode = libatapp_types.AppModeStart
		case commandStop:
			app.mode = libatapp_types.AppModeStop
			app.lastCommand = []string{commandStop}
			if app.IsCurrentUpgradeMode() || slices.Contains(args[1:], cliArgUpgrade) {
				app.lastCommand = append(app.lastCommand, cliArgUpgrade)
			}
		case commandReload:
			app.mode = libatapp_types.AppModeReload
			app.lastCommand = []string{commandReload}
			if app.IsCurrentUpgradeMode() || slices.Contains(args[1:], cliArgUpgrade) {
				app.lastCommand = append(app.lastCommand, cliArgUpgrade)
			}
		case commandRun:
			app.mode = libatapp_types.AppModeCustom
			app.lastCommand = args[1:]
		case commandHelp:
			app.mode = libatapp_types.AppModeHelp
		case commandVersion:
			app.mode = libatapp_types.AppModeInfo
		default:
			return fmt.Errorf("unknown command: %s", args[0])
		}
	}

	return nil
}

func (app *AppInstance) setupSignal() error {
	signal.Notify(app.signalChan, syscall.SIGINT, syscall.SIGHUP, syscall.SIGPIPE, syscall.SIGTERM, syscall.SIGQUIT)
	return nil
}

func (app *AppInstance) setupStartupLog() error {
	if len(app.config.StartupLog) > 0 {
		app.GetDefaultLogger().LogInfo("Setting up startup log", logFieldConfig, app.config.StartupLog)
		handler := log.NewLogHandlerImpl(&app.logFrameInfoCache, defaultLogPrefix)
		for _, path := range app.config.StartupLog {
			switch strings.ToLower(path) {
			case "", LogSinkNameStdout:
				handler.AppendWriter(log.CreateLogHandlerWriter(log.NewlogStdoutWriter()))
			case LogSinkNameStderr:
				handler.AppendWriter(log.CreateLogHandlerWriter(log.NewlogStderrWriter()))
			default:
				out, err := log.NewLogBufferedRotatingWriter(app, path, "",
					startupLogMaxBytes, startupLogRotateCount, startupLogFlushInterval, startupLogBufferBytes)
				if err != nil {
					return err
				}
				app.logger.writers = append(app.logger.writers, out)
				handler.AppendWriter(log.CreateLogHandlerWriter(out))
			}
		}
		app.logger.loggers[0] = log.NewLogger(handler, app)
	}

	if app.config.CrashOutputFile != "" {

		dir := filepath.Dir(app.config.CrashOutputFile)
		err := os.MkdirAll(dir, crashDirectoryMode)
		if err != nil {
			app.GetDefaultLogger().LogError("Create crash output dir failed", logFieldFile, app.config.CrashOutputFile, logFieldError, err)
			return err
		}

		if _, err := os.Stat(app.config.CrashOutputFile); err == nil {
			backupFile := fmt.Sprintf("%s.bak", app.config.CrashOutputFile)
			if err := os.Rename(app.config.CrashOutputFile, backupFile); err != nil {
				return err
			}
		}

		f, err := os.OpenFile(app.config.CrashOutputFile, os.O_RDWR|os.O_CREATE|os.O_APPEND, crashOutputFileMode)
		if err != nil {
			app.GetDefaultLogger().LogError("Create crash output file failed", logFieldFile, app.config.CrashOutputFile, logFieldError, err)
			return err
		}

		app.GetDefaultLogger().LogInfo("Setting up crash output file", logFieldFile, app.config.CrashOutputFile)
		err = errors.Join(debug.SetCrashOutput(f, debug.CrashOptions{}), f.Close())
		if err != nil {
			app.GetDefaultLogger().LogError("Setting up crash output file failed", logFieldFile, app.config.CrashOutputFile, logFieldError, err)
			return err
		}
	}

	return nil
}

func (app *AppInstance) setupLog() error {
	if len(app.config.ConfigLog.GetCategory()) == 0 {
		return nil
	}

	if app.config.ConfigLog == nil {
		return fmt.Errorf("setup process error, configure not loaded")
	}
	// 根据配置设置日志
	appLog, err := app.InitLog(app.config.ConfigLog)
	if err != nil {
		return err
	}

	oldLogger := app.logger
	app.logger = appLog
	oldLogger.close()

	return nil
}

func (app *AppInstance) setupTickTimer() error {
	// 定时器在 Run 方法中设置
	interval := app.config.ConfigPb.GetTimer().GetTickInterval().AsDuration()
	if interval <= 0 {
		return fmt.Errorf("tick_interval must be positive")
	}
	if app.tickTimer == nil {
		app.tickTimer = time.NewTicker(interval)
	} else {
		app.tickTimer.Reset(app.config.ConfigPb.GetTimer().GetTickInterval().AsDuration())
	}
	return nil
}

func (app *AppInstance) tick() error {
	_, err := app.tickEvents()
	return err
}

func (app *AppInstance) tickEvents() (int, error) {
	if app.SetFlag(libatapp_types.AppFlagInTick, true) {
		return 0, nil
	}

	defer app.SetFlag(libatapp_types.AppFlagInTick, false)
	atomic.AddUint64(&app.stats.tickCount, 1)
	// Bound work by elapsed time even when SetSysNow freezes the application clock.
	roundDeadline := time.Now().Add(app.config.ConfigPb.GetTimer().GetTickRoundTimeout().AsDuration())
	total := 0
	for {
		now := app.GetSysNow()
		app.lastTickNano.Store(now.UnixNano())
		if app.reloadRequested.Swap(false) {
			if err := app.Reload(); err != nil {
				return total, err
			}
		}

		active := 0
		tickContext, cancel := context.WithCancel(app.appContext)
		for _, m := range app.modules {
			if m.IsEnabled() && m.IsActived() {
				if m.Tick(tickContext) {
					active++
				}
			}
		}
		cancel()
		active += app.processTransportCount()
		active += app.processCustomTimers(now)
		total += active
		if active == 0 || !time.Now().Before(roundDeadline) {
			return total, nil
		}
	}
}

// 辅助方法：写入PID文件
func (app *AppInstance) writePidFile() error {
	if app.config.PidFile == "" {
		return nil
	}

	pid := os.Getpid()
	pidData := fmt.Sprintf("%d\n", pid)

	return os.WriteFile(app.config.PidFile, []byte(pidData), statusFileMode)
}

// 辅助方法：清理PID文件
func (app *AppInstance) cleanupPidFile() error {
	if app.config.PidFile == "" || !app.config.ConfigPb.GetRemovePidfileAfterExit() {
		return nil
	}
	data, err := os.ReadFile(app.config.PidFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(data)) != strconv.Itoa(os.Getpid()) {
		return nil
	}
	return os.Remove(app.config.PidFile)
}

// 辅助方法：写入启动失败标记文件
func (app *AppInstance) writeStartupErrorFile(err error) {
	if app.config.StartupErrorFile == "" {
		return
	}

	pidData := fmt.Sprintf("%v\n", err)
	if writeErr := os.WriteFile(app.config.StartupErrorFile, []byte(pidData), statusFileMode); writeErr != nil {
		app.GetDefaultLogger().LogError("Write startup error file failed", logFieldError, writeErr)
	}
}

// 辅助方法：清理启动失败标记文件
func (app *AppInstance) cleanupStartupErrorFile() error {
	if app.config.StartupErrorFile == "" {
		return nil
	}

	return os.Remove(app.config.StartupErrorFile)
}

// 命令处理相关
type CommandHandler func(*AppInstance, string, []string) error
type CommandResponseHandler func(*AppInstance, string, []string) ([]string, error)

type CommandManager struct {
	commands         map[string]CommandHandler
	responseCommands map[string]CommandResponseHandler
	mutex            sync.RWMutex
}

func NewCommandManager() *CommandManager {
	return &CommandManager{
		commands:         make(map[string]CommandHandler),
		responseCommands: make(map[string]CommandResponseHandler),
	}
}

func (cm *CommandManager) RegisterCommand(name string, handler CommandHandler) {
	cm.mutex.Lock()
	defer cm.mutex.Unlock()
	cm.commands[name] = handler
}

func (cm *CommandManager) RegisterCommandWithResponse(name string, handler CommandResponseHandler) {
	cm.mutex.Lock()
	defer cm.mutex.Unlock()
	cm.responseCommands[name] = handler
}

func (cm *CommandManager) ExecuteCommandWithResponse(app *AppInstance, command string, args []string) ([]string, error) {
	cm.mutex.RLock()
	handler, exists := cm.responseCommands[command]
	cm.mutex.RUnlock()
	if exists {
		return handler(app, command, args)
	}
	return nil, cm.ExecuteCommand(app, command, args)
}

func (cm *CommandManager) ExecuteCommand(app *AppInstance, command string, args []string) error {
	cm.mutex.RLock()
	responseHandler, hasResponseHandler := cm.responseCommands[command]
	handler, exists := cm.commands[command]
	if !exists && !hasResponseHandler {
		handler, exists = cm.commands[commandOnError]
	}
	cm.mutex.RUnlock()
	if hasResponseHandler {
		_, err := responseHandler(app, command, args)
		return err
	}
	if !exists {
		app.GetDefaultLogger().LogError("LogError command executed: %s %v", command, args)
		return nil
	}
	return handler(app, command, args)
}

func (cm *CommandManager) ListCommands() []string {
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()

	commands := make([]string, 0, len(cm.commands)+len(cm.responseCommands))
	for name := range cm.commands {
		commands = append(commands, name)
	}
	for name := range cm.responseCommands {
		if _, exists := cm.commands[name]; !exists {
			commands = append(commands, name)
		}
	}
	return commands
}

// GetCommandManager returns the shared local and remote command registry.
func (app *AppInstance) GetCommandManager() *CommandManager {
	if app.commandManager == nil {
		app.commandManager = NewCommandManager()
	}
	return app.commandManager
}

// 为 AppInstance 添加命令管理器
func (app *AppInstance) setupCommandManager() {
	cm := app.GetCommandManager()

	// 注册默认命令（使用包装函数来匹配 CommandHandler 签名）
	cm.RegisterCommand(commandStart, func(app *AppInstance, _command string, args []string) error {
		return app.handleStartCommand(args)
	})
	cm.RegisterCommand(commandStop, func(app *AppInstance, _command string, args []string) error {
		return app.handleStopCommand(args)
	})
	cm.RegisterCommand(commandReload, func(app *AppInstance, _command string, args []string) error {
		return app.handleReloadCommand(args)
	})
	for _, name := range []string{commandEnableDiscovery, commandDisableDiscovery, commandListDiscovery} {
		cm.RegisterCommand(name, func(app *AppInstance, command string, args []string) error {
			lines, rc := app.discoveryCommand(append([]string{command}, args...))
			for _, s := range lines {
				if _, err := fmt.Fprintln(os.Stdout, s); err != nil {
					return err
				}
			}
			return rc.Err()
		})
	}
	cm.RegisterCommand(commandOnError, func(app *AppInstance, command string, args []string) error {
		app.GetDefaultLogger().LogError("LogError command executed: %s %v", command, args)
		return nil
	})

	app.commandManager = cm
}

// 默认命令处理器
func (app *AppInstance) handleStartCommand(_args []string) error {
	app.GetDefaultLogger().LogInfo("======================== App start ========================")
	return nil
}

func (app *AppInstance) handleStopCommand(_args []string) error {
	app.GetDefaultLogger().LogInfo("======================== App received stop command ========================")
	return app.Stop()
}

func (app *AppInstance) handleReloadCommand(_args []string) error {
	app.GetDefaultLogger().LogInfo("======================== App received reload command ========================")
	if err := app.Reload(); err != nil {
		app.GetDefaultLogger().LogError("App reload failed", slog.Any(logFieldError, err))
		return err
	}
	return nil
}

var globalAppActionSenderPool = sync.Pool{
	New: func() interface{} {
		return new(AppActionSender)
	},
}

func (app *AppInstance) MakeAction(callback func(action *AppActionData) error, message_data []byte, private_data interface{}) *AppActionSender {
	sender := globalAppActionSenderPool.Get().(*AppActionSender)
	sender.Callback = callback
	sender.Data.MessageData = message_data
	sender.Data.PrivateData = private_data
	sender.Data.App = app
	return sender
}

func recycleAction(sender *AppActionSender) {
	sender.Reset()
	globalAppActionSenderPool.Put(sender)
}

// 辅助方法：写入PID文件
func (app *AppInstance) PushAction(callback func(action *AppActionData) error, message_data []byte, private_data interface{}) error {
	sender := app.MakeAction(callback, message_data, private_data)
	if callback == nil {
		recycleAction(sender)
		return fmt.Errorf("action callback is nil")
	}
	if app.workerPool == nil {
		recycleAction(sender)
		return libatapp_types.EN_ATAPP_ERR_NOT_INITED
	}
	if err := app.workerPool.Invoke(sender); err != nil {
		recycleAction(sender)
		app.GetDefaultLogger().LogError("failed to invoke action", logFieldErr, err)
		return err
	}

	return nil
}

func (app *AppInstance) processAction(sender *AppActionSender) {
	err := sender.Callback(&sender.Data)
	if err != nil {
		app.GetDefaultLogger().LogError("Action callback error", slog.Any(logFieldErr, err))
	}

	recycleAction(sender)
}
