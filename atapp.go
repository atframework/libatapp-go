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
	discovery *modules.ServiceDiscoveryModule
	transport appTransport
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

	// 定时器和事件
	tickTimer     *time.Ticker
	stopTimepoint time.Time
	stopTimeout   time.Time

	// 事件处理
	eventHandlers map[string]EventHandler
	eventMutex    sync.RWMutex

	// 信号处理
	signalChan chan os.Signal

	// 日志缓存数据
	logFrameInfoCache sync.Map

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

func CreateAppInstance() AppImpl {
	ret := &AppInstance{
		mode:          libatapp_types.AppModeHelp,
		moduleMap:     make(map[lu.TypeID]AppModuleImpl),
		stopTimepoint: time.Time{},
		stopTimeout:   time.Time{},
		eventHandlers: make(map[string]EventHandler),
		signalChan:    make(chan os.Signal, 1),
		logger: &AppLogInstance{
			loggers: make([]*log.Logger, 0),
		},
	}

	// 初始化编译信息
	initBuildInfo()

	handler := log.NewLogHandlerImpl(&ret.logFrameInfoCache, "[%P][%L](%k:%n): ")
	handler.AppendWriter(log.CreateLogHandlerWriter(log.NewlogStdoutWriter()))
	ret.logger.loggers = append(ret.logger.loggers, log.NewLogger(handler, ret))

	ret.flagSet = flag.NewFlagSet(
		fmt.Sprintf("%s [options...] <start|stop|reload|run> [<custom command> [command args...]]", filepath.Base(os.Args[0])), flag.ContinueOnError)
	ret.flagSet.Bool("upgrade", false, "preserve the registry lease during upgrade")
	ret.flagSet.Bool("version", false, "print version and exit")
	ret.flagSet.Bool("help", false, "print help and exit")
	ret.flagSet.String("config", "", "config file path")
	ret.flagSet.String("pid", "", "pid file path")
	for alias, target := range map[string]string{"c": "config", "conf": "config", "p": "pid"} {
		f := ret.flagSet.Lookup(target)
		ret.flagSet.Var(f.Value, alias, f.Usage)
	}
	ret.flagSet.String("startup-log", "", "startup log output <\"stdout,stderr,stdsys,/path/to/file\">")
	ret.flagSet.String("crash-output-file", "", "crash output file")
	ret.flagSet.String("id", "", "set app id (highest priority, overrides config)")

	ret.appContext, ret.stopAppHandle = context.WithCancel(context.Background())

	// 设置默认配置
	ret.config.ExecutePath = os.Args[0]
	ret.config.AppVersion = "1.0.0"
	ret.config.BuildVersion = fmt.Sprintf("libatapp-go based atapp %s %s", ret.config.AppVersion, GetBuildInfo().ToString())

	ret.setupTransport()

	return ret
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
	return runtimeConfig{pb: cfg, id: ConvertAppIdByString(id, cfg.GetIdMask()), name: app.config.AppName, hash: app.config.HashCode}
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
		index := config.Category[i].Index

		handler := log.NewLogHandlerImpl(&app.logFrameInfoCache, config.Category[i].Prefix)
		for sinkIndex := range config.Category[i].Sink {
			writer := log.CreateLogHandlerWriter(nil)
			writer.MinLevel = max(globalLevel, log.ConvertLogLevel(config.Category[i].Sink[sinkIndex].GetLevel().GetMin()))
			writer.MaxLevel = log.ConvertLogLevel(config.Category[i].Sink[sinkIndex].GetLevel().GetMax())

			if config.Category[i].Sink[sinkIndex].Type == "file" {
				flushInterval := config.Category[i].Sink[sinkIndex].GetLogBackendFile().GetFlushInterval().AsDuration()
				bufferWriter, err := log.NewLogBufferedRotatingWriter(app,
					config.Category[i].Sink[sinkIndex].GetLogBackendFile().GetFile(),
					config.Category[i].Sink[sinkIndex].GetLogBackendFile().GetWritingAlias(),
					config.Category[i].Sink[sinkIndex].GetLogBackendFile().GetRotate().GetSize(),
					config.Category[i].Sink[sinkIndex].GetLogBackendFile().GetRotate().GetNumber(),
					flushInterval,
					65536)
				if err != nil {
					appLog.close()
					return nil, err
				}
				writer.Out = bufferWriter
				if config.Category[i].GetStacktrace().GetMin() != "disable" {
					writer.EnableStackTrace = true
					writer.StackTraceLevel = log.ConvertLogLevel(config.Category[i].GetStacktrace().GetMin())
				}
				writer.AutoFlushLevel = log.ConvertLogLevel(config.Category[i].Sink[sinkIndex].GetLogBackendFile().AutoFlush)
				handler.AppendWriter(writer)
				appLog.writers = append(appLog.writers, writer.Out)
			}

			if config.Category[i].Sink[sinkIndex].Type == "stdout" {
				writer.Out = log.NewlogStdoutWriter()
				handler.AppendWriter(writer)
				appLog.writers = append(appLog.writers, writer.Out)
			}

			if config.Category[i].Sink[sinkIndex].Type == "stderr" {
				writer.Out = log.NewlogStderrWriter()
				handler.AppendWriter(writer)
				appLog.writers = append(appLog.writers, writer.Out)
			}
		}

		if len(appLog.loggers) <= int(index) {
			appLog.loggers = append(appLog.loggers, make([]*log.Logger, int(index)+1-len(appLog.loggers))...)
		}
		appLog.loggers[index] = log.NewLogger(handler, app)
	}

	for i := range appLog.loggers {
		if appLog.loggers[i] == nil {
			handler := log.NewLogHandlerImpl(&app.logFrameInfoCache, "[%P][%L](%k:%n): ")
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
		return nil
	}

	if app.CheckFlag(libatapp_types.AppFlagInitializing) {
		return fmt.Errorf("recursive initialization detected")
	}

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

	defer func() {
		if initErr != nil {
			app.stopAppHandle()
			timer := app.config.ConfigPb.GetTimer()
			deadline := time.Now().Add(timer.GetStopTimeout().AsDuration())
			interval := max(time.Millisecond, timer.GetStopInterval().AsDuration())
			for {
				remaining := time.Until(deadline)
				if app.closeAllModules(remaining <= 0) {
					break
				}
				time.Sleep(min(interval, remaining))
			}
			if err := app.cleanup(); err != nil {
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
	if err := app.LoadConfig(app.config.ConfigFile, "atapp", "ATAPP", nil); err != nil {
		if app.mode == libatapp_types.AppModeStart {
			app.writeStartupErrorFile(err)
		}
		return fmt.Errorf("load config failed: %w", err)
	}

	if app.mode == libatapp_types.AppModeCustom || app.mode == libatapp_types.AppModeStop || app.mode == libatapp_types.AppModeReload {
		if err := app.sendLastCommand(); err != nil {
			return err
		}
		app.stopAppHandle()
		app.logger.close()
		return nil
	}

	// 初始化日志
	if err := app.setupLog(); err != nil {
		if app.mode == libatapp_types.AppModeStart {
			app.writeStartupErrorFile(err)
		}
		return fmt.Errorf("setup log failed: %w", err)
	}

	app.GetDefaultLogger().LogWarn("======================== App Initializing(setup log) ========================")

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
		// , ants.WithNonblocking(true)
		ants.WithPanicHandler(func(a any) {
			app.GetDefaultLogger().LogError("Goroutine Panic:", "info", a)
			panic(a)
		}),
	)
	if err != nil {
		if app.mode == libatapp_types.AppModeStart {
			app.writeStartupErrorFile(err)
		}
		return err
	}

	initContext, initCancel := context.WithTimeout(app.appContext, app.config.ConfigPb.GetTimer().GetInitializeTimeout().AsDuration())
	defer initCancel()

	app.transport.loop.SetBufferLimits(app.config.ConfigPb.GetBus().GetSendBufferNumber(), app.config.ConfigPb.GetBus().GetSendBufferSize())
	if err := app.transport.bus.StartWithListener(app.appContext, app.GetId(), app.config.ConfigPb, app.listen); err != nil {
		return fmt.Errorf("start atbus: %w", err)
	}
	// 初始化所有模块
	// Setup phase
	for _, m := range app.modules {
		if initContext.Err() != nil {
			break
		}
		if err := m.Setup(initContext); err != nil {
			if app.mode == libatapp_types.AppModeStart {
				app.writeStartupErrorFile(err)
			}
			return fmt.Errorf("module setup failed: %w", err)
		}

		m.Enable()
	}

	// Setup log phase
	for _, m := range app.modules {
		if initContext.Err() != nil {
			break
		}
		if err := m.SetupLog(initContext); err != nil {
			if app.mode == libatapp_types.AppModeStart {
				app.writeStartupErrorFile(err)
			}
			return fmt.Errorf("module setup log failed: %w", err)
		}
	}

	// Start reload phase
	for _, m := range app.modules {
		if initContext.Err() != nil {
			break
		}
		if err := m.Reload(); err != nil {
			if app.mode == libatapp_types.AppModeStart {
				app.writeStartupErrorFile(err)
			}
			return fmt.Errorf("module reload failed: %w", err)
		}
	}

	// Init phase
	for _, m := range app.modules {
		if initContext.Err() != nil {
			break
		}
		if err := m.Init(initContext); err != nil {
			if app.mode == libatapp_types.AppModeStart {
				app.writeStartupErrorFile(err)
			}
			return fmt.Errorf("%s module init failed: %w", m.Name(), err)
		}

		m.Active()
	}

	maybeErr := initContext.Err()
	if maybeErr == nil {
		maybeErr = app.appContext.Err()
	}

	if maybeErr == nil {
		// TODO: evt_on_all_module_inited_(*this);

		app.SetFlag(libatapp_types.AppFlagRunning, true)
		app.SetFlag(libatapp_types.AppFlagInitialized, true)
		app.SetFlag(libatapp_types.AppFlagStopped, false)
		app.SetFlag(libatapp_types.AppFlagStopping, false)

		if app.mode == libatapp_types.AppModeStart {
			if err := app.writePidFile(); err != nil {
				app.GetDefaultLogger().LogError("Write PID file failed", "error", err)
			}
			if err := app.cleanupStartupErrorFile(); err != nil && !errors.Is(err, os.ErrNotExist) {
				app.GetDefaultLogger().LogError("Remove startup error file failed", "error", err)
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
			m.Ready()
		}
	} else {
		app.GetDefaultLogger().LogWarn("======================== App Startup Failed ========================")

		// 失败处理
		_ = app.Stop()

		for app.IsInited() && !app.IsClosed() {
			if err := app.internalRunOnce(app.tickTimer); err != nil {
				break
			}
		}

		app.writeStartupErrorFile(maybeErr)
	}

	return maybeErr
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
	select {
	case <-done:
		break
	case sig := <-app.signalChan:
		if _, ok := atappSignalGetStopSigs()[sig]; ok {
			app.GetDefaultLogger().LogInfo("Received signal, stopping...", slog.Any("signal", sig))
			_ = app.Stop()
		} else if _, ok := atappSignalGetReloadSigs()[sig]; ok {
			app.GetDefaultLogger().LogInfo("Received signal, reloading...", slog.Any("signal", sig))
			if err := app.Reload(); err != nil {
				app.GetDefaultLogger().LogError("Reload failed", "error", err)
			}
		}
	case <-tickTimer.C:
		if err := app.tick(); err != nil {
			app.GetDefaultLogger().LogError("Tick error", slog.Any("err", err))
		}
	}

	flags := app.getFlags()
	if checkFlag(flags, libatapp_types.AppFlagStopping) && !checkFlag(flags, libatapp_types.AppFlagStopped) {
		now := app.GetSysNow()
		if app.stopTimeout.IsZero() {
			app.stopTimeout = now.Add(app.config.ConfigPb.GetTimer().GetStopTimeout().AsDuration())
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

func (app *AppInstance) RunOnce(tickTimer *time.Ticker) error {
	return app.internalRunOnce(tickTimer)
}

func (app *AppInstance) Run(arguments []string) error {
	if !app.IsInited() {
		if err := app.Init(arguments); err != nil {
			app.GetDefaultLogger().LogError("App init failed", "err", err)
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

func (app *AppInstance) closeAllModules(forceTimeout bool) bool {
	// 设置停止标志
	allClosed := true

	// all modules stop
	for _, m := range slices.Backward(app.modules) {
		if !m.IsActived() {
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

func (app *AppInstance) cleanup() error {
	// all modules cleanup
	for _, m := range slices.Backward(app.modules) {
		if m.IsEnabled() {
			m.Cleanup()
			m.Disable()
		}
	}

	app.closeTransport()
	signal.Stop(app.signalChan)
	if app.workerPool != nil {
		app.workerPool.Release()
	}

	// close tick timer
	if app.tickTimer != nil {
		app.tickTimer.Stop()
	}

	// cleanup pidfile
	err := app.cleanupPidFile()

	app.SetFlag(libatapp_types.AppFlagRunning, false)
	app.SetFlag(libatapp_types.AppFlagInitialized, false)
	app.logger.close()

	// TODO: finally callback
	return err
}

func (app *AppInstance) RunCommand(arguments []string) error {
	// 分发命令处理逻辑
	if len(arguments) == 0 {
		return connectors.Code(-1801)
	}
	command := arguments[0]
	args := arguments[1:]

	return app.commandManager.ExecuteCommand(app, command, args)
}

func (app *AppInstance) sendLastCommand() error {
	if len(app.lastCommand) == 0 {
		app.GetDefaultLogger().LogError("No command to send")
		return fmt.Errorf("no command to send")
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

	app.stopAppHandle()
	return nil
}

func (app *AppInstance) Reload() error {
	app.GetDefaultLogger().LogWarn("======================== App Reloading ========================")
	// 重新加载配置
	if err := app.LoadConfig(app.config.ConfigFile, "atapp", "ATAPP", nil); err != nil {
		return fmt.Errorf("reload config failed: %w", err)
	}

	if err := app.transport.bus.Reload(app.config.ConfigPb); err != nil {
		return err
	}
	app.transport.loop.SetBufferLimits(app.config.ConfigPb.GetBus().GetSendBufferNumber(), app.config.ConfigPb.GetBus().GetSendBufferSize())
	// 重新加载所有模块
	for _, m := range app.modules {
		if err := m.Reload(); err != nil {
			return fmt.Errorf("module reload failed: %w", err)
		}
	}

	atomic.AddUint64(&app.stats.moduleReloadCount, 1)
	return nil
}

// Getter methods
func (app *AppInstance) GetId() uint64           { return app.runtimeConfig().id }
func (app *AppInstance) GetTypeId() uint64       { return app.runtimeConfig().pb.GetTypeId() }
func (app *AppInstance) GetTypeName() string     { return app.runtimeConfig().pb.GetTypeName() }
func (app *AppInstance) GetAppName() string      { return app.runtimeConfig().name }
func (app *AppInstance) GetAppIdentity() string  { return app.runtimeConfig().pb.GetIdentity() }
func (app *AppInstance) GetHashCode() string     { return app.runtimeConfig().hash }
func (app *AppInstance) GetAppVersion() string   { return app.config.AppVersion }
func (app *AppInstance) GetBuildVersion() string { return app.config.BuildVersion }
func (app *AppInstance) GetConfig() *AppConfig   { return &app.config }
func (app *AppInstance) GetConfigFile() string   { return app.config.ConfigFile }

func (app *AppInstance) GetSysNow() time.Time {
	// TODO: 使用逻辑时间戳 Timestamp
	return time.Now()
}

func (app *AppInstance) LoadOriginConfigData(configFile string) (err error) {
	if configFile == "" {
		return
	}

	app.GetDefaultLogger().LogInfo("Loading config from", "configFile", configFile)
	var yamlData map[string]interface{}
	yamlData, err = loadConfigFiles(configFile)
	if err != nil {
		app.GetDefaultLogger().LogError("Load config failed", "error", err)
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
			logger.LogError("Load config from environment failed", "error", err,
				"env prefix", loadEnvironemntPrefix, "message_type", target.ProtoReflect().Descriptor().FullName())
		}
	}

	if originData != nil {
		err = LoadConfigFromOriginData(originData, configurePrefixPath, target, logger,
			loadOptions, existedKeys, existedSetPrefix)
		if err != nil {
			logger.LogError("Load config by path failed", "error", err, "path", configurePrefixPath,
				"message_type", target.ProtoReflect().Descriptor().FullName())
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
			ReorderListIndexByField: "index",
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

// 配置管理
func (app *AppInstance) LoadConfig(configFile string, configurePrefixPath string,
	loadEnvironemntPrefix string, existedKeys *ConfigExistedIndex,
) (err error) {
	app.loadMu.Lock()
	defer app.loadMu.Unlock()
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
		app.GetDefaultLogger().LogError("Load config failed", "error", err)
		return
	}
	previous := app.config.ConfigPb
	idStr := app.config.IdCmd
	if idStr == "" {
		idStr = configPb.GetId()
	}
	id := ConvertAppIdByString(idStr, configPb.GetIdMask())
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
	h1, h2 := etcdcli.MurmurHash3X64_128([]byte(name), etcdcli.HashSeed)
	hash := fmt.Sprintf("%016X%016X", h1, h2)
	// 日志配置单独处理
	configLog := &atframe_protocol.AtappLog{}
	var logLoadEnvironemntPrefix string
	if loadEnvironemntPrefix != "" {
		logLoadEnvironemntPrefix = loadEnvironemntPrefix + "_LOG"
	}
	var logConfigurePrefixPath string
	if configurePrefixPath == "" {
		logConfigurePrefixPath = "log"
	} else {
		logConfigurePrefixPath = configurePrefixPath + ".log"
	}
	err = app.LoadLogConfigByPath(configLog, logConfigurePrefixPath, logLoadEnvironemntPrefix, existedKeys, "log.")
	if err != nil {
		app.GetDefaultLogger().LogError("Load log config failed", "error", err)
	} else {
		app.config.ConfigLog = configLog
		app.config.AppName = name
		app.config.HashCode = hash
		app.config.ConfigPb = configPb
		labels := configPb.GetBus().GetInheritedLabels()
		slices.Sort(labels)
		var inheritedHash uint64
		for _, label := range labels {
			a, b := etcdcli.MurmurHash3X64_128([]byte(label), etcdcli.HashSeed)
			inheritedHash ^= (a ^ b) + 0x9e3779b97f4a7c15 + (inheritedHash << 6) + (inheritedHash >> 2)
		}
		app.liveConfig.Store(&runtimeConfig{pb: configPb, id: id, name: name, hash: hash, host: host, inheritedLabelsHash: inheritedHash})
	}

	return
}

// 消息相关
// 事件相关
func (app *AppInstance) SetEventHandler(eventType string, handler EventHandler) {
	app.eventMutex.Lock()
	defer app.eventMutex.Unlock()
	app.eventHandlers[eventType] = handler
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
	if len(log.loggers) > index {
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

	if app.flagSet.Lookup("config").Value.String() != "" {
		app.GetDefaultLogger().LogInfo("Found Config")
		app.config.ConfigFile = ExpandExpression(app.flagSet.Lookup("config").Value.String())
	} else {
		app.GetDefaultLogger().LogInfo("Not Found Config")
	}

	if app.flagSet.Lookup("version").Value.String() == "true" {
		app.mode = libatapp_types.AppModeInfo
		println(app.GetBuildVersion())
		return nil
	}

	if app.flagSet.Lookup("help").Value.String() == "true" {
		app.mode = libatapp_types.AppModeHelp
		return nil
	}

	if app.flagSet.Lookup("pid").Value.String() != "" {
		app.config.PidFile = ExpandExpression(app.flagSet.Lookup("pid").Value.String())
	}

	if app.flagSet.Lookup("startup-log").Value.String() != "" {
		app.config.StartupLog = strings.Split(ExpandExpression(app.flagSet.Lookup("startup-log").Value.String()), ",")
	}

	if app.flagSet.Lookup("crash-output-file").Value.String() != "" {
		app.config.CrashOutputFile = ExpandExpression(app.flagSet.Lookup("crash-output-file").Value.String())
	}

	if app.flagSet.Lookup("id").Value.String() != "" {
		app.config.IdCmd = ExpandExpression(app.flagSet.Lookup("id").Value.String())
	}

	// 检查位置参数以确定命令
	args := app.flagSet.Args()
	app.upgradeMode.Store(app.flagSet.Lookup("upgrade").Value.String() == "true")
	if len(args) > 0 {
		switch args[0] {
		case "start":
			app.mode = libatapp_types.AppModeStart
		case "stop":
			app.mode = libatapp_types.AppModeStop
			app.lastCommand = []string{"stop"}
			if app.IsCurrentUpgradeMode() || slices.Contains(args[1:], "--upgrade") {
				app.lastCommand = append(app.lastCommand, "--upgrade")
			}
		case "reload":
			app.mode = libatapp_types.AppModeReload
			app.lastCommand = []string{"reload"}
			if app.IsCurrentUpgradeMode() || slices.Contains(args[1:], "--upgrade") {
				app.lastCommand = append(app.lastCommand, "--upgrade")
			}
		case "run":
			app.mode = libatapp_types.AppModeCustom
			app.lastCommand = args[1:]
		case "help":
			app.mode = libatapp_types.AppModeHelp
		case "version":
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
		app.GetDefaultLogger().LogInfo("Setting up startup log", "config", app.config.StartupLog)
		handler := log.NewLogHandlerImpl(&app.logFrameInfoCache, "[%P][%L](%k:%n): ")
		for _, path := range app.config.StartupLog {
			switch strings.ToLower(path) {
			case "", "stdout":
				handler.AppendWriter(log.CreateLogHandlerWriter(log.NewlogStdoutWriter()))
			case "stderr":
				handler.AppendWriter(log.CreateLogHandlerWriter(log.NewlogStderrWriter()))
			default:
				out, err := log.NewLogBufferedRotatingWriter(app, path, "", 100*1024*1024, 1, time.Second, 4096)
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
		err := os.MkdirAll(dir, 0o755)
		if err != nil {
			app.GetDefaultLogger().LogError("Create crash output dir failed", "file", app.config.CrashOutputFile, "error", err)
			return err
		}

		if _, err := os.Stat(app.config.CrashOutputFile); err == nil {
			backupFile := fmt.Sprintf("%s.bak", app.config.CrashOutputFile)
			if err := os.Rename(app.config.CrashOutputFile, backupFile); err != nil {
				return err
			}
		}

		f, err := os.OpenFile(app.config.CrashOutputFile, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o666)
		if err != nil {
			app.GetDefaultLogger().LogError("Create crash output file failed", "file", app.config.CrashOutputFile, "error", err)
			return err
		}

		app.GetDefaultLogger().LogInfo("Setting up crash output file", "file", app.config.CrashOutputFile)
		err = errors.Join(debug.SetCrashOutput(f, debug.CrashOptions{}), f.Close())
		if err != nil {
			app.GetDefaultLogger().LogError("Setting up crash output file failed", "file", app.config.CrashOutputFile, "error", err)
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
	if app.SetFlag(libatapp_types.AppFlagInTick, true) {
		return nil
	}

	defer app.SetFlag(libatapp_types.AppFlagInTick, false)

	atomic.AddUint64(&app.stats.tickCount, 1)

	app.processTransport()
	if app.reloadRequested.Swap(false) {
		if err := app.Reload(); err != nil {
			return err
		}
	}

	// 处理模块的tick
	tickContext, cancel := context.WithCancel(app.appContext)
	defer cancel()

	// 调用模块的tick方法
	for _, m := range app.modules {
		if m.IsActived() {
			m.Tick(tickContext)
		}
	}

	return nil
}

// 辅助方法：写入PID文件
func (app *AppInstance) writePidFile() error {
	if app.config.PidFile == "" {
		return nil
	}

	pid := os.Getpid()
	pidData := fmt.Sprintf("%d\n", pid)

	return os.WriteFile(app.config.PidFile, []byte(pidData), 0o644)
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
	if writeErr := os.WriteFile(app.config.StartupErrorFile, []byte(pidData), 0o644); writeErr != nil {
		app.GetDefaultLogger().LogError("Write startup error file failed", "error", writeErr)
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

type CommandManager struct {
	commands map[string]CommandHandler
	mutex    sync.RWMutex
}

func NewCommandManager() *CommandManager {
	return &CommandManager{
		commands: make(map[string]CommandHandler),
	}
}

func (cm *CommandManager) RegisterCommand(name string, handler CommandHandler) {
	cm.mutex.Lock()
	defer cm.mutex.Unlock()
	cm.commands[name] = handler
}

func (cm *CommandManager) ExecuteCommand(app *AppInstance, command string, args []string) error {
	cm.mutex.RLock()
	handler, exists := cm.commands[command]
	if !exists {
		handler, exists = cm.commands["@OnError"]
	}
	cm.mutex.RUnlock()
	if !exists {
		app.GetDefaultLogger().LogError("LogError command executed: %s %v", command, args)
		return nil
	}
	return handler(app, command, args)
}

func (cm *CommandManager) ListCommands() []string {
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()

	commands := make([]string, 0, len(cm.commands))
	for name := range cm.commands {
		commands = append(commands, name)
	}
	return commands
}

// 为 AppInstance 添加命令管理器
func (app *AppInstance) setupCommandManager() {
	// 这里可以添加一个 commandManager 字段到 AppInstance 结构体中
	// 为了简化，这里返回一个新的实例
	cm := NewCommandManager()

	// 注册默认命令（使用包装函数来匹配 CommandHandler 签名）
	cm.RegisterCommand("start", func(app *AppInstance, _command string, args []string) error {
		return app.handleStartCommand(args)
	})
	cm.RegisterCommand("stop", func(app *AppInstance, _command string, args []string) error {
		return app.handleStopCommand(args)
	})
	cm.RegisterCommand("reload", func(app *AppInstance, _command string, args []string) error {
		return app.handleReloadCommand(args)
	})
	for _, name := range []string{"enable-discovery", "disable-discovery", "list-discovery"} {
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
	cm.RegisterCommand("@OnError", func(app *AppInstance, command string, args []string) error {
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
	err := app.Reload()
	if err != nil {
		app.GetDefaultLogger().LogError("App reload failed", slog.Any("error", err))
		return err
	}

	err = app.setupLog()
	if err != nil {
		app.GetDefaultLogger().LogError("App reload and log setup failed", slog.Any("error", err))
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

// 辅助方法：写入PID文件
func (app *AppInstance) PushAction(callback func(action *AppActionData) error, message_data []byte, private_data interface{}) error {
	sender := app.MakeAction(callback, message_data, private_data)
	if err := app.workerPool.Invoke(sender); err != nil {
		app.GetDefaultLogger().LogError("failed to invoke action", "err", err)
		return err
	}

	return nil
}

func (app *AppInstance) processAction(sender *AppActionSender) {
	err := sender.Callback(&sender.Data)
	if err != nil {
		app.GetDefaultLogger().LogError("Action callback error", slog.Any("err", err))
	}

	sender.Reset()
	globalAppActionSenderPool.Put(sender)
}
