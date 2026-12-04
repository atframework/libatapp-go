package libatapp

import (
	"strings"

	log "github.com/atframework/atframe-utils-go/log"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

// LogSinkMakerFunc constructs a LogWriter for a configured log sink backend.
type LogSinkMakerFunc func(app *AppInstance, categoryIndex int32, logCfg *pb.AtappLog, catCfg *pb.AtappLogCategory, sinkCfg *pb.AtappLogSink) (log.LogWriter, error)

const (
	LogSinkNameFile   = "file"
	LogSinkNameStdout = "stdout"
	LogSinkNameStderr = "stderr"
	LogSinkNameSyslog = "syslog"
)

func GetFileSinkName() string   { return LogSinkNameFile }
func GetStdoutSinkName() string { return LogSinkNameStdout }
func GetStderrSinkName() string { return LogSinkNameStderr }
func GetSyslogSinkName() string { return LogSinkNameSyslog }

func defaultFileSinkMaker(app *AppInstance, _ int32, _ *pb.AtappLog, _ *pb.AtappLogCategory, sinkCfg *pb.AtappLogSink) (log.LogWriter, error) {
	backend := sinkCfg.GetLogBackendFile()
	pattern := backend.GetFile()
	if pattern == "" {
		pattern = "server.%N.log"
	}
	maxSize := backend.GetRotate().GetSize()
	if maxSize == 0 {
		maxSize = 262144 // 256KB default matching C++ log_sink_maker
	}
	rotateNum := backend.GetRotate().GetNumber()
	if rotateNum == 0 {
		rotateNum = 10
	}
	flushInterval := backend.GetFlushInterval().AsDuration()
	return log.NewLogBufferedRotatingWriter(
		app,
		pattern,
		backend.GetWritingAlias(),
		maxSize,
		rotateNum,
		flushInterval,
		65536,
	)
}

func defaultStdoutSinkMaker(*AppInstance, int32, *pb.AtappLog, *pb.AtappLogCategory, *pb.AtappLogSink) (log.LogWriter, error) {
	return log.NewlogStdoutWriter(), nil
}

func defaultStderrSinkMaker(*AppInstance, int32, *pb.AtappLog, *pb.AtappLogCategory, *pb.AtappLogSink) (log.LogWriter, error) {
	return log.NewlogStderrWriter(), nil
}

func makeBuiltinSyslogSink(_ *AppInstance, _ int32, _ *pb.AtappLog, _ *pb.AtappLogCategory, sinkCfg *pb.AtappLogSink) (log.LogWriter, error) {
	for _, option := range sinkCfgOptions(sinkCfg) {
		if strings.EqualFold(option, "perror") {
			return log.NewlogStderrWriter(), nil
		}
	}
	return log.NewlogStdoutWriter(), nil
}

func sinkCfgOptions(sinkCfg *pb.AtappLogSink) []string {
	if sinkCfg == nil {
		return nil
	}
	return sinkCfg.GetLogBackendSyslog().GetOptions()
}

// AddLogSinkMaker registers a custom log sink backend factory if name is not yet registered.
func (app *AppInstance) AddLogSinkMaker(name string, fn LogSinkMakerFunc) bool {
	if name == "" || fn == nil {
		return false
	}
	key := strings.ToLower(name)
	app.logSinkMu.Lock()
	defer app.logSinkMu.Unlock()
	if app.logSinkMakers == nil {
		app.initDefaultLogSinkMakersLocked()
	}
	if _, exists := app.logSinkMakers[key]; exists {
		return false
	}
	app.logSinkMakers[key] = fn
	return true
}

func (app *AppInstance) initDefaultLogSinkMakersLocked() {
	app.logSinkMakers = map[string]LogSinkMakerFunc{
		LogSinkNameFile:   defaultFileSinkMaker,
		LogSinkNameStdout: defaultStdoutSinkMaker,
		LogSinkNameStderr: defaultStderrSinkMaker,
		LogSinkNameSyslog: makeBuiltinSyslogSink,
	}
}

func (app *AppInstance) getLogSinkMaker(name string) LogSinkMakerFunc {
	app.logSinkMu.RLock()
	if app.logSinkMakers != nil {
		fn := app.logSinkMakers[strings.ToLower(name)]
		app.logSinkMu.RUnlock()
		return fn
	}
	app.logSinkMu.RUnlock()

	app.logSinkMu.Lock()
	defer app.logSinkMu.Unlock()
	if app.logSinkMakers == nil {
		app.initDefaultLogSinkMakersLocked()
	}
	return app.logSinkMakers[strings.ToLower(name)]
}
