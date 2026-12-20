package libatapp

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	log "github.com/atframework/atframe-utils-go/log"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	libatapp_types "github.com/atframework/libatapp-go/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
)

type initTimeoutProbeModule struct {
	AppModuleBase
	overrideTimeout time.Duration
	sleepInInit     time.Duration
}

func (m *initTimeoutProbeModule) Name() string { return "init_timeout_probe" }
func (m *initTimeoutProbeModule) Setup(_ context.Context) error {
	if m.overrideTimeout > 0 {
		m.GetApp().GetConfig().ConfigPb.MutableTimer().InitializeTimeout = durationpb.New(m.overrideTimeout)
	}
	return nil
}
func (m *initTimeoutProbeModule) Init(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(m.sleepInInit):
		return nil
	}
}

type initFailedLifecycleProbe struct {
	AppModuleBase
	name              string
	failInit          bool
	asyncStopPending  int32
	neverFinishStop   bool
	order             *[]string
	initFailedStopped atomic.Int32
	initFailedTimeout atomic.Int32
	initFailedCleaned atomic.Int32
}

func (m *initFailedLifecycleProbe) Name() string { return m.name }
func (m *initFailedLifecycleProbe) Init(_ context.Context) error {
	*m.order = append(*m.order, m.name+":init")
	if m.failInit {
		return errors.New("boom-init")
	}
	return nil
}
func (m *initFailedLifecycleProbe) Stop() (bool, error) {
	*m.order = append(*m.order, m.name+":stop")
	return true, nil
}
func (m *initFailedLifecycleProbe) Cleanup() {
	*m.order = append(*m.order, m.name+":cleanup")
}
func (m *initFailedLifecycleProbe) InitFailedStop() (bool, error) {
	c := m.initFailedStopped.Add(1)
	*m.order = append(*m.order, fmt.Sprintf("%s:init_failed_stop#%d", m.name, c))
	if m.neverFinishStop {
		return false, nil
	}
	return c > m.asyncStopPending, nil
}
func (m *initFailedLifecycleProbe) InitFailedTimeout() {
	m.initFailedTimeout.Add(1)
	*m.order = append(*m.order, m.name+":init_failed_timeout")
}
func (m *initFailedLifecycleProbe) InitFailedCleanup() {
	m.initFailedCleaned.Add(1)
	*m.order = append(*m.order, m.name+":init_failed_cleanup")
}

func writeMinimalAppConfig(t *testing.T, dir, extraYAML string) string {
	t.Helper()
	path := filepath.Join(dir, "app.yaml")
	content := fmt.Sprintf("atapp:\n  id: '0x01020304'\n  id_mask: '8.8.8.8'\n  name: setup-node\n  timer:\n    tick_interval: 8ms\n    stop_timeout: 120ms\n    stop_interval: 15ms\n  bus:\n    listen: ['ipv4://%s']\n%s", freeLoopback(t), extraYAML)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func TestSetupInitTimeoutReturnsOperationTimeout(t *testing.T) {
	dir := t.TempDir()
	cfgPath := writeMinimalAppConfig(t, dir, "")
	errFile := filepath.Join(dir, "startup.err")

	app := CreateAppInstance()
	probe := &initTimeoutProbeModule{
		AppModuleBase:   CreateAppModuleBase(app),
		overrideTimeout: 35 * time.Millisecond,
		sleepInInit:     2 * time.Second,
	}
	require.NoError(t, AtappAddModule(app, probe))

	err := app.Init([]string{"--config", cfgPath, "--startup-error-file", errFile, "start"})
	require.ErrorIs(t, err, libatapp_types.EN_ATAPP_ERR_OPERATION_TIMEOUT)
	require.True(t, app.CheckFlag(libatapp_types.AppFlagTimeout))

	raw, readErr := os.ReadFile(errFile)
	require.NoError(t, readErr)
	require.NotEmpty(t, raw)
}

func TestSetupInitFailedHooksAsyncAndTimeout(t *testing.T) {
	t.Run("async_done", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := writeMinimalAppConfig(t, dir, "")
		app := CreateAppInstance()

		var order []string
		m1 := &initFailedLifecycleProbe{AppModuleBase: CreateAppModuleBase(app), name: "m1", order: &order}
		m2 := &initFailedLifecycleProbe{AppModuleBase: CreateAppModuleBase(app), name: "m2", failInit: true, asyncStopPending: 1, order: &order}
		m3 := &initFailedLifecycleProbe{AppModuleBase: CreateAppModuleBase(app), name: "m3", order: &order}
		require.NoError(t, AtappAddModule(app, m1))
		require.NoError(t, AtappAddModule(app, m2))
		require.NoError(t, AtappAddModule(app, m3))

		err := app.Init([]string{"--config", cfgPath, "start"})
		require.Error(t, err)
		require.GreaterOrEqual(t, m2.initFailedStopped.Load(), int32(2))
		require.Zero(t, m2.initFailedTimeout.Load())
		require.Equal(t, int32(1), m2.initFailedCleaned.Load())
		require.NotContains(t, order, "m3:init")
		require.Contains(t, order, "m1:stop")
		require.Contains(t, order, "m2:init_failed_cleanup")
		require.Contains(t, order, "m1:cleanup")
	})

	t.Run("timeout_triggers_init_failed_timeout", func(t *testing.T) {
		dir := t.TempDir()
		cfgPath := writeMinimalAppConfig(t, dir, "")
		app := CreateAppInstance()
		probeTimeout := &initTimeoutProbeModule{
			AppModuleBase:   CreateAppModuleBase(app),
			overrideTimeout: 40 * time.Millisecond,
			sleepInInit:     0,
		}
		var order []string
		mFail := &initFailedLifecycleProbe{
			AppModuleBase:   CreateAppModuleBase(app),
			name:            "mfail",
			failInit:        true,
			neverFinishStop: true,
			order:           &order,
		}
		require.NoError(t, AtappAddModule(app, probeTimeout))
		require.NoError(t, AtappAddModule(app, mFail))

		err := app.Init([]string{"--config", cfgPath, "start"})
		require.Error(t, err)
		require.Equal(t, int32(1), mFail.initFailedTimeout.Load())
		require.Equal(t, int32(1), mFail.initFailedCleaned.Load())
	})
}

type suspendStopModule struct {
	AppModuleBase
	allowStop     atomic.Bool
	ctxErrAtStop  atomic.Value
	stopCallCount atomic.Int32
}

func (m *suspendStopModule) Name() string               { return "suspend_stop_probe" }
func (m *suspendStopModule) Init(context.Context) error { return nil }
func (m *suspendStopModule) Stop() (bool, error) {
	m.stopCallCount.Add(1)
	if err := m.GetApp().GetAppContext().Err(); err != nil {
		m.ctxErrAtStop.Store(err)
	}
	return m.allowStop.Load(), nil
}

func TestSetupCLIFlagsPidErrorReloadSinkAndGracefulStopContext(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TEST_ATAPP_MASK", "8.8.8.8")
	t.Setenv("TEST_ATAPP_ERR_FILE", filepath.Join(dir, "env_startup.err"))

	// 1. PID write failure must return EN_ATAPP_ERR_WRITE_PID_FILE and populate --startup-error-file.
	badPidCfg := writeMinimalAppConfig(t, dir, "")
	appBadPid := CreateAppInstance()
	badPidPath := filepath.Join(dir, "nonexistent_subdir", "app.pid")
	err := appBadPid.Init([]string{
		"-c", badPidCfg,
		"-id-mask", "${TEST_ATAPP_MASK}",
		"-id", "2.3.4.5",
		"--startup-error-file", "${TEST_ATAPP_ERR_FILE}",
		"-p", badPidPath,
		"start",
	})
	require.ErrorIs(t, err, libatapp_types.EN_ATAPP_ERR_WRITE_PID_FILE)
	require.Equal(t, uint64(0x02030405), appBadPid.GetId())
	require.Equal(t, "2.3.4.5", appBadPid.ConvertAppIdToString(appBadPid.GetId()))
	require.Equal(t, uint64(0x09080706), appBadPid.ConvertAppIdByString("9.8.7.6"))

	// 2. Custom log sink maker, area survival across Reload, SIGTERM clearing --upgrade,
	//    WorkerPoolModule Spawn, and appContext staying alive during graceful Stop() until cleanup().
	logCfgYAML := fmt.Sprintf("  log:\n    level: debug\n    category:\n      - name: default\n        index: 0\n        sink:\n          - type: custom_mem\n          - type: file\n            file: '%s'\n          - type: syslog\n            options: [perror]\n", filepath.ToSlash(filepath.Join(dir, "app.%N.log")))
	cfgPath := filepath.Join(dir, "full.yaml")
	baseYAML := fmt.Sprintf("atapp:\n  id: '0x01010101'\n  id_mask: '8.8.8.8'\n  name: full-node\n  timer:\n    tick_interval: 8ms\n    stop_timeout: 2s\n    stop_interval: 10ms\n  worker_pool:\n    worker_number_min: 1\n    worker_number_max: 2\n  bus:\n    listen: ['ipv4://%s']\n%s", freeLoopback(t), logCfgYAML)
	require.NoError(t, os.WriteFile(cfgPath, []byte(baseYAML), 0o600))

	app := CreateAppInstance()
	var customSinkCalled atomic.Int32
	require.True(t, app.AddLogSinkMaker("custom_mem", func(_ *AppInstance, _ int32, _ *pb.AtappLog, _ *pb.AtappLogCategory, _ *pb.AtappLogSink) (log.LogWriter, error) {
		customSinkCalled.Add(1)
		return log.NewlogStdoutWriter(), nil
	}))
	// Duplicate sink maker registration returns false like C++.
	require.False(t, app.AddLogSinkMaker("custom_mem", func(_ *AppInstance, _ int32, _ *pb.AtappLog, _ *pb.AtappLogCategory, _ *pb.AtappLogSink) (log.LogWriter, error) {
		return nil, nil
	}))

	suspender := &suspendStopModule{AppModuleBase: CreateAppModuleBase(app)}
	require.NoError(t, AtappAddModule(app, suspender))

	require.NoError(t, app.Init([]string{"-c", cfgPath, "--upgrade", "start"}))
	require.GreaterOrEqual(t, customSinkCalled.Load(), int32(1))
	require.True(t, app.IsCurrentUpgradeMode())

	// Runtime edits must survive Reload() when absent from YAML.
	app.UpdateArea(func(a *pb.AtappArea) {
		a.Region, a.District, a.ZoneId = "ap-east", "d1", 42
	})
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Labels["tier"] = "canary" })
	require.NoError(t, app.Reload())
	require.Equal(t, uint64(42), app.GetArea().GetZoneId())
	require.Equal(t, "ap-east", app.GetArea().GetRegion())
	require.Equal(t, "canary", testLabel(app.GetMetadata().GetLabels(), "tier"))

	// WorkerPoolModule is mounted and functional through AppInstance.
	wp := app.GetWorkerPoolModule()
	require.NotNil(t, wp)
	jobDone := make(chan struct{})
	require.Equal(t, libatapp_types.EN_ATAPP_ERR_SUCCESS, wp.Spawn(func(WorkerContext) { close(jobDone) }))
	select {
	case <-jobDone:
	case <-time.After(time.Second):
		t.Fatal("worker pool job did not complete")
	}

	// Fork lifecycle parity check.
	if runtime.GOOS == "windows" {
		require.ErrorIs(t, app.PrepareFork(ForkModeExecChild, time.Now().Add(time.Second)), libatapp_types.EN_ATAPP_ERR_FORK_UNSUPPORTED)
		require.ErrorIs(t, app.FinishFork(false), libatapp_types.EN_ATAPP_ERR_FORK_UNSUPPORTED)
		require.False(t, app.IsForkChild())
	} else {
		require.NoError(t, app.PrepareFork(ForkModeExecChild, time.Now().Add(time.Second)))
		require.NoError(t, app.FinishFork(false))
	}

	// Sending SIGTERM clears upgradeMode and initiates graceful Stop(), while keeping appContext alive!
	app.signalChan <- syscall.SIGTERM
	_, err = app.RunNoblock(4)
	require.NoError(t, err)
	require.False(t, app.IsCurrentUpgradeMode())
	require.True(t, app.IsClosing())
	require.NoError(t, app.GetAppContext().Err(), "appContext must stay alive while modules finish graceful Stop()")
	require.Nil(t, suspender.ctxErrAtStop.Load())

	// Allow suspendStopModule to finish stopping; cleanup() then cancels appContext!
	suspender.allowStop.Store(true)
	deadline := time.Now().Add(2 * time.Second)
	for app.IsInited() && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
		require.NoError(t, app.Tick())
	}
	require.False(t, app.IsInited())
	require.ErrorIs(t, app.GetAppContext().Err(), context.Canceled)
}
