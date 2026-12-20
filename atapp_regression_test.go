package libatapp

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/atframework/libatapp-go/protocol/atframe"
	libatapp_types "github.com/atframework/libatapp-go/types"
	"github.com/stretchr/testify/require"
)

type lifecycleRegressionModule struct {
	AppModuleBase
	name             string
	events           *[]string
	initErr          error
	setup            func(context.Context) error
	tick             func() bool
	prereloadCalls   int
	setupLogCalls    int
	failedStopCalls  int
	failedCleanCalls int
	stopCalls        int
}

func newLifecycleRegressionModule(app AppImpl, name string, events ...*[]string) *lifecycleRegressionModule {
	m := &lifecycleRegressionModule{AppModuleBase: CreateAppModuleBase(app), name: name}
	if len(events) > 0 {
		m.events = events[0]
	}
	return m
}

func (m *lifecycleRegressionModule) record(event string) {
	if m.events != nil {
		*m.events = append(*m.events, event+":"+m.name)
	}
}
func (m *lifecycleRegressionModule) Name() string { return m.name }
func (m *lifecycleRegressionModule) Setup(ctx context.Context) error {
	if m.setup != nil {
		return m.setup(ctx)
	}
	return nil
}
func (m *lifecycleRegressionModule) SetupLog(context.Context) error {
	m.setupLogCalls++
	return nil
}
func (m *lifecycleRegressionModule) Prereload(context.Context) error {
	m.prereloadCalls++
	return nil
}
func (m *lifecycleRegressionModule) Init(context.Context) error { return m.initErr }
func (m *lifecycleRegressionModule) Stop() (bool, error) {
	m.stopCalls++
	m.record("stop")
	return true, nil
}
func (m *lifecycleRegressionModule) Cleanup()  { m.record("cleanup") }
func (m *lifecycleRegressionModule) OnUnbind() { m.record("unbind") }
func (m *lifecycleRegressionModule) Tick(context.Context) bool {
	if m.tick != nil {
		return m.tick()
	}
	return false
}
func (m *lifecycleRegressionModule) InitFailedStop() (bool, error) {
	m.failedStopCalls++
	m.record("failed-stop")
	return true, nil
}
func (m *lifecycleRegressionModule) InitFailedTimeout() { m.record("failed-timeout") }
func (m *lifecycleRegressionModule) InitFailedCleanup() {
	m.failedCleanCalls++
	m.record("failed-cleanup")
}

func writeLifecycleRegressionConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "app.yaml")
	if body == "" {
		body = "atapp:\n  id: '42'\n  name: lifecycle\n  timer: {tick_interval: 1ms, tick_round_timeout: 20ms, stop_interval: 1ms, stop_timeout: 30ms}\n"
	}
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	return path
}

func stopLifecycleRegressionApp(t *testing.T, app *AppInstance) {
	t.Helper()
	if !app.IsInited() {
		return
	}
	require.NoError(t, app.Stop())
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	deadline := time.Now().Add(2 * time.Second)
	for app.IsInited() && time.Now().Before(deadline) {
		require.NoError(t, app.RunOnce(ticker))
	}
	require.False(t, app.IsInited(), "application did not finish cleanup")
}

func TestAppLifecycleEmptyCommandReturnsError(t *testing.T) {
	app := NewAppInstance()
	require.ErrorIs(t, app.Init(nil), libatapp_types.EN_ATAPP_ERR_COMMAND_IS_NULL)
	require.False(t, app.IsInited())
}

func TestAppLifecycleMetadataSurvivesReloadUnlessExplicitlyConfigured(t *testing.T) {
	app := NewAppInstance()
	path := writeLifecycleRegressionConfig(t, "")
	require.NoError(t, app.LoadConfig(path, "atapp", "", nil))
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Labels["generation"] = "runtime" })
	app.UpdateArea(func(a *pb.AtappArea) { a.Region = "east" })
	require.NoError(t, app.LoadConfig(path, "atapp", "", nil))
	require.Equal(t, "runtime", testLabel(app.GetMetadata().GetLabels(), "generation"))
	require.Equal(t, "east", app.GetArea().GetRegion())

	require.NoError(t, os.WriteFile(path, []byte("atapp:\n  id: '42'\n  name: lifecycle\n  metadata: {labels: {generation: configured}}\n"), 0o600))
	require.NoError(t, app.LoadConfig(path, "atapp", "", nil))
	require.Equal(t, "configured", testLabel(app.GetMetadata().GetLabels(), "generation"))
	require.Equal(t, "east", app.GetArea().GetRegion())
	require.NoError(t, os.WriteFile(path, []byte("atapp:\n  area: {region: west}\n"), 0o600))
	require.NoError(t, app.LoadConfig(path, "atapp", "", nil))
	require.Equal(t, "west", app.GetArea().GetRegion())
	require.Equal(t, "configured", testLabel(app.GetMetadata().GetLabels(), "generation"))
}

func TestAppLifecycleInitReloadDisableAndBusyTick(t *testing.T) {
	app := NewAppInstance()
	path := writeLifecycleRegressionConfig(t, "")
	m := newLifecycleRegressionModule(app, "probe")
	m.setup = func(context.Context) error {
		_, _, active := app.transport.bus.Info()
		require.False(t, active, "atbus started before module Setup")
		app.config.ConfigPb.Id = "43"
		app.config.ConfigPb.Name = "setup-name"
		app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = "setup-7" })
		app.config.ConfigPb.Area = &pb.AtappArea{Region: "east"}
		return nil
	}
	ticks := 0
	m.tick = func() bool {
		ticks++
		return ticks < 3
	}
	require.NoError(t, AtappAddModule(app, m))
	args := []string{"--config", path, "start"}
	require.NoError(t, app.Init(args))
	require.Equal(t, uint64(43), app.GetId())
	require.Equal(t, "setup-name", app.GetAppName())
	require.Equal(t, int32(7), app.GetRuntimeStatefulPodIndex())
	require.Equal(t, "east", app.GetArea().GetRegion())
	require.ErrorIs(t, app.Init(args), libatapp_types.EN_ATAPP_ERR_ALREADY_INITED)
	require.Equal(t, 1, m.prereloadCalls)
	require.Equal(t, 1, m.setupLogCalls)

	require.NoError(t, app.tick())
	require.Equal(t, 3, ticks, "busy work was not drained in one round")
	m.Disable()
	require.NoError(t, app.tick())
	require.Equal(t, 3, ticks, "disabled module continued ticking")

	m.Enable()
	m.Active()
	require.NoError(t, app.Reload())
	require.Equal(t, uint64(43), app.GetId())
	require.Equal(t, "setup-name", app.GetAppName())
	require.Equal(t, "setup-7", app.GetMetadata().GetName())
	require.Equal(t, "east", app.GetArea().GetRegion())
	require.Equal(t, 2, m.prereloadCalls)
	require.Equal(t, 2, m.setupLogCalls)
	stopLifecycleRegressionApp(t, app)
}

func TestAppLifecycleInitFailureUsesSpecialRollback(t *testing.T) {
	app := NewAppInstance()
	var events []string
	first := newLifecycleRegressionModule(app, "first", &events)
	failed := newLifecycleRegressionModule(app, "failed", &events)
	failed.initErr = errors.New("injected init failure")
	later := newLifecycleRegressionModule(app, "later", &events)
	for _, m := range []*lifecycleRegressionModule{first, failed, later} {
		require.NoError(t, AtappAddModule(app, m))
	}
	require.ErrorIs(t, app.Init([]string{"--config", writeLifecycleRegressionConfig(t, ""), "start"}), failed.initErr)
	require.Equal(t, 1, failed.failedStopCalls)
	require.Equal(t, 1, failed.failedCleanCalls)
	require.Contains(t, events, "stop:first")
	require.Contains(t, events, "failed-stop:failed")
	require.Contains(t, events, "failed-cleanup:failed")
	require.NotContains(t, events, "stop:failed")
	require.NotContains(t, events, "cleanup:failed")
	require.NotContains(t, events, "cleanup:later")
}

func TestTickDispatchesModuleMessagesBeforeTimers(t *testing.T) {
	app := NewAppInstance()
	m := newLifecycleRegressionModule(app, "probe")
	require.NoError(t, AtappAddModule(app, m))
	require.NoError(t, app.Init([]string{"--config", writeLifecycleRegressionConfig(t, ""), "start"}))
	defer stopLifecycleRegressionApp(t, app)
	var events []string
	m.tick = func() bool {
		if len(events) == 0 {
			events = append(events, "module")
			require.NoError(t, app.SendMessageToNode(app.selfNode(), &Message{Data: []byte("tick")}))
		}
		return false
	}
	app.SetEvtOnForwardRequest(func(_ *AppInstance, _ AppMessageSender, _ Message) int32 {
		events = append(events, "message")
		return 0
	})
	app.AddCustomTimer(0, func() { events = append(events, "timer") })
	count, err := app.RunNoblock(1)
	require.NoError(t, err)
	require.Equal(t, []string{"module", "message", "timer"}, events)
	require.GreaterOrEqual(t, count, 2)
}

func TestAppLifecycleCallbackAndStopOrdering(t *testing.T) {
	app := NewAppInstance()
	var events []string
	first := newLifecycleRegressionModule(app, "first", &events)
	second := newLifecycleRegressionModule(app, "second", &events)
	require.NoError(t, AtappAddModule(app, first))
	require.NoError(t, AtappAddModule(app, second))
	app.SetEvtOnAllModuleInited(func(AppImpl, *AppActionSender) int {
		events = append(events, "inited")
		return 0
	})
	app.SetEvtOnAllModuleCleaned(func(AppImpl, *AppActionSender) int {
		events = append(events, "cleaned")
		return 0
	})
	removed := app.AddEvtOnFinally(func(AppImpl, *AppActionSender) int {
		events = append(events, "removed-finally")
		return 0
	})
	app.RemoveEvtOnFinally(removed)
	app.AddEvtOnFinally(func(AppImpl, *AppActionSender) int {
		events = append(events, "finally")
		return 0
	})
	app.GetCommandManager().RegisterCommandWithResponse("echo", func(_ *AppInstance, _ string, args []string) ([]string, error) {
		return args, nil
	})
	require.NoError(t, app.Init([]string{"--config", writeLifecycleRegressionConfig(t, ""), "start"}))
	response, code := app.discoveryCommand([]string{"echo", "payload"})
	require.Zero(t, code)
	require.Equal(t, []string{"payload"}, response)
	stopLifecycleRegressionApp(t, app)
	require.Equal(t, []string{"inited", "stop:first", "stop:second", "cleanup:second", "cleanup:first", "cleaned", "unbind:first", "unbind:second", "finally"}, events)
}

func BenchmarkIdleCustomTimers(b *testing.B) {
	for _, count := range []int{1, 1000, 10000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			app := NewAppInstance()
			defer app.stopCustomTimers()
			now := time.Now()
			for i := range count {
				if app.AddCustomTimerAt(now.Add(time.Hour+time.Duration(i)), func() {}) == 0 {
					b.Fatal("timer registration failed")
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				app.processCustomTimers(now)
				app.GetNextCustomTimerTickTime()
			}
		})
	}
}

func TestCustomTimerOrderAndReentry(t *testing.T) {
	app := NewAppInstance()
	defer app.stopCustomTimers()
	now := time.Now().Add(time.Hour)
	var fired []int
	later := app.AddCustomTimerAt(now.Add(time.Minute), func() { fired = append(fired, 4) })
	app.AddCustomTimerAt(now, func() {
		fired = append(fired, 1)
		app.RemoveCustomTimer(later)
		app.AddCustomTimerAt(now, func() { fired = append(fired, 3) })
	})
	cancelled := app.AddCustomTimerAt(now.Add(-time.Minute), func() { t.Error("cancelled timer fired") })
	app.AddCustomTimerAt(now, func() { fired = append(fired, 2) })
	app.RemoveCustomTimer(cancelled)
	require.Equal(t, now, app.GetNextCustomTimerTickTime())
	require.Zero(t, app.processCustomTimers(now.Add(-time.Nanosecond)))
	require.Equal(t, 2, app.processCustomTimers(now))
	require.Equal(t, []int{1, 2}, fired)
	require.Equal(t, 1, app.processCustomTimers(now))
	require.Equal(t, []int{1, 2, 3}, fired)
	require.True(t, app.GetNextCustomTimerTickTime().IsZero())
}

func TestAppLifecycleSuspendStopAndCustomTimers(t *testing.T) {
	app := NewAppInstance()
	m := newLifecycleRegressionModule(app, "probe")
	require.NoError(t, AtappAddModule(app, m))
	require.NoError(t, app.Init([]string{"--config", writeLifecycleRegressionConfig(t, ""), "start"}))

	var fired []int
	first := app.AddCustomTimerAt(time.Now(), func() { fired = append(fired, 1) })
	second := app.AddCustomTimerAt(time.Now(), func() { fired = append(fired, 2) })
	cancelled := app.AddCustomTimerAt(time.Now(), func() { fired = append(fired, 3) })
	require.NotZero(t, first)
	require.NotZero(t, second)
	app.RemoveCustomTimer(cancelled)
	require.Equal(t, 2, app.processCustomTimers(time.Now()))
	require.Equal(t, []int{1, 2}, fired)

	called := false
	app.AddCustomTimer(time.Millisecond, func() { called = true })
	deadline := time.Now().Add(time.Second)
	for !called && time.Now().Before(deadline) {
		require.NoError(t, app.RunOnce(nil), "custom timer did not wake the event loop")
	}
	require.True(t, called)

	m.SuspendStop(time.Hour, func() bool { return true })
	require.NoError(t, app.Stop())
	require.False(t, app.closeAllModules(false), "suspend condition was ignored")
	require.Zero(t, m.stopCalls)
	m.SuspendStop(0, func() bool { return true })
	app.closeAllModules(false)
	require.Equal(t, 1, m.stopCalls, "expired suspend condition blocked the target module")
	if app.IsInited() {
		require.NoError(t, app.cleanup())
	}
}
