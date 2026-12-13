package libatapp

import (
	"context"
	"github.com/stretchr/testify/require"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/atframework/libatapp-go/connectors"
	ec "github.com/atframework/libatbus-go/error_code"
)

type testListener struct {
	connectors.ConnectorLoopback
	addresses []string
}

func (c *testListener) GetSupportProtocols() []string { return []string{"test"} }
func (c *testListener) OnStartListen(addr string) connectors.Code {
	c.addresses = append(c.addresses, addr)
	return connectors.OK
}

func TestAppRoutesLoopbackAndStops(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.yaml")
	if err := os.WriteFile(path, []byte("atapp:\n  id: '42'\n  name: sender\n  bus:\n    listen: ['test://first', 'loopback://self']\n  timer:\n    tick_interval: 2ms\n    stop_interval: 2ms\n"), 0600); err != nil {
		t.Fatal(err)
	}
	a := NewAppInstance()
	listener := &testListener{}
	a.AddConnector(listener)
	if err := a.SendMessageByName("sender", 5, nil); err != connectors.NotInitialized {
		t.Fatal(err)
	}
	if err := a.Init([]string{"--config", path, "--pid", filepath.Join(dir, "app.pid"), "start"}); err != nil {
		t.Fatal(err)
	}
	if err := a.Listen("TEST://second"); err != nil || len(listener.addresses) != 2 || listener.addresses[0] != "test://first" {
		t.Fatal(listener.addresses, err)
	}
	if err := a.Listen("unknown://addr"); err != connectors.Code(ec.EN_ATBUS_ERR_CHANNEL_NOT_SUPPORT) {
		t.Fatal(err)
	}
	if !a.IsInited() {
		t.Fatal("app did not enter running state")
	}
	defer func() {
		if a.IsInited() {
			require.NoError(t, a.Stop())
			for i := 0; i < 20 && a.IsInited(); i++ {
				require.NoError(t, a.RunOnce(a.tickTimer))
			}
		}
	}()
	if err := a.SendMessageByName("missing", 5, nil); err != connectors.NodeNotFound {
		t.Fatal(err)
	}
	var received []Message
	a.SetEventHandler("forward_request", func(_ AppImpl, s *AppActionSender) int {
		received = append(received, s.Data.PrivateData.(connectors.BusEvent).Message)
		if len(received) == 1 {
			if err := a.SendMessage(42, 6, []byte("two")); err != nil {
				t.Error(err)
			}
		}
		return 0
	})
	data := []byte("one")
	if err := a.SendMessageByName("sender", 5, data); err != nil {
		t.Fatal(err)
	}
	data[0] = 'X'
	if len(received) != 0 {
		t.Fatal("synchronous loopback delivery")
	}
	require.NoError(t, a.RunOnce(a.tickTimer))
	require.NoError(t, a.RunOnce(a.tickTimer))
	if len(received) != 2 || string(received[0].Data) != "one" || received[1].Type != 6 || received[0].SourceId != 42 {
		t.Fatal(received)
	}
	require.NoError(t, a.Stop())
	deadline := time.Now().Add(time.Second)
	for a.IsInited() && time.Now().Before(deadline) {
		if err := a.RunOnce(a.tickTimer); err != nil {
			t.Fatal(err)
		}
	}
	if a.IsRunning() || !a.IsClosed() {
		t.Fatal("cleanup did not finish")
	}
}

func TestConcurrentLoopbackDuringReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "concurrent.yaml")
	if err := os.WriteFile(path, []byte("atapp:\n  id: '60'\n  name: loop\n  timer:\n    tick_interval: 1ms\n"), 0600); err != nil {
		t.Fatal(err)
	}
	a := NewAppInstance()
	if err := a.Init([]string{"--config", path, "--pid", filepath.Join(dir, "pid"), "start"}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		require.NoError(t, a.Stop())
		end := time.Now().Add(time.Second)
		for a.IsInited() && time.Now().Before(end) {
			require.NoError(t, a.RunOnce(a.tickTimer))
		}
		if a.IsInited() {
			t.Error("stop timed out")
		}
	}()
	var delivered atomic.Int32
	a.SetEventHandler("forward_request", func(_ AppImpl, s *AppActionSender) int { delivered.Add(1); return 0 })
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 8 {
				if err := a.SendMessageByName("loop", 7, []byte("x")); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	if err := a.Reload(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	end := time.Now().Add(2 * time.Second)
	for delivered.Load() < 256 && time.Now().Before(end) {
		require.NoError(t, a.RunOnce(a.tickTimer))
	}
	if delivered.Load() != 256 {
		t.Fatal(delivered.Load())
	}
}

type slowStopModule struct {
	AppModuleBase
	stops, timeouts, cleanups int
}

func (m *slowStopModule) Name() string               { return "slow-stop" }
func (m *slowStopModule) Init(context.Context) error { return nil }
func (m *slowStopModule) Stop() (bool, error)        { m.stops++; return false, nil }
func (m *slowStopModule) Cleanup()                   { m.cleanups++ }
func (m *slowStopModule) Timeout()                   { m.timeouts++ }

func TestStopDeadlineAndConnectorCleanup(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "stop.yaml")
	if err := os.WriteFile(path, []byte("atapp:\n  id: '55'\n  timer:\n    tick_interval: 2ms\n    stop_interval: 10ms\n    stop_timeout: 70ms\n"), 0600); err != nil {
		t.Fatal(err)
	}
	a := NewAppInstance()
	m := &slowStopModule{AppModuleBase: CreateAppModuleBase(a)}
	if err := AtappAddModule(a, m); err != nil {
		t.Fatal(err)
	}
	if err := a.Init([]string{"--config", path, "--pid", filepath.Join(dir, "pid"), "start"}); err != nil {
		t.Fatal(err)
	}
	require.NoError(t, a.Stop())
	end := time.Now().Add(2 * time.Second)
	for a.IsInited() && time.Now().Before(end) {
		require.NoError(t, a.RunOnce(a.tickTimer))
	}
	if a.IsInited() || m.timeouts != 1 || m.cleanups != 1 || m.stops == 0 || m.stops > 15 {
		t.Fatal(a.IsInited(), m.stops, m.timeouts, m.cleanups)
	}
	a.AddConnector(&testListener{})
	if len(a.transport.protocols) != 0 || len(a.transport.registered) != 0 {
		t.Fatal("stopped app retained connectors")
	}
}
