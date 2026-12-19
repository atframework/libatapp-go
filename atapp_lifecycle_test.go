package libatapp

import (
	"context"
	"errors"
	"fmt"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	"github.com/stretchr/testify/require"
)

type lifecycleProbe struct {
	AppModuleBase
	init func(context.Context) error
}

func (*lifecycleProbe) Name() string                     { return "lifecycle-probe" }
func (p *lifecycleProbe) Init(ctx context.Context) error { return p.init(ctx) }

func TestRepeatedAppLifecycleReleasesResources(t *testing.T) {
	var connections, watches, revokes atomic.Int32
	started := make(chan struct{}, 3)
	stopServer := make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/v3/lease/grant", "/v3/lease/keepalive":
			_, _ = io.WriteString(w, `{"ID":"17","TTL":"30"}`)
		case "/v3/kv/range":
			_, _ = io.WriteString(w, `{"header":{"revision":"1"},"kvs":[]}`)
		case "/v3/watch":
			watches.Add(1)
			defer watches.Add(-1)
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			select {
			case started <- struct{}{}:
			case <-r.Context().Done():
				return
			case <-stopServer:
				return
			}
			select {
			case <-r.Context().Done():
			case <-stopServer:
			}
		case "/v3/kv/lease/revoke":
			revokes.Add(1)
			_, _ = io.WriteString(w, "{}")
		case "/v3/kv/put", "/v3/cluster/member/list":
			_, _ = io.WriteString(w, "{}")
		default:
			http.NotFound(w, r)
		}
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			connections.Add(1)
		case http.StateClosed:
			connections.Add(-1)
		}
	}
	server.Start()
	defer server.Close()
	defer close(stopServer)

	dir := t.TempDir()
	path := filepath.Join(dir, "app.yaml")
	config := fmt.Sprintf("atapp:\n  id: '75'\n  name: lifecycle\n  etcd:\n    enable: true\n    hosts: ['%s']\n    init: {timeout: 3s, tick_interval: 16ms}\n  timer: {tick_interval: 2ms, stop_interval: 2ms, stop_timeout: 2s, initialize_timeout: 5s}\n", server.URL)
	config += fmt.Sprintf("  log:\n    level: info\n    category:\n      - name: default\n        sink:\n          - type: file\n            file: '%s'\n            flush_interval: 1h\n            level: {min: debug, max: fatal}\n", filepath.ToSlash(filepath.Join(dir, "lifecycle.log")))
	require.NoError(t, os.WriteFile(path, []byte(config), 0600))
	injected := errors.New("injected failure after discovery initialization")
	for cycle := range 50 {
		if !t.Run(fmt.Sprintf("cycle-%02d", cycle), func(t *testing.T) {
			app := NewAppInstance()
			t.Cleanup(func() {
				if !app.transport.closed {
					app.stopAppHandle()
					app.closeAllModules(true)
					_ = app.cleanup()
				}
			})
			var cluster *etcdcli.EtcdCluster
			var endpoint *connectors.Endpoint
			var handle *connectors.ConnectionHandle
			logStopped := make(chan struct{})
			probe := &lifecycleProbe{AppModuleBase: CreateAppModuleBase(app)}
			probe.init = func(ctx context.Context) error {
				require.Len(t, app.logger.writers, 1)
				writer := app.logger.writers[0]
				t.Cleanup(writer.Close)
				writerWithWorker, ok := writer.(interface{ AwaitClose() })
				require.True(t, ok)
				go func() {
					writerWithWorker.AwaitClose()
					close(logStopped)
				}()
				for range 3 {
					select {
					case <-started:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				app.discovery.Tick(ctx)
				cluster = app.discovery.GetRawEtcdCtx()
				require.Equal(t, int32(3), watches.Load())
				require.Equal(t, int64(17), cluster.GetLease())
				require.True(t, app.discovery.HasDiscoverySnapshot() && app.discovery.HasTopologySnapshot())
				endpoint = app.MutableEndpoint(app.selfNode())
				handle = endpoint.GetReadyConnectionHandle()
				require.NotNil(t, handle)
				handle.SetUnready()
				require.Equal(t, connectors.OK, endpoint.PushForwardMessage(&Message{Data: []byte("pending")}, time.Now()))
				require.Equal(t, 1, endpoint.GetPendingMessageCount())
				require.False(t, endpoint.GetNextPendingMessageTimeout().IsZero())
				if cycle%2 != 0 {
					return injected
				}
				return nil
			}
			require.NoError(t, AtappAddModule(app, probe))
			err := app.Init([]string{"--config", path, "--pid", filepath.Join(dir, "app.pid"), "start"})
			if cycle%2 != 0 {
				require.ErrorIs(t, err, injected)
			} else {
				require.NoError(t, err)
				require.NoError(t, app.RunOnce(app.tickTimer))
				require.NoError(t, app.Stop())
				deadline := time.Now().Add(3 * time.Second)
				for app.IsInited() && time.Now().Before(deadline) {
					require.NoError(t, app.RunOnce(app.tickTimer))
				}
			}
			require.False(t, app.IsInited())
			require.ErrorIs(t, app.GetAppContext().Err(), context.Canceled)
			require.True(t, app.workerPool.IsClosed())
			require.Zero(t, app.workerPool.Running())
			select {
			case <-logStopped:
			case <-time.After(time.Second):
				t.Fatal("application log worker survived shutdown")
			}
			require.True(t, cluster.IsClosing())
			select {
			case <-cluster.Close(false): // A closed channel means all client workers have joined.
			default:
				t.Fatal("cluster workers still shutting down")
			}
			require.NoError(t, cluster.GetCloseError())
			require.Zero(t, cluster.GetLease())
			require.EqualValues(t, cycle+1, revokes.Load())
			require.False(t, app.discovery.HasDiscoverySnapshot() || app.discovery.HasTopologySnapshot())
			require.Empty(t, app.transport.ids)
			require.Empty(t, app.transport.names)
			require.Empty(t, app.transport.waker.PopDue(time.Now().Add(24*time.Hour)))
			require.True(t, handle.IsClosing())
			require.False(t, endpoint.HasConnectionHandle())
			require.Zero(t, endpoint.GetPendingMessageCount())
			require.Zero(t, endpoint.GetPendingMessageSize())
			select {
			case <-app.tickTimer.C:
				t.Fatal("app ticker still active")
			case <-time.After(10 * time.Millisecond):
			}
			require.Eventually(t, func() bool { return watches.Load() == 0 && connections.Load() == 0 }, time.Second, time.Millisecond, "registry streams or TCP connections survived shutdown")
		}) {
			return
		}
	}
}

func TestInitRollbackDrainsWorkerJobs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "worker.yaml")
	require.NoError(t, os.WriteFile(path, []byte("atapp:\n  id: '77'\n  timer: {stop_interval: 2ms, stop_timeout: 1s}\n"), 0600))
	app := NewAppInstance()
	pool := app.GetWorkerPoolModule()
	injected := errors.New("initialization failed")
	done := make(chan WorkerContext, 1)
	// Hold the worker before its first job until rollback sets the target count to zero.
	pool.AddEventCallbackOnWorkerStarted(func(WorkerContext) {
		deadline := time.Now().Add(2 * time.Second)
		for pool.GetConfigureWorkerExceptCount() != 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	})
	probe := &lifecycleProbe{AppModuleBase: CreateAppModuleBase(app), init: func(context.Context) error {
		require.Equal(t, connectors.OK, pool.Spawn(func(ctx WorkerContext) { done <- ctx }))
		return injected
	}}
	require.NoError(t, AtappAddModule(app, probe))
	require.ErrorIs(t, app.Init([]string{"--config", path, "--pid", filepath.Join(dir, "app.pid"), "start"}), injected)
	require.Zero(t, pool.GetCurrentWorkerCount())
	select {
	case ctx := <-done:
		require.Equal(t, uint32(WorkerTypeMain), ctx.WorkerID)
	default:
		t.Fatal("rollback dropped the worker's pending job")
	}
}

func TestInitRollbackHonorsStopDeadline(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "deadline.yaml")
	require.NoError(t, os.WriteFile(path, []byte("atapp:\n  id: '76'\n  timer: {stop_interval: 5ms, stop_timeout: 30ms}\n"), 0600))
	app := NewAppInstance()
	slow := &slowStopModule{AppModuleBase: CreateAppModuleBase(app)}
	require.NoError(t, AtappAddModule(app, slow))
	injected := errors.New("initialization failed")
	probe := &lifecycleProbe{AppModuleBase: CreateAppModuleBase(app), init: func(context.Context) error { return injected }}
	require.NoError(t, AtappAddModule(app, probe))
	require.ErrorIs(t, app.Init([]string{"--config", path, "--pid", filepath.Join(dir, "app.pid"), "start"}), injected)
	require.GreaterOrEqual(t, slow.stops, 2)
	require.Equal(t, 1, slow.timeouts)
	require.Equal(t, 1, slow.cleanups)
}

func TestStartupLogClosedOnEarlyFailure(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "startup.log")
	blocker := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(blocker, nil, 0600))
	app := NewAppInstance()
	err := app.Init([]string{"--startup-log", logPath, "--crash-output-file", filepath.Join(blocker, "crash"), "start"})
	require.Error(t, err)
	require.ErrorIs(t, app.GetAppContext().Err(), context.Canceled)
	require.Len(t, app.logger.writers, 1)
	writer := app.logger.writers[0]
	t.Cleanup(writer.Close)
	done := make(chan struct{})
	go func() {
		writer.(interface{ AwaitClose() }).AwaitClose()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("startup log writer still running after Init returned")
	}
	body, err := os.ReadFile(logPath)
	require.NoError(t, err)
	require.Contains(t, string(body), "Create crash output dir failed")
}

func TestCleanupPidFileHonorsConfigurationAndOwner(t *testing.T) {
	app := NewAppInstance()
	app.config.PidFile = filepath.Join(t.TempDir(), "app.pid")
	app.config.ConfigPb = &pb.AtappConfigure{}
	require.NoError(t, app.writePidFile())
	require.NoError(t, app.cleanupPidFile())
	require.FileExists(t, app.config.PidFile)
	app.config.ConfigPb.RemovePidfileAfterExit = true
	require.NoError(t, os.WriteFile(app.config.PidFile, []byte("0"), 0600))
	require.NoError(t, app.cleanupPidFile())
	require.FileExists(t, app.config.PidFile)
	require.NoError(t, app.writePidFile())
	require.NoError(t, app.cleanupPidFile())
	require.NoFileExists(t, app.config.PidFile)
}
