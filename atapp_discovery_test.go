package libatapp

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	types "github.com/atframework/libatapp-go/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
)

func testLabel(labels pb.ReadonlyMap[string, string], key string) string {
	v, _ := labels.Get(key)
	return v
}

func TestGetRuntimeStatefulPodIndexTracksMetadata(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()

	// Invalid names and zero are both cacheable results.
	for _, tc := range []struct {
		name string
		want int32
	}{
		{"", -1}, {"pod-0", 0}, {"pod-007", 7}, {"pod-", -1}, {"pod-1x", -1},
		{"pod-2147483647", 2147483647}, {"pod-2147483648", -1}, {"plain", -1},
	} {
		app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = tc.name })
		require.Equal(t, tc.want, app.GetRuntimeStatefulPodIndex(), tc.name)
		require.Equal(t, tc.want, app.PackDiscovery().GetRuntime().GetStatefulPodIndex(), tc.name)
	}
}

func TestSelfNodeReusesDiscoveryAndEndpoint(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	app.SetFlag(types.AppFlagInitialized, true)
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = "pod-12" })
	require.NoError(t, app.SendMessage(7, 1, nil))
	ep := app.GetEndpointByID(7)
	require.NotNil(t, ep)
	node := ep.GetDiscovery()
	ep.SetOnUpdateDiscovery(func(*etcdcli.EtcdDiscoveryNode) { t.Error("reapplied unchanged discovery") })

	// The local record has no etcd revision. A hit must still skip the update hook.
	require.Same(t, node, app.selfNode())
	require.Same(t, ep, app.MutableEndpoint(app.selfNode()))
	require.NoError(t, app.SendMessageByName("local", 1, nil))
	require.Same(t, ep, app.GetEndpointByName("local"))
	require.Zero(t, testing.AllocsPerRun(100, func() { app.MutableEndpoint(app.selfNode()) }))

	// The same discovery record can back a new endpoint after explicit removal.
	app.RemoveEndpointByName("local")
	require.NoError(t, app.SendMessageByName("local", 1, nil))
	next := app.GetEndpointByID(7)
	require.NotSame(t, ep, next)
	require.Same(t, node, next.GetDiscovery())
	require.NotNil(t, next.GetReadyConnectionHandle())
}

func TestSelfNodeRefreshesIndexedEndpoint(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	app.SetFlag(types.AppFlagInitialized, true)
	require.NoError(t, app.SendMessageByName("local", 1, nil))
	ep := app.GetEndpointByID(7)
	handle := ep.GetReadyConnectionHandle()

	// Both send paths must pick up a replacement snapshot without reconnecting.
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = "pod-8" })
	require.NoError(t, app.SendMessage(7, 1, nil))
	require.Equal(t, int32(8), ep.GetDiscovery().GetDiscoveryInfo().GetRuntime().GetStatefulPodIndex())
	app.SetAppVersion("v2")
	require.Equal(t, "v2", app.GetAppVersion())
	require.Equal(t, "v2", ep.GetDiscovery().GetDiscoveryInfo().GetVersion())
	require.NoError(t, app.SendMessageByName("local", 1, nil))
	require.Equal(t, "v2", ep.GetDiscovery().GetDiscoveryInfo().GetVersion())
	require.Same(t, handle, ep.GetReadyConnectionHandle())

	// A conflicting registration cannot repurpose the loopback handle.
	watched := newDiscoveryRegressionNode(7, "renamed")
	app.handleDiscoveryEvent(etcdcli.WatchPut, watched)
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = "pod-9" })
	require.Same(t, app.selfNode(), app.GetEndpointByID(7).GetDiscovery())
	require.Same(t, ep, app.GetEndpointByName("local"))
	require.Nil(t, app.GetEndpointByName("renamed"))
}

func TestDiscoveryReservesLocalKeys(t *testing.T) {
	for _, warm := range []bool{false, true} {
		app := newDiscoveryRegressionApp(7, "local")
		t.Cleanup(app.closeTransport)
		app.SetFlag(types.AppFlagInitialized, true)
		listener := &testListener{}
		app.AddConnector(listener)
		if warm {
			app.MutableEndpoint(app.selfNode())
		}
		for _, info := range []*pb.AtappDiscovery{
			{Id: 7, Name: "peer"}, {Id: 8, Name: "local"},
		} {
			info.Listen = []string{"test://peer"}
			n := etcdcli.NewEtcdDiscoveryNode()
			n.CopyFrom(info, etcdcli.EtcdDataVersion{ModifyRevision: 1}, 1)
			app.GetGlobalDiscovery().AddNode(n)
			app.handleDiscoveryEvent(etcdcli.WatchPut, n)
			require.Nil(t, app.MutableEndpoint(n))
			require.ErrorIs(t, app.SendMessageToNode(n, &Message{Data: []byte("peer")}), connectors.NodeNotFound)
		}
		require.ErrorIs(t, app.SendMessageByName("peer", 1, []byte("peer")), connectors.NodeNotFound)
		require.ErrorIs(t, app.SendMessage(8, 1, []byte("peer")), connectors.NodeNotFound)
		require.NoError(t, app.SendMessage(7, 1, []byte("self")))
		require.NoError(t, app.SendMessageByName("local", 1, []byte("self")))
		require.Equal(t, 2, app.GetLoopbackConnector().Process(10, nil))
		require.Zero(t, listener.Process(10, nil))
	}
}

func TestDiscoveryLocalKeysClaimedDuringSetup(t *testing.T) {
	app := NewAppInstance()
	defer app.closeTransport()
	listener := &testListener{}
	app.AddConnector(listener)
	remote := etcdcli.NewEtcdDiscoveryNode()
	remote.CopyFrom(&pb.AtappDiscovery{Id: 7, Name: "peer", Listen: []string{"test://peer"}}, etcdcli.EtcdDataVersion{}, 1)
	old := app.MutableEndpoint(remote).GetReadyConnectionHandle()
	require.NotNil(t, old)

	cfg := writeLifecycleRegressionConfig(t, "atapp:\n  id: '7'\n  name: local\n")
	require.NoError(t, app.LoadConfig(cfg, "atapp", "", nil))
	app.SetFlag(types.AppFlagInitialized, true)
	require.NoError(t, app.SendMessage(7, 1, []byte("self")))
	require.Equal(t, 1, app.GetLoopbackConnector().Process(10, nil))
	require.Zero(t, listener.Process(10, nil))
	require.True(t, old.IsClosing())
}

func TestDiscoveryUpdateDuringShutdown(t *testing.T) {
	app := NewAppInstance()
	require.NoError(t, app.Init([]string{"--config", writeLifecycleRegressionConfig(t, ""), "start"}))
	started, resume, done := make(chan struct{}), make(chan struct{}), make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		app.UpdateMetadata(func(m *pb.AtappMetadata) {
			close(started)
			<-resume
			m.Name = "pod-3"
		})
	}()
	<-started
	stopLifecycleRegressionApp(t, app)
	close(resume)
	require.Nil(t, <-done)
}

func TestDiscoveryLocalNodeIsImmutable(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	ep := app.MutableEndpoint(app.selfNode())
	node := ep.GetDiscovery()
	version := etcdcli.EtcdDataVersion{ModifyRevision: 2}
	node.CopyFrom(&pb.AtappDiscovery{Id: 8, Name: "other"}, version, 1)
	node.UpdateVersion(version, true)
	require.True(t, node.GetDiscoveryInfo() == app.PackDiscovery())
	require.Zero(t, node.GetVersion())
}

func TestDiscoveryTemporaryEndpointLifetime(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	listener := &testListener{}
	app.AddConnector(listener)
	n := etcdcli.NewEtcdDiscoveryNode()
	n.CopyFrom(&pb.AtappDiscovery{Listen: []string{"test://command"}}, etcdcli.EtcdDataVersion{}, 0)
	for range 3 {
		ep := app.MutableEndpoint(n)
		handle := ep.GetReadyConnectionHandle()
		require.NotNil(t, handle)
		require.Empty(t, app.transport.keys)
		require.Empty(t, app.transport.ids)
		require.Empty(t, app.transport.names)
		require.Equal(t, connectors.OK, ep.PushForwardMessage(&Message{Data: []byte("command")}, app.GetSysNow()))
		require.Equal(t, 1, listener.Process(10, nil))
		last := connectors.NewConnectionHandle(listener, 0)
		ep.AddConnectionHandle(last)
		handle.Close()
		require.Nil(t, handle.GetEndpoint())
		require.True(t, ep.HasConnectionHandle())
		require.Equal(t, connectors.OK, ep.PushForwardMessage(&Message{Data: []byte("pending")}, app.GetSysNow()))
		require.Equal(t, 1, ep.GetPendingMessageCount())
		last.Close()
		require.Zero(t, ep.GetPendingMessageCount())
		require.Equal(t, connectors.Closing, ep.PushForwardMessage(&Message{Data: []byte("late")}, app.GetSysNow()))
	}
	require.Empty(t, app.transport.waker.PopDue(app.GetSysNow().Add(time.Hour)))
}

func TestDiscoverySendWhileStopping(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	app.SetFlag(types.AppFlagInitialized, true)
	listener := &testListener{}
	app.AddConnector(listener)
	n := etcdcli.NewEtcdDiscoveryNode()
	n.CopyFrom(&pb.AtappDiscovery{Id: 8, Name: "peer", Listen: []string{"test://peer"}}, etcdcli.EtcdDataVersion{}, 1)
	ep := app.MutableEndpoint(n)
	handle := ep.GetReadyConnectionHandle()
	require.NotNil(t, handle)
	app.SetFlag(types.AppFlagStopping, true)
	require.NoError(t, app.SendMessageToNode(n, &Message{Data: []byte("node")}))
	require.NoError(t, app.SendMessage(8, 1, []byte("id")))
	require.NoError(t, app.SendMessageByName("peer", 1, []byte("name")))
	require.Same(t, handle, ep.GetReadyConnectionHandle())
	require.Equal(t, 3, listener.Process(10, nil))
	handle.Close()
	require.ErrorIs(t, app.SendMessageToNode(n, &Message{Data: []byte("node")}), connectors.NodeNotFound)
	require.ErrorIs(t, app.SendMessage(8, 1, []byte("id")), connectors.NodeNotFound)
	require.ErrorIs(t, app.SendMessageByName("peer", 1, []byte("name")), connectors.NodeNotFound)
	require.Zero(t, ep.GetPendingMessageCount())
}

func TestDiscoveryPutConnectsPendingEndpoint(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	app.SetFlag(types.AppFlagInitialized, true)
	listener := &testListener{}
	app.AddConnector(listener)
	watch, release := app.discovery.CreateDiscoveryWatcherCallbackListWrapper(nil)
	defer release()
	put := func(raw string, revision int64) {
		watch(etcdcli.WatchResponse{Events: []etcdcli.WatchEvent{{
			Type: etcdcli.WatchPut, KV: etcdcli.EtcdKeyValue{Key: []byte("peer-8"), Value: []byte(raw), ModRevision: revision},
		}}})
		app.discovery.Tick(t.Context())
	}
	put(`{"id":8,"name":"peer"}`, 1)
	require.NoError(t, app.SendMessage(8, 1, []byte("pending")))
	ep := app.GetEndpointByID(8)
	require.False(t, ep.HasConnectionHandle())
	put(`{"id":8,"name":"peer","listen":["test://peer"]}`, 2)
	handle := ep.GetReadyConnectionHandle()
	require.NotNil(t, handle)
	app.processTransport()
	require.Equal(t, 1, listener.Process(10, nil))
	require.Zero(t, ep.GetPendingMessageCount())
	handle.SetUnready()
	put(`{"id":8,"name":"peer","listen":["test://changed"]}`, 3)
	require.Nil(t, ep.GetReadyConnectionHandle())
	handle.SetReady()
	require.Same(t, handle, ep.GetReadyConnectionHandle())
}

type discoveryDialListener struct {
	testListener
	calls atomic.Int32
}

func (c *discoveryDialListener) OnStartConnect(n *etcdcli.EtcdDiscoveryNode, ep *connectors.Endpoint, addr string,
	h *connectors.ConnectionHandle,
) (connectors.Code, bool) {
	c.calls.Add(1)
	return c.testListener.OnStartConnect(n, ep, addr, h)
}

func TestDiscoverySerializesConnectionAttempts(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	listener := &discoveryDialListener{}
	app.AddConnector(listener)
	n := newDiscoveryRegressionNode(8, "peer")
	ep := app.MutableEndpoint(n)
	info := &pb.AtappDiscovery{Id: 8, Name: "peer", Listen: []string{"test://peer"}}
	n.CopyFrom(info, etcdcli.EtcdDataVersion{ModifyRevision: 1}, 1)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() { app.handleDiscoveryEvent(etcdcli.WatchPut, n) })
	}
	wg.Wait()
	require.Equal(t, int32(1), listener.calls.Load())
	require.NotNil(t, ep.GetReadyConnectionHandle())
	ep.GetReadyConnectionHandle().Close()

	// A callback can withdraw the endpoint before a subsequent dial starts.
	ep.SetOnUpdateDiscovery(func(*etcdcli.EtcdDiscoveryNode) { app.RemoveEndpoint(ep) })
	n.CopyFrom(info, etcdcli.EtcdDataVersion{ModifyRevision: 2}, 1)
	app.handleDiscoveryEvent(etcdcli.WatchPut, n)
	require.Nil(t, app.GetEndpointByID(8))
	require.Equal(t, int32(1), listener.calls.Load())
}

func TestDiscoveryLocalSnapshotBeforeIndexLock(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	old := app.selfNode()
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = "pod-3" })
	// The sender identified its local snapshot before another goroutine published a new one.
	ep := app.mutableEndpoint(old, true)
	require.Same(t, app.selfNode(), ep.GetDiscovery())
}

func TestDiscoveryKeepaliveListenAndVersion(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	app.config.ConfigPb.Etcd = &pb.AtappEtcd{Keepalive: &pb.AtappEtcdKeepalive{Enabled: true}}
	app.SetAppVersion("app-v1")
	require.NoError(t, app.GetAtbusConnector().Start(t.Context(), 7, &pb.AtappConfigure{}))
	ep := app.MutableEndpoint(app.selfNode())
	m := app.GetServiceDiscoveryModule()
	require.NoError(t, m.Init(t.Context()))
	defer m.Cleanup()
	cluster := m.GetClusterContext()
	require.NoError(t, m.InitServiceDiscoveryKeepalivesWatchers(t.Context(), cluster, false))
	byID, err := m.InitDiscoveryKeepaliveByID(cluster, "")
	require.NoError(t, err)
	byName, err := m.InitDiscoveryKeepaliveByName(cluster, "")
	require.NoError(t, err)
	topology, err := m.InitTopologyKeepalive(cluster, "")
	require.NoError(t, err)
	m.Tick(t.Context())
	addr := "ipv4://" + freeLoopback(t)
	require.NoError(t, app.Listen(addr))
	require.Equal(t, 1, ep.GetDiscovery().GetDiscoveryInfo().GetListen().Len())
	require.Eventually(t, func() bool {
		m.Tick(t.Context())
		return strings.Contains(byID.GetValue(), addr) && strings.Contains(byName.GetValue(), addr)
	}, time.Second, time.Millisecond)
	app.SetAppVersion("app-v2")
	require.Eventually(t, func() bool {
		m.Tick(t.Context())
		return strings.Contains(byID.GetValue(), "app-v2") && strings.Contains(byName.GetValue(), "app-v2") &&
			strings.Contains(topology.GetValue(), "app-v2")
	}, time.Second, time.Millisecond)
}

func TestSelfEndpointKeepsLocalSnapshotOnWatchPut(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	app.SetFlag(types.AppFlagInitialized, true)
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = "pod-1" })
	require.NoError(t, app.SendMessage(7, 1, nil))
	ep := app.GetEndpointByID(7)
	handle := ep.GetReadyConnectionHandle()
	require.NotNil(t, handle)
	self := app.transport.self.Load()
	require.NotNil(t, self)

	watch, release := app.discovery.CreateDiscoveryWatcherCallbackListWrapper(nil)
	defer release()
	info := app.PackDiscovery().ToMessage()
	put := func(rev int64) {
		raw, err := protojson.Marshal(info)
		require.NoError(t, err)
		watch(etcdcli.WatchResponse{Events: []etcdcli.WatchEvent{{
			Type: etcdcli.WatchPut, KV: etcdcli.EtcdKeyValue{Key: []byte("local-7"), Value: raw, ModRevision: rev},
		}}})
		app.discovery.Tick(t.Context())
	}
	put(1)
	put(2)
	require.Same(t, self, app.transport.self.Load())
	require.Same(t, self.node, ep.GetDiscovery())
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = "pod-3" })
	require.Equal(t, "pod-3", ep.GetDiscovery().GetDiscoveryInfo().GetMetadata().GetName())

	// An older publication can arrive after another local update.
	info.Metadata.Name = "pod-2"
	put(3)
	watched := app.GetDiscoveryNodeByID(7)
	require.NotNil(t, watched)
	require.Equal(t, "pod-2", watched.GetDiscoveryInfo().GetMetadata().GetName())
	require.Same(t, ep, app.MutableEndpoint(watched))
	require.NoError(t, app.SendMessageToNode(watched, &Message{}))
	require.Same(t, ep, app.GetEndpointByName("local"))
	require.Same(t, app.selfNode(), ep.GetDiscovery())
	require.Same(t, handle, ep.GetReadyConnectionHandle())
	require.Zero(t, testing.AllocsPerRun(100, func() { app.MutableEndpoint(watched) }))
	for _, partial := range []*etcdcli.EtcdDiscoveryNode{
		newDiscoveryRegressionNode(7, ""), newDiscoveryRegressionNode(0, "local"),
	} {
		app.handleDiscoveryEvent(etcdcli.WatchPut, partial)
		require.Same(t, ep, app.MutableEndpoint(partial))
		require.Same(t, app.selfNode(), ep.GetDiscovery())
	}
	watch(etcdcli.WatchResponse{Events: []etcdcli.WatchEvent{{
		Type: etcdcli.WatchDelete, KV: etcdcli.EtcdKeyValue{Key: []byte("local-7"), ModRevision: 4},
	}}})
	app.discovery.Tick(t.Context())
	require.Nil(t, app.GetDiscoveryNodeByID(7))
	require.Same(t, ep, app.GetEndpointByID(7))
	require.Same(t, handle, ep.GetReadyConnectionHandle())
}

func TestSelfEndpointCreatedFromWatchedNode(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	watched := newDiscoveryRegressionNode(7, "local")
	ep := app.MutableEndpoint(watched)
	require.NotNil(t, app.transport.self.Load())
	require.Same(t, app.selfNode(), ep.GetDiscovery())
	app.UpdateArea(func(a *pb.AtappArea) { a.ZoneId = 2 })
	require.Equal(t, uint64(2), ep.GetDiscovery().GetDiscoveryInfo().GetArea().GetZoneId())
}

func TestPackDiscoveryIsolatedAcrossUpdates(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	app.config.ConfigPb.Bus = &pb.AtbusConfigure{
		Listen: []string{"test://local"}, Gateways: []*pb.AtappGateway{{Address: "test://gw"}},
		Topology: &pb.AtbusTopology{Data: &pb.AtbusTopologyData{Label: map[string]string{"rack": "1"}}},
	}
	app.UpdateMetadata(func(m *pb.AtappMetadata) {
		m.Name = "pod-1"
		m.Labels["role"] = "api"
	})
	app.UpdateArea(func(a *pb.AtappArea) { a.ZoneId = 2 })
	first := app.selfNode()

	// Callers that need to edit a snapshot explicitly clone it first.
	published, topology := app.PackDiscovery(), app.PackTopology()
	d := published.ToMessage()
	d.Runtime.StatefulPodIndex = 9
	d.Metadata.Labels["role"] = "other"
	d.Area.ZoneId = 3
	d.Listen[0] = "changed"
	d.Gateways[0].Address = "changed"
	topology.ToMessage().Data.Label["rack"] = "changed"
	next := app.PackDiscovery()
	require.True(t, published == next)
	require.True(t, topology == app.PackTopology())
	require.Equal(t, int32(1), next.GetRuntime().GetStatefulPodIndex())
	require.Equal(t, "api", testLabel(next.GetMetadata().GetLabels(), "role"))
	require.Equal(t, uint64(2), next.GetArea().GetZoneId())
	require.Equal(t, "test://local", next.GetListen().At(0))
	require.Equal(t, "test://gw", next.GetGateways().At(0).GetAddress())
	require.Equal(t, "1", testLabel(app.PackTopology().GetData().GetLabel(), "rack"))
	require.Same(t, first, app.selfNode())

	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Labels["role"] = "worker" })
	require.Equal(t, "worker", testLabel(app.selfNode().GetDiscoveryInfo().GetMetadata().GetLabels(), "role"))
	app.UpdateArea(func(a *pb.AtappArea) { a.ZoneId = 4 })
	require.Equal(t, uint64(4), app.selfNode().GetDiscoveryInfo().GetArea().GetZoneId())
	app.SetAppVersion("v2")
	require.Equal(t, "v2", app.selfNode().GetDiscoveryInfo().GetVersion())
	require.Equal(t, "v2", app.PackTopology().GetVersion())
	require.Equal(t, "api", testLabel(first.GetDiscoveryInfo().GetMetadata().GetLabels(), "role"))
	require.Equal(t, "api", testLabel(published.GetMetadata().GetLabels(), "role"))
	require.Equal(t, uint64(2), published.GetArea().GetZoneId())
	require.NotEqual(t, "v2", topology.GetVersion())
	require.True(t, topology != app.PackTopology())
}

func TestSelfNodeRefreshesAfterReloadAndListen(t *testing.T) {
	app := NewAppInstance()
	defer app.closeTransport()
	for _, pod := range []string{"pod-3", "pod-4"} {
		path := writeLifecycleRegressionConfig(t, "atapp:\n  id: '7'\n  name: local\n  metadata: {name: "+pod+"}\n  bus:\n    listen: ['test://local']\n")
		require.NoError(t, app.LoadConfig(path, "atapp", "", nil))
		require.Equal(t, pod, app.selfNode().GetDiscoveryInfo().GetMetadata().GetName())
	}
	require.Equal(t, int32(4), app.GetRuntimeStatefulPodIndex())
	require.Equal(t, "test://local", app.PackDiscovery().GetListen().At(0))

	// A running bus advertises only its actual listeners.
	bus := app.GetAtbusConnector()
	require.NoError(t, bus.Start(t.Context(), 7, &pb.AtappConfigure{}))
	require.Zero(t, app.selfNode().GetDiscoveryInfo().GetListen().Len())
	addr := "ipv4://" + freeLoopback(t)
	require.NoError(t, app.Listen(addr))
	require.Equal(t, addr, app.selfNode().GetDiscoveryInfo().GetListen().At(0))
	require.Equal(t, addr, app.PackDiscovery().GetListen().At(0))
	bus.Close()
	require.Equal(t, "test://local", app.selfNode().GetDiscoveryInfo().GetListen().At(0))
}

func TestSelfNodeReusesUnchangedDiscoveryOnReload(t *testing.T) {
	app := NewAppInstance()
	defer app.closeTransport()
	path := writeLifecycleRegressionConfig(t, "atapp:\n  id: '7'\n  name: local\n  metadata: {name: pod-4}\n")
	require.NoError(t, app.LoadConfig(path, "atapp", "", nil))
	node := app.selfNode()
	ep := app.MutableEndpoint(node)
	ep.SetOnUpdateDiscovery(func(*etcdcli.EtcdDiscoveryNode) { t.Error("reapplied unchanged discovery") })

	// A reload with the same advertised values must preserve the applied node.
	require.NoError(t, app.LoadConfig(path, "atapp", "", nil))
	require.Same(t, node, app.selfNode())
	require.Same(t, ep, app.GetEndpointByID(7))
}

func TestSelfNodePublishesChangesDuringReload(t *testing.T) {
	app := NewAppInstance()
	defer app.closeTransport()
	path := writeLifecycleRegressionConfig(t, "atapp:\n  id: '7'\n  name: local\n  metadata: {name: pod-4}\n")
	require.NoError(t, app.LoadConfig(path, "atapp", "", nil))
	ep := app.MutableEndpoint(app.selfNode())
	handle := ep.GetReadyConnectionHandle()

	// The holder of an existing endpoint need not look it up again after reload.
	path = writeLifecycleRegressionConfig(t, "atapp:\n  id: '7'\n  name: local\n  metadata: {name: pod-5}\n")
	require.NoError(t, app.LoadConfig(path, "atapp", "", nil))
	require.Equal(t, int32(5), ep.GetDiscovery().GetDiscoveryInfo().GetRuntime().GetStatefulPodIndex())
	require.Same(t, handle, ep.GetReadyConnectionHandle())
}

func TestDiscoveryBatchIsolation(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	ep := app.MutableEndpoint(app.selfNode())
	original := app.PackDiscovery()
	topology := app.PackTopology()
	updates := 0
	ep.SetOnUpdateDiscovery(func(*etcdcli.EtcdDiscoveryNode) { updates++ })

	labels := map[string]string{"role": "worker"}
	var metadata *pb.AtappMetadata
	var area *pb.AtappArea
	app.UpdateMetadata(func(m *pb.AtappMetadata) {
		metadata = m
		m.Name, m.Scope, m.Labels = "pod-5", "app", labels
		require.True(t, original == app.PackDiscovery())
		require.Empty(t, app.GetMetadata().GetName())
	})
	first := app.PackDiscovery()
	require.Equal(t, 1, updates)
	require.Equal(t, int32(5), first.GetRuntime().GetStatefulPodIndex())
	require.True(t, app.MatchGateway((&pb.AtappGateway{Address: "test://gw", MatchScope: "app", MatchLabels: labels}).AsReadonly()))
	app.UpdateArea(func(a *pb.AtappArea) {
		area = a
		a.ZoneId, a.Region = 2, "east"
		require.True(t, first == app.PackDiscovery())
	})
	published := app.PackDiscovery()
	require.Equal(t, 2, updates)
	require.True(t, first.GetMetadata() == published.GetMetadata())
	require.True(t, first.GetRuntime() == published.GetRuntime())
	require.True(t, topology == app.PackTopology())
	require.True(t, published == ep.GetDiscovery().GetDiscoveryInfo())
	require.Empty(t, original.GetMetadata().GetName())
	require.True(t, first.GetArea().IsNil())

	// Neither retained drafts, assigned maps nor getter results own published data.
	metadata.Name = "pod-9"
	labels["role"] = "other"
	area.ZoneId = 3
	app.GetMetadata().ToMessage().Labels["role"] = "edited"
	app.GetArea().ToMessage().Region = "edited"
	require.Equal(t, "worker", testLabel(app.GetMetadata().GetLabels(), "role"))
	require.Equal(t, "pod-5", published.GetMetadata().GetName())
	require.Equal(t, uint64(2), published.GetArea().GetZoneId())
	require.Equal(t, "east", app.GetArea().GetRegion())
	require.Zero(t, testing.AllocsPerRun(100, func() { app.GetEndpointByID(7) }))
}

func TestDiscoveryBatchNoOpAndPanic(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	before := app.PackDiscovery()
	node := app.selfNode()
	app.UpdateMetadata(nil)
	app.UpdateArea(nil)
	app.UpdateMetadata(func(*pb.AtappMetadata) {})
	app.UpdateArea(func(*pb.AtappArea) {})
	require.Panics(t, func() {
		app.UpdateMetadata(func(m *pb.AtappMetadata) {
			m.Labels["role"] = "aborted"
			panic("abort")
		})
	})
	require.True(t, before == app.PackDiscovery())
	require.Same(t, node, app.selfNode())

	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Labels["role"] = "worker" })
	app.UpdateArea(func(a *pb.AtappArea) { a.ZoneId = 3 })
	published := app.PackDiscovery()
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Labels["role"] = "worker" })
	app.UpdateArea(func(a *pb.AtappArea) { a.ZoneId = 3 })
	require.True(t, published == app.PackDiscovery())
	require.Equal(t, "worker", testLabel(published.GetMetadata().GetLabels(), "role"))
	require.Equal(t, uint64(3), published.GetArea().GetZoneId())
}

func TestDiscoveryConcurrentBatches(t *testing.T) {
	app := NewAppInstance()
	defer app.closeTransport()
	path := writeLifecycleRegressionConfig(t, "atapp:\n  id: '7'\n  name: local\n")
	require.NoError(t, app.LoadConfig(path, "atapp", "", nil))
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 4 {
			if err := app.LoadConfig(path, "atapp", "", nil); err != nil {
				t.Error(err)
				return
			}
		}
	})
	wg.Go(func() {
		for range 100 {
			app.GetMetadata().ToMessage().MutableLabels()["copy"] = "private"
			app.GetArea().ToMessage().ZoneId = 1000
		}
	})
	for i := range 32 {
		wg.Go(func() {
			app.UpdateMetadata(func(m *pb.AtappMetadata) {
				m.Labels[strconv.Itoa(i)] = "added"
			})
			app.UpdateArea(func(a *pb.AtappArea) { a.ZoneId++ })
		})
	}
	wg.Wait()
	require.Equal(t, 32, app.GetMetadata().GetLabels().Len())
	_, found := app.GetMetadata().GetLabels().Get("copy")
	require.False(t, found)
	require.Equal(t, uint64(32), app.GetArea().GetZoneId())
}

func TestPackSnapshotsCachedReads(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	app.UpdateMetadata(func(m *pb.AtappMetadata) {
		m.Name = "pod-1"
		m.Labels["role"] = "api"
	})
	check := func() {
		t.Helper()
		discovery, topology := app.PackDiscovery(), app.PackTopology()
		require.Zero(t, testing.AllocsPerRun(100, func() {
			if app.PackDiscovery() != discovery || app.PackTopology() != topology ||
				app.GetMetadata() != discovery.GetMetadata() || app.GetArea() != discovery.GetArea() ||
				app.selfNode().GetDiscoveryInfo() != discovery {
				t.Fatal("unchanged read replaced a snapshot")
			}
			if role, ok := app.GetMetadata().GetLabels().Get("role"); !ok || role != "api" {
				t.Fatal("missing label")
			}
		}))
	}
	check()
	app.UpdateMetadata(func(m *pb.AtappMetadata) {
		for i := range 256 {
			m.Labels[strconv.Itoa(i)] = "value"
		}
	})
	app.UpdateArea(func(a *pb.AtappArea) { a.ZoneId = 4 })
	check()
}

func TestPackDiscoveryBatchKeepalive(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	// Exercise the real registration actors without connecting to an etcd server.
	app.config.ConfigPb.Etcd = &pb.AtappEtcd{Keepalive: &pb.AtappEtcdKeepalive{Enabled: true}}
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Labels["role"] = "original" })
	app.UpdateArea(func(a *pb.AtappArea) { a.Region = "east" })
	m := app.GetServiceDiscoveryModule()
	require.NoError(t, m.Init(t.Context()))
	defer m.Cleanup()
	cluster := m.GetClusterContext()
	require.NoError(t, m.InitServiceDiscoveryKeepalivesWatchers(t.Context(), cluster, false))
	actor, err := m.InitDiscoveryKeepaliveByID(cluster, "")
	require.NoError(t, err)
	original := app.PackDiscovery()
	initial := actor.GetValue()
	// A tick inside the callback can only see the last committed batch.
	app.UpdateMetadata(func(draft *pb.AtappMetadata) {
		draft.Labels["role"] = "worker"
		m.Tick(t.Context())
		require.Equal(t, initial, actor.GetValue())
		require.True(t, original == app.PackDiscovery())
		draft.Name = "worker-7"
	})
	require.Eventually(t, func() bool {
		m.Tick(t.Context())
		return actor.GetValue() != initial
	}, time.Second, time.Millisecond)
	require.Contains(t, actor.GetValue(), "worker")
	require.Contains(t, actor.GetValue(), "worker-7")
	app.UpdateArea(func(a *pb.AtappArea) { a.Region = "west" })
	withMetadata := actor.GetValue()
	require.Eventually(t, func() bool {
		m.Tick(t.Context())
		return actor.GetValue() != withMetadata
	}, time.Second, time.Millisecond)
	require.Contains(t, actor.GetValue(), "west")
	require.Equal(t, "original", testLabel(original.GetMetadata().GetLabels(), "role"))
	require.Equal(t, "east", original.GetArea().GetRegion())
}

func TestPackTopologyUpstreamChangeKeepsOldSnapshot(t *testing.T) {
	dir := t.TempDir()
	parent := startE2EApp(t, dir, e2eNodeOpts{id: 701, name: "parent"})
	defer stopLifecycleRegressionApp(t, parent)
	leaf := startE2EApp(t, dir, e2eNodeOpts{id: 702, name: "leaf", proxy: parent.PackDiscovery().GetListen().At(0)})
	defer stopLifecycleRegressionApp(t, leaf)
	bus := leaf.GetBusNode()
	pumpE2EApps(t, 5*time.Second, func() bool { return bus.GetUpstreamEndpoint() != nil }, parent, leaf)
	before := leaf.PackTopology()
	require.Equal(t, parent.GetId(), before.GetUpstreamId())
	require.True(t, before == leaf.PackTopology())

	// The upstream can disappear without a config reload or listener change.
	require.Zero(t, bus.RemoveEndpoint(bus.GetUpstreamEndpoint()))
	after := leaf.PackTopology()
	require.Zero(t, after.GetUpstreamId())
	require.True(t, after == leaf.PackTopology())
	require.Equal(t, parent.GetId(), before.GetUpstreamId())
}

func TestDiscoverySnapshotSurvivesNodeReplacement(t *testing.T) {
	n := newDiscoveryRegressionNode(7, "first")
	before := n.GetDiscoveryInfo()
	require.Zero(t, testing.AllocsPerRun(100, func() { n.GetDiscoveryInfo() }))
	// Editing an explicit copy must not affect either revision.
	editable := n.GetDiscoveryInfo().ToMessage()
	editable.Name = "edited"
	n.CopyFrom(&pb.AtappDiscovery{Id: 7, Name: "second"}, etcdcli.EtcdDataVersion{Version: 2}, 1)
	require.Equal(t, "first", before.GetName())
	require.Equal(t, "second", n.GetDiscoveryInfo().GetName())
}

func TestSelfNodeConcurrentMetadataChanges(t *testing.T) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = "pod-1" })
	ep := app.MutableEndpoint(app.selfNode())
	// Readers must see the name and ordinal from the same configuration.
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				d := app.GetEndpointByID(7).GetDiscovery().GetDiscoveryInfo()
				if d.GetRuntime().GetStatefulPodIndex() != statefulPodIndex(d.GetMetadata().GetName()) {
					t.Errorf("inconsistent discovery for %q", d.GetMetadata().GetName())
					return
				}
				d = app.PackDiscovery()
				if d.GetRuntime().GetStatefulPodIndex() != statefulPodIndex(d.GetMetadata().GetName()) || app.PackTopology().GetId() != d.GetId() {
					t.Error("inconsistent packed snapshots")
					return
				}
			}
		})
	}
	for range 20 {
		app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = "pod-2" })
		app.UpdateMetadata(func(m *pb.AtappMetadata) { m.Name = "pod-1" })
	}
	wg.Wait()
	require.Same(t, ep, app.GetEndpointByName("local"))
	require.Same(t, app.selfNode(), ep.GetDiscovery())
	require.Equal(t, "pod-1", app.selfNode().GetDiscoveryInfo().GetMetadata().GetName())
}

func BenchmarkLocalDiscovery(b *testing.B) {
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	app.UpdateMetadata(func(m *pb.AtappMetadata) {
		m.Name = "lobby-server-123"
		m.Labels["role"] = "lobby"
	})
	app.UpdateArea(func(a *pb.AtappArea) { a.ZoneId = 7 })
	node := app.selfNode()
	app.MutableEndpoint(node)
	b.ReportAllocs()
	b.Run("GetMetadata", func(b *testing.B) {
		for b.Loop() {
			app.GetMetadata()
		}
	})
	b.Run("GetArea", func(b *testing.B) {
		for b.Loop() {
			app.GetArea()
		}
	})
	b.Run("GetDiscoveryInfo", func(b *testing.B) {
		for b.Loop() {
			node.GetDiscoveryInfo()
		}
	})
	b.Run("PodIndex", func(b *testing.B) {
		for b.Loop() {
			app.GetRuntimeStatefulPodIndex()
		}
	})
	b.Run("PackDiscovery", func(b *testing.B) {
		for b.Loop() {
			app.PackDiscovery()
		}
	})
	b.Run("PackTopology", func(b *testing.B) {
		for b.Loop() {
			app.PackTopology()
		}
	})
	b.Run("SelfEndpoint", func(b *testing.B) {
		for b.Loop() {
			app.MutableEndpoint(app.selfNode())
		}
	})
	b.Run("ByID", func(b *testing.B) {
		for b.Loop() {
			app.GetEndpointByID(7)
		}
	})
	b.Run("ByName", func(b *testing.B) {
		for b.Loop() {
			app.GetEndpointByName("local")
		}
	})
	// Reading a cached endpoint should cost the same regardless of the label count.
	for _, count := range []int{1, 256} {
		b.Run("Labels"+strconv.Itoa(count), func(b *testing.B) {
			app.UpdateMetadata(func(m *pb.AtappMetadata) {
				for i := range count {
					m.Labels[strconv.Itoa(i)] = "value"
				}
			})
			app.GetEndpointByID(7)
			b.Run("ByID", func(b *testing.B) {
				for b.Loop() {
					app.GetEndpointByID(7)
				}
			})
			b.Run("Lookup", func(b *testing.B) {
				for b.Loop() {
					app.GetMetadata().GetLabels().Get("role")
				}
			})
		})
	}
}
