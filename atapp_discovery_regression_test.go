package libatapp

import (
	"testing"
	"time"

	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	types "github.com/atframework/libatapp-go/types"
	ec "github.com/atframework/libatbus-go/error_code"
)

func newDiscoveryRegressionApp(id uint64, name string) *AppInstance {
	app := NewAppInstance()
	cfg := &pb.AtappConfigure{Name: name}
	app.config.ConfigPb = cfg
	app.config.AppName = name
	app.liveConfig.Store(&runtimeConfig{pb: cfg, id: id, name: name})
	return app
}
func newDiscoveryRegressionNode(id uint64, name string) *etcdcli.EtcdDiscoveryNode {
	n := etcdcli.NewEtcdDiscoveryNode()
	n.CopyFrom(&pb.AtappDiscovery{Id: id, Name: name}, etcdcli.EtcdDataVersion{}, 1)
	return n
}

func TestTopologyWatcherReparentsRoute(t *testing.T) {
	app := newDiscoveryRegressionApp(1, "local")
	defer app.closeTransport()
	c := app.GetAtbusConnector()
	if err := c.Start(t.Context(), 1, &pb.AtappConfigure{}); err != nil {
		t.Fatal(err)
	}
	watch, release := app.discovery.CreateTopologyWatcherCallbackListWrapper(nil)
	defer release()
	send := func(key, value string, revision int64) {
		event := etcdcli.WatchPut
		if value == "" {
			event = etcdcli.WatchDelete
		}
		watch(etcdcli.WatchResponse{Events: []etcdcli.WatchEvent{{
			Type: event, KV: etcdcli.EtcdKeyValue{Key: []byte("/topology/" + key), Value: []byte(value), ModRevision: revision},
		}}})
		app.discovery.Tick(t.Context())
	}
	send("a-2", `{"id":2,"upstream_id":1}`, 1)
	send("b-3", `{"id":3,"upstream_id":1}`, 2)
	send("peer-4", `{"id":4,"upstream_id":2}`, 3)
	h := connectors.NewConnectionHandle(c, 4)
	if code, ok := c.OnStartConnect(newDiscoveryRegressionNode(4, "peer"), nil, "", h); code != connectors.OK || !ok || c.GetConnectionHandleProxyBusID(4) != 2 {
		t.Fatal("initial route", code, c.GetConnectionHandleDebugInfo(4))
	}
	send("peer-4", `{"id":4,"upstream_id":3}`, 4)
	if peer := app.GetTopologyPeer(4); peer == nil || peer.GetUpstream() == nil || peer.GetUpstream().GetBusId() != 3 {
		t.Fatal("registry did not apply the new upstream")
	}
	if c.GetConnectionHandleProxyBusID(4) != 3 || c.GetConnectionHandleDebugInfo(2).ProxyForCount != 0 || c.GetConnectionHandleDebugInfo(3).ProxyForCount != 1 {
		t.Fatal("watcher left stale proxy bindings", c.GetConnectionHandleDebugInfo(4))
	}
	send("peer-4", "", 5)
	if !c.HasLostTopologyFlag(4) {
		t.Fatal("delete did not start the grace period")
	}
	send("peer-4", `{"id":4,"upstream_id":3}`, 6)
	if c.HasLostTopologyFlag(4) || c.GetConnectionHandleProxyBusID(4) != 3 {
		t.Fatal("restored topology did not retain the proxy")
	}
}

func TestTransportBusShutdown(t *testing.T) {
	for _, notify := range []bool{false, true} {
		app := newDiscoveryRegressionApp(1, "local")
		defer app.closeTransport()
		c := app.GetAtbusConnector()
		if err := c.Start(t.Context(), 1, &pb.AtappConfigure{}); err != nil {
			t.Fatal(err)
		}
		node := c.GetBusNode()
		if !notify {
			node.SetEventHandleOnShutdown(nil)
		}
		node.Shutdown(ec.EN_ATBUS_ERR_SUCCESS)
		if count := app.processTransportCount(); count != 1 || app.IsClosing() != notify {
			t.Fatalf("notify=%v, got %d events, closing=%v", notify, count, app.IsClosing())
		}
	}
}

func TestMutableEndpointConnectorSelection(t *testing.T) {
	app := newDiscoveryRegressionApp(1, "local")
	defer app.closeTransport()
	self := app.MutableEndpoint(app.selfNode())
	if h := self.GetReadyConnectionHandle(); h == nil || h.GetPrivateDataU64() == 0 {
		t.Error("self endpoint bypassed loopback registration")
	}

	app.AddConnector(&testListener{})
	remote := etcdcli.NewEtcdDiscoveryNode()
	atbusAttempts := 0
	app.GetAtbusConnector().SetNowFunc(func() time.Time {
		atbusAttempts++
		// A nested lookup can reset the node's public cursor during connection setup.
		remote.ResetIngressIndex()
		return time.Unix(1, 0)
	})
	remote.CopyFrom(&pb.AtappDiscovery{
		Id: 2, Name: "remote", Listen: []string{"ipv4://127.0.0.1:1", "ipv6://[::1]:2", "test://third"},
	}, etcdcli.EtcdDataVersion{}, 1)
	ep := app.MutableEndpoint(remote)
	if atbusAttempts != 1 || ep.GetReadyConnectionHandle() == nil {
		t.Fatal("expected one atbus route lookup followed by the custom connector", atbusAttempts)
	}
}

func TestSendMessageToNodeWhileStopping(t *testing.T) {
	app := newDiscoveryRegressionApp(1, "local")
	defer app.closeTransport()
	app.SetFlag(types.AppFlagInitialized, true)
	app.SetFlag(types.AppFlagStopping, true)
	if err := app.SendMessageToNode(newDiscoveryRegressionNode(2, "remote"), &Message{}); err != connectors.NodeNotFound {
		t.Fatal("unexpected endpoint lookup error", err)
	}
}

func TestMutableEndpointRebuildsConnectionOnIDChange(t *testing.T) {
	app := newDiscoveryRegressionApp(1, "local")
	defer app.closeTransport()
	app.AddConnector(&testListener{})
	node := etcdcli.NewEtcdDiscoveryNode()
	advertise := func(id uint64) *connectors.Endpoint {
		// A watcher can update the same discovery object in place.
		node.CopyFrom(&pb.AtappDiscovery{Id: id, Name: "peer", Listen: []string{"test://peer"}}, etcdcli.EtcdDataVersion{}, 1)
		return app.MutableEndpoint(node)
	}
	old := advertise(42)
	handle := old.GetReadyConnectionHandle()
	if handle == nil || handle.TargetID != 42 {
		t.Fatal("missing initial connection")
	}

	current := advertise(43)
	if h := current.GetReadyConnectionHandle(); h == nil || h.TargetID != 43 || !handle.IsClosing() {
		t.Error("connection was not replaced for the new bus ID")
	}
	if app.GetEndpointByID(42) != nil || app.GetEndpointByID(43) != current || app.GetEndpointByName("peer") != current {
		t.Error("stale endpoint index after ID change")
	}
	other := newDiscoveryRegressionNode(42, "other")
	app.handleDiscoveryEvent(etcdcli.WatchPut, other)
	if app.MutableEndpoint(other) == current || current.GetDiscovery() != node {
		t.Error("reusing the old ID overwrote the new peer")
	}
}

func TestMutableEndpointReleasesPreviousName(t *testing.T) {
	// Both explicit lookups and watcher updates must retire the old name.
	app := newDiscoveryRegressionApp(1, "local")
	defer app.closeTransport()
	ep := app.MutableEndpoint(newDiscoveryRegressionNode(42, "first"))
	if app.MutableEndpoint(newDiscoveryRegressionNode(42, "second")) != ep || app.GetEndpointByName("first") != nil {
		t.Error("rename left the previous name registered")
	}
	app.handleDiscoveryEvent(etcdcli.WatchPut, newDiscoveryRegressionNode(42, "third"))
	if app.GetEndpointByName("second") != nil || app.GetEndpointByName("third") != ep {
		t.Error("PUT left the name index out of sync")
	}
}

func TestDiscoveryPutReplacesRegisteredBusID(t *testing.T) {
	// Name-based sends consult the endpoint cache before the discovery set.
	app := newDiscoveryRegressionApp(1, "local")
	defer app.closeTransport()
	app.SetFlag(types.AppFlagInitialized, true)
	listener := &testListener{}
	app.AddConnector(listener)
	old := newDiscoveryRegressionNode(42, "peer")
	app.GetGlobalDiscovery().AddNode(old)
	app.MutableEndpoint(old)
	next := etcdcli.NewEtcdDiscoveryNode()
	next.CopyFrom(&pb.AtappDiscovery{Id: 43, Name: "peer", Listen: []string{"test://peer"}}, etcdcli.EtcdDataVersion{}, 1)
	app.GetGlobalDiscovery().AddNode(next)
	app.handleDiscoveryEvent(etcdcli.WatchPut, next)

	if err := app.SendMessageByName("peer", 1, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	ep := app.GetEndpointByID(43)
	if ep == nil || ep != app.GetEndpointByName("peer") || app.GetEndpointByID(42) != nil {
		t.Fatal("send by name used the previous bus ID")
	}
	if h := ep.GetReadyConnectionHandle(); h == nil || h.TargetID != 43 || listener.Process(1, nil) != 1 {
		t.Fatal("send by name did not reach the replacement connection")
	}
}

func TestMutableEndpointVersionedLookupAllocations(t *testing.T) {
	app := newDiscoveryRegressionApp(1, "local")
	defer app.closeTransport()
	node := etcdcli.NewEtcdDiscoveryNode()
	node.CopyFrom(&pb.AtappDiscovery{
		Id: 2, Name: "remote", Metadata: &pb.AtappMetadata{Labels: map[string]string{"role": "test"}},
	}, etcdcli.EtcdDataVersion{ModifyRevision: 1}, 1)
	ep := app.MutableEndpoint(node)
	allocs := testing.AllocsPerRun(100, func() {
		if app.MutableEndpoint(node) != ep {
			t.Fatal("cached endpoint changed")
		}
	})
	if allocs != 0 {
		t.Fatal("unchanged discovery lookup allocated", allocs)
	}
}

func TestMutableEndpointReentrantDiscovery(t *testing.T) {
	app := newDiscoveryRegressionApp(1, "local")
	first := newDiscoveryRegressionNode(2, "peer")
	last := newDiscoveryRegressionNode(2, "peer")
	ep := app.MutableEndpoint(first)
	var calls int
	ep.SetOnUpdateDiscovery(func(n *etcdcli.EtcdDiscoveryNode) {
		calls++
		if app.GetEndpointByID(2) != ep || app.GetEndpointByName("peer") != ep || ep.GetDiscovery() != n {
			t.Error("callback observed inconsistent endpoint indexes")
		}
		switch calls {
		case 1:
			app.MutableEndpoint(first)
			app.MutableEndpoint(last)
			if calls != 1 {
				t.Error("nested update invoked the hook recursively")
			}
		case 2:
			if n != last {
				t.Error("expected the latest discovery")
			}
			app.RemoveEndpoint(ep)
		}
	})
	done := make(chan struct{})
	go func() {
		app.MutableEndpoint(first)
		close(done)
	}()
	select {
	case <-done:
		defer app.closeTransport()
		if calls != 2 || app.GetEndpointByID(2) != nil {
			t.Fatal("discovery update or removal was lost")
		}
	case <-time.After(time.Second):
		t.Fatal("endpoint callback deadlocked")
	}
}

func TestDiscoveryPutUsesNameOnlyWithoutID(t *testing.T) {
	// A replacement can reuse a name while the original ID still has a live handle.
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	old := newDiscoveryRegressionNode(42, "shared")
	ep := app.MutableEndpoint(old)
	app.handleDiscoveryEvent(etcdcli.WatchPut, newDiscoveryRegressionNode(43, "shared"))
	if ep.GetDiscovery() != old {
		t.Fatal("PUT changed an endpoint with a different ID")
	}
	byName := newDiscoveryRegressionNode(0, "shared")
	app.handleDiscoveryEvent(etcdcli.WatchPut, byName)
	if ep.GetDiscovery() != byName {
		t.Fatal("name-only PUT did not update the endpoint")
	}
}

func TestDiscoveryDeleteRemovesDistinctIDAndNameEndpoints(t *testing.T) {
	// A delete can race with index updates: its ID and name may still refer to two stale endpoint objects.
	app := newDiscoveryRegressionApp(7, "local")
	changed := newDiscoveryRegressionNode(42, "shared")
	byID := connectors.NewEndpoint(time.Second, 0, 0, nil)
	byID.UpdateDiscovery(changed)
	byName := connectors.NewEndpoint(time.Second, 0, 0, nil)
	byName.UpdateDiscovery(newDiscoveryRegressionNode(43, "other"))
	app.transport.indexEndpoint(byID, 42, "old")
	app.transport.indexEndpoint(byName, 43, "shared")

	// The watcher reports the original key, while the notification prefers the cached name match.
	app.GetGlobalDiscovery().AddNode(newDiscoveryRegressionNode(42, "old"))
	app.GetGlobalDiscovery().AddNode(newDiscoveryRegressionNode(43, "shared"))
	watch, release := app.discovery.CreateDiscoveryWatcherCallbackListWrapper(nil)
	defer release()
	watch(etcdcli.WatchResponse{Events: []etcdcli.WatchEvent{{
		Type: etcdcli.WatchDelete, KV: etcdcli.EtcdKeyValue{Key: []byte("/by_id/shared-42")},
	}}})
	app.discovery.Tick(t.Context())

	if len(app.transport.ids) != 0 || len(app.transport.names) != 0 {
		t.Fatal("delete retained stale endpoint indexes", app.transport.ids, app.transport.names)
	}
	for name, ep := range map[string]*connectors.Endpoint{"ID": byID, "name": byName} {
		if code := ep.PushForwardMessage(&Message{Data: []byte("x")}, time.Now()); code != connectors.Closing {
			t.Fatalf("%s endpoint was not closed: %v", name, code)
		}
	}
	app.closeTransport()
}

func TestGetAddressTypeForMemoryChannels(t *testing.T) {
	// Routing can classify a remote advertisement even when local listening is unsupported.
	app := newDiscoveryRegressionApp(7, "local")
	defer app.closeTransport()
	local := connectors.AddressSimplex | connectors.AddressLocalHost
	if app.GetAddressType("mem://1") != local|connectors.AddressLocalProcess || app.GetAddressType("shm://1") != local {
		t.Fatal("incorrect memory channel flags")
	}
}

func TestLocalForwardResponseIncludesSourceAndRemote(t *testing.T) {
	// Locally generated failures carry the same routing metadata as a remote forward response.
	app := newDiscoveryRegressionApp(7, "local")
	remote := newDiscoveryRegressionNode(42, "remote")
	ep := app.MutableEndpoint(remote)
	var response connectors.BusEvent
	app.SetEventHandler("forward_response", func(_ AppImpl, sender *AppActionSender) int {
		response = sender.Data.PrivateData.(connectors.BusEvent)
		return 0
	})
	ep.Reset()
	code := ep.PushForwardMessage(&Message{Type: 9, Sequence: 12, Data: []byte("request")}, time.Now())
	if code != connectors.Closing || !response.Response || response.Result != connectors.Closing {
		t.Fatal("missing local failure response", code, response)
	}
	if response.Message.DirectSourceID != 7 || response.Message.SourceId != 42 || response.Message.SourceName != "remote" {
		t.Fatal("incomplete local response metadata", response.Message)
	}
	app.closeTransport()
}

func TestDiscoveryCommandFallsBackToApplicationCommandManager(t *testing.T) {
	// Network commands use the same extension point as local application commands.
	app := newDiscoveryRegressionApp(7, "local")
	app.setupCommandManager()
	var gotCommand string
	var gotArgs []string
	app.commandManager.RegisterCommand("custom-network", func(_ *AppInstance, command string, args []string) error {
		gotCommand = command
		gotArgs = append([]string(nil), args...)
		return connectors.NodeTimeout
	})
	lines, code := app.discoveryCommand([]string{"custom-network", "first", "second"})
	if code != connectors.NodeTimeout || len(lines) != 0 {
		t.Fatal("custom command result was not propagated", code, lines)
	}
	if gotCommand != "custom-network" || len(gotArgs) != 2 || gotArgs[0] != "first" || gotArgs[1] != "second" {
		t.Fatal("custom command did not reach CommandManager", gotCommand, gotArgs)
	}
	app.closeTransport()
}
