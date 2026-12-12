package libatapp

import (
	"testing"
	"time"

	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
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
	app.transport.ids[42] = byID
	app.transport.ids[43] = byName
	app.transport.names["old"] = byID
	app.transport.names["shared"] = byName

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
