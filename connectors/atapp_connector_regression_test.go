package connectors

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	bus "github.com/atframework/libatbus-go"
	ec "github.com/atframework/libatbus-go/error_code"
	bt "github.com/atframework/libatbus-go/types"
	"google.golang.org/protobuf/types/known/durationpb"
)

// regressionNode keeps topology and reachability real while making event-loop delivery deterministic.
type regressionNode struct {
	bus.Node
	available map[bt.BusIdType]bool
	upstream  bt.Endpoint
	relation  bt.TopologyRelationType
	proc      func()
}

func (n regressionNode) IsEndpointAvailable(id bt.BusIdType) bool { return n.available[id] }
func (n regressionNode) GetUpstreamEndpoint() bt.Endpoint         { return n.upstream }
func (n regressionNode) Proc(time.Time) (int32, bt.ErrorType) {
	if n.proc != nil {
		n.proc()
	}
	return 0, 0
}
func (n regressionNode) GetTopologyRelation(id bt.BusIdType) (bt.TopologyRelationType, bt.TopologyPeer) {
	if n.relation != bt.TopologyRelationType_Invalid {
		return n.relation, nil
	}
	return n.Node.GetTopologyRelation(id)
}

func newRegressionNode(t *testing.T, id bt.BusIdType) bus.Node {
	t.Helper()
	n, code := bus.CreateNode(id, nil)
	if code != 0 {
		t.Fatal(code)
	}
	return n
}

func newRegressionDiscovery(id uint64, hostname string, listen ...string) *etcdcli.EtcdDiscoveryNode {
	n := etcdcli.NewEtcdDiscoveryNode()
	n.CopyFrom(&pb.AtappDiscovery{Id: id, Hostname: hostname, Listen: listen}, etcdcli.EtcdDataVersion{}, 1)
	return n
}

func directConnectRule() *pb.AtappConfigure {
	return &pb.AtappConfigure{Bus: &pb.AtbusConfigure{Topology: &pb.AtbusTopology{
		Rule: &pb.AtbusTopologyRule{AllowDirectConnection: true},
	}}}
}

func TestProcessCustomCommandHandlerCanReenterConnector(t *testing.T) {
	// A network command may inspect topology through APIs protected by the connector mutex.
	c := ConnectorAtbus{}
	if err := c.initNode(context.Background(), 1, &pb.AtappConfigure{}); err != nil {
		t.Fatal(err)
	}
	real := c.node
	request := real.GetEventHandleOnCustomCommandRequest()
	c.command = func(argv []string) ([]string, Code) {
		if len(argv) != 1 || argv[0] != "custom" {
			t.Errorf("unexpected command: %v", argv)
		}
		_ = c.GetTopologyPolicyRule()
		if registry := c.GetTopologyRegistry(); registry == nil || registry.GetPeer(1) == nil {
			t.Error("self topology is unavailable inside command")
		}
		return []string{"ok"}, OK
	}
	var commandCode bt.ErrorType
	c.node = regressionNode{Node: real, proc: func() {
		commandCode, _ = request(real, nil, nil, 2, [][]byte{[]byte("custom")})
	}}
	done := make(chan struct{})
	go func() {
		c.Process(time.Now())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("custom command deadlocked while reentering connector APIs")
	}
	if commandCode != 0 {
		t.Fatal(commandCode)
	}
	c.Close()
}

func TestUnconnectableDirectAddressFallsBackToUpstream(t *testing.T) {
	// A loopback address advertised by another host is unusable directly, but upstream routing remains valid.
	real := newRegressionNode(t, 1)
	upstream := real.CreateEndpoint(9, real.GetHostname(), real.GetPid())
	node := regressionNode{Node: real, available: map[bt.BusIdType]bool{9: true}, upstream: upstream}
	discovery := new(etcdcli.EtcdDiscoverySet)
	n := newRegressionDiscovery(2, "another-host", "ipv4://127.0.0.1:12345")
	discovery.AddNode(n)
	c := ConnectorAtbus{node: node, conf: directConnectRule(), routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}, discovery: discovery}
	ep := NewEndpoint(time.Second, 0, 0, nil)
	h := &ConnectionHandle{Connector: &c, TargetID: 2}
	code, accepted := c.OnStartConnect(n, ep, "ipv4://127.0.0.1:12345", h)
	if code != OK || !accepted {
		t.Fatal("upstream fallback was rejected with the direct address:", code, accepted)
	}
	ep.AddConnectionHandle(h)
	if !h.IsReady() || c.GetConnectionHandleProxyBusID(2) != 9 {
		t.Fatal("target did not use available upstream", h.IsReady(), c.GetConnectionHandleProxyBusID(2))
	}
	c.Close()
}

func TestTopologyUnknownHandleExpires(t *testing.T) {
	// Unknown topology is retryable state, not permission to retain a route forever.
	real := newRegressionNode(t, 1)
	conf := directConnectRule()
	conf.Bus.LostTopologyTimeout = durationpb.New(time.Minute)
	c := ConnectorAtbus{
		node:      regressionNode{Node: real, available: map[bt.BusIdType]bool{}, relation: bt.TopologyRelationType_OtherUpstreamPeer},
		conf:      conf,
		routes:    map[*ConnectionHandle]*busRoute{},
		dials:     map[uint64]*busDial{},
		discovery: new(etcdcli.EtcdDiscoverySet),
	}
	n := newRegressionDiscovery(2, real.GetHostname(), "ipv4://192.0.2.1:12345")
	c.discovery.AddNode(n)
	ep := NewEndpoint(time.Second, 0, 0, nil)
	h := &ConnectionHandle{Connector: &c, TargetID: 2}
	code, accepted := c.OnStartConnect(n, ep, "ipv4://192.0.2.1:12345", h)
	if code != OK || !accepted {
		t.Fatal(code, accepted)
	}
	ep.AddConnectionHandle(h)
	deadline := c.GetConnectionHandleDebugInfo(2).LostTopologyTimeout
	if deadline.IsZero() {
		t.Fatal("unknown topology route has no collection deadline")
	}
	c.Process(deadline)
	if !h.IsClosing() || ep.HasConnectionHandle() || c.HasConnectionHandle(2) {
		t.Fatal("unknown topology route survived its deadline")
	}
	c.Close()
}

func TestTopologyUpdateWithoutDataPreservesLabels(t *testing.T) {
	// An upstream-only update must preserve the last policy data. Explicit empty data clears it.
	c := ConnectorAtbus{node: newRegressionNode(t, 1)}
	defer c.Close()
	r := c.node.GetTopologyRegistry()
	r.UpdatePeer(2, 0, &bt.TopologyData{Labels: map[string]string{"zone": "a"}})
	p := &pb.AtappTopologyInfo{Id: 2, UpstreamId: 1}
	c.UpdateTopology(etcdcli.WatchPut, p)
	if peer := r.GetPeer(2); peer.GetUpstream().GetBusId() != 1 || peer.GetTopologyData().Labels["zone"] != "a" {
		t.Fatal("missing data erased peer labels")
	}
	p.Data = &pb.AtbusTopologyData{}
	c.UpdateTopology(etcdcli.WatchPut, p)
	if len(r.GetPeer(2).GetTopologyData().Labels) != 0 {
		t.Fatal("explicit empty data retained labels")
	}
}

func TestTopologyKeepsProxyInNewUpstreamPath(t *testing.T) {
	// Inserting peer 3 between target 4 and its connected proxy 2 keeps the working path.
	node := regressionNode{Node: newRegressionNode(t, 1), available: map[bt.BusIdType]bool{2: true}}
	c := ConnectorAtbus{node: node, conf: directConnectRule(), routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	defer c.Close()
	r := node.GetTopologyRegistry()
	r.UpdatePeer(3, 2, nil)
	r.UpdatePeer(4, 2, nil)
	h := NewConnectionHandle(&c, 4)
	n := newRegressionDiscovery(4, "remote", "ipv4://127.0.0.1:1234")
	if code, ok := c.OnStartConnect(n, nil, "", h); code != OK || !ok || !h.IsReady() || c.GetConnectionHandleProxyBusID(4) != 2 {
		t.Fatal("initial proxy unavailable", code)
	}
	c.UpdateTopology(etcdcli.WatchPut, &pb.AtappTopologyInfo{Id: 4, UpstreamId: 3})
	c.Process(time.Now())
	if !h.IsReady() || c.GetConnectionHandleProxyBusID(4) != 2 {
		t.Fatal("lost the connected ancestor", c.GetConnectionHandleDebugInfo(4))
	}

	// A proxy may have dependent routes without an application endpoint of its own.
	proxy := newRegressionDiscovery(2, "remote")
	node.available[2] = false
	h.SetUnready()
	c.OnDiscoveryEvent(etcdcli.WatchDelete, proxy)
	if c.GetConnectionHandleDebugInfo(2).Flags&HandleFlagWaitingDiscovery == 0 {
		t.Fatal("unavailable proxy did not wait for discovery")
	}
	node.available[2] = true
	c.OnDiscoveryEvent(etcdcli.WatchPut, proxy)
	if c.GetConnectionHandleDebugInfo(2).Flags&HandleFlagWaitingDiscovery != 0 || !h.IsReady() {
		t.Fatal("proxy did not resume")
	}
}

func TestSelfTopologyDeleteIsIgnored(t *testing.T) {
	// A stale watcher DELETE for self must not detach the local topology root.
	real := newRegressionNode(t, 1)
	c := ConnectorAtbus{node: real, conf: &pb.AtappConfigure{}, routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	c.UpdateTopology(etcdcli.WatchDelete, &pb.AtappTopologyInfo{Id: 1})
	if real.GetTopologyRegistry().GetPeer(1) == nil {
		t.Fatal("self topology peer was removed")
	}
	c.Close()
}

func TestReloadRefreshesSelfTopologyAndPolicy(t *testing.T) {
	// Reload must update the data used for local policy checks without losing the selected upstream.
	real := newRegressionNode(t, 1)
	registry := real.GetTopologyRegistry()
	registry.UpdatePeer(9, 0, &bt.TopologyData{Hostname: "upstream"})
	registry.UpdatePeer(1, 9, &bt.TopologyData{Pid: 1, Hostname: "stale", Labels: map[string]string{"zone": "old"}})
	c := ConnectorAtbus{node: real, conf: &pb.AtappConfigure{}, routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	next := &pb.AtappConfigure{Bus: &pb.AtbusConfigure{Topology: &pb.AtbusTopology{
		Data: &pb.AtbusTopologyData{Label: map[string]string{"zone": "b"}},
		Rule: &pb.AtbusTopologyRule{RequireSameHost: true, MatchLabel: map[string]*pb.AtbusTopologyLabelData{
			"zone": {Value: []string{"b"}},
		}},
	}}}
	if err := c.Reload(next); err != nil {
		t.Fatal(err)
	}
	self := registry.GetPeer(1)
	data := self.GetTopologyData()
	if data.Hostname != real.GetSelfHostname() || data.Pid != real.GetSelfPid() || !maps.Equal(data.Labels, map[string]string{"zone": "b"}) {
		t.Fatal("self topology data was not refreshed", data)
	}
	if self.GetUpstream() == nil || self.GetUpstream().GetBusId() != 9 {
		t.Fatal("reload changed the self upstream")
	}
	policy := c.GetTopologyPolicyRule()
	if !policy.RequireSameHostName || !maps.Equal(policy.RequireLabelValues["zone"], map[string]struct{}{"b": {}}) {
		t.Fatal("topology policy was not refreshed", policy)
	}
	c.Close()
}

func TestConnectorCloseUnbindsConnectionHandles(t *testing.T) {
	// Closing the connector must leave no handle attached to an application endpoint.
	real := newRegressionNode(t, 1)
	c := ConnectorAtbus{node: regressionNode{Node: real, available: map[bt.BusIdType]bool{}}, conf: &pb.AtappConfigure{}, routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	n := newRegressionDiscovery(1, real.GetHostname())
	ep := NewEndpoint(time.Second, 0, 0, nil)
	h := &ConnectionHandle{Connector: &c, TargetID: 1}
	if code, accepted := c.OnStartConnect(n, ep, "ipv4://127.0.0.1:1", h); code != OK || !accepted {
		t.Fatal(code, accepted)
	}
	ep.AddConnectionHandle(h)
	c.Close()
	if !h.IsClosing() || h.GetEndpoint() != nil || ep.HasConnectionHandle() {
		t.Fatal("connector close retained a bound handle")
	}
}

func TestMemoryChannelsAreExplicitlyUnsupported(t *testing.T) {
	// mem/shm support is intentionally excluded until their lifecycle semantics are implemented.
	protocols := (&ConnectorAtbus{}).GetSupportProtocols()
	for _, protocol := range []string{"mem", "shm"} {
		if slices.Contains(protocols, protocol) {
			t.Fatalf("unsupported protocol %q is advertised", protocol)
		}
	}
	var c ConnectorAtbus
	for _, address := range []string{"mem://local", "shm://local"} {
		if code := c.OnStartListen(address); code != Code(ec.EN_ATBUS_ERR_CHANNEL_NOT_SUPPORT) {
			t.Fatalf("listen %s returned %v", address, code)
		}
	}
	if address := commandAddress([]string{"shm://local", "mem://local"}); address != "" {
		t.Fatal("unsupported memory channel selected for commands", address)
	}
}

func TestCommandResponseHandlerFiltersBeforeQueueing(t *testing.T) {
	// Stale or spoofed replies must not consume the single slot reserved for the requested reply.
	var opts bt.NodeSendDataOptions
	opts.SetSequence(77)
	sent := true
	replies := make(chan commandReply, 1)
	handler := newCommandResponseHandler(42, &opts, &sent, replies)
	handler(nil, nil, nil, 41, [][]byte{[]byte("wrong source")}, 77)
	handler(nil, nil, nil, 42, [][]byte{[]byte("wrong sequence")}, 76)
	select {
	case reply := <-replies:
		t.Fatal("unmatched reply occupied response channel", reply)
	default:
	}
	handler(nil, nil, nil, 42, [][]byte{[]byte("correct")}, 77)
	select {
	case reply := <-replies:
		if reply.sequence != 77 || len(reply.data) != 1 || string(reply.data[0]) != "correct" {
			t.Fatal(reply)
		}
	default:
		t.Fatal("matching reply was dropped")
	}
}
