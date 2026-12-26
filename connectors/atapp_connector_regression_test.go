package connectors

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	app "github.com/atframework/libatapp-go/types"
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
	return 0, ec.EN_ATBUS_ERR_SUCCESS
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
	if code != ec.EN_ATBUS_ERR_SUCCESS {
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

type countingBusNode struct {
	bus.Node
	checks []bt.BusIdType
}

func (n *countingBusNode) IsEndpointAvailable(id bt.BusIdType) bool {
	n.checks = append(n.checks, id)
	return true
}

func TestBusDrainOnlyVisitsAffectedRoutes(t *testing.T) {
	n := &countingBusNode{Node: newRegressionNode(t, 1)}
	c := ConnectorAtbus{node: n, conf: directConnectRule(), routes: make(map[*ConnectionHandle]*busRoute), dials: make(map[uint64]*busDial)}
	defer c.Close()
	now := time.Unix(100, 0)
	c.SetNowFunc(func() time.Time { return now })
	for id := uint64(2); id <= 257; id++ {
		h := NewConnectionHandle(&c, id)
		if code, ok := c.OnStartConnect(newRegressionDiscovery(id, "remote"), nil, "", h); code != OK || !ok {
			t.Fatal(id, code)
		}
	}
	n.checks = nil
	c.DrainEvents(now)
	if len(n.checks) != 0 {
		t.Fatal("idle drain probed existing connections", len(n.checks))
	}
	c.enqueue(BusEvent{EndpointEvent: "app_connected", PeerID: 42})
	c.DrainEvents(now)
	if len(n.checks) == 0 || slices.ContainsFunc(n.checks, func(id bt.BusIdType) bool { return id != 42 }) {
		t.Fatal("unexpected endpoint checks", n.checks)
	}
	c.SetHandleUnreadyByBusID(7)
	n.checks = nil
	c.DrainEvents(now.Add(8 * time.Second))
	if len(n.checks) == 0 || slices.ContainsFunc(n.checks, func(id bt.BusIdType) bool { return id != 7 }) {
		t.Fatal("retry touched unrelated routes", n.checks)
	}
	c.SetHandleReadyByBusID(7)
	n.checks = nil
	c.DrainEvents(now.Add(30 * time.Second))
	if len(n.checks) != 0 {
		t.Fatal("ready peer retained its retry timer")
	}
}

func BenchmarkBusIdleDrain(b *testing.B) {
	for _, size := range []int{1, 1000, 100000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			c := ConnectorAtbus{node: regressionNode{}, routes: make(map[*ConnectionHandle]*busRoute, size)}
			now := time.Unix(100, 0)
			for i := range size {
				id := uint64(i + 2)
				h := NewConnectionHandle(&c, id)
				r := new(busRoute)
				c.routes[h] = r
				c.track(id, h, r)
				c.markTopologyLost(id, now)
			}
			b.ReportAllocs()
			for b.Loop() {
				c.DrainEvents(now)
			}
		})
	}
}

func BenchmarkConnectorNow(b *testing.B) {
	c := new(ConnectorAtbus)
	fixed := time.Unix(1, 0)
	c.SetNowFunc(func() time.Time { return fixed })
	b.ReportAllocs()
	for b.Loop() {
		c.now()
	}
}

func TestConnectorClockConcurrentReplacement(t *testing.T) {
	c := new(ConnectorAtbus)
	fixed := time.Unix(1, 0)
	clock := func() time.Time { return fixed }
	c.SetNowFunc(clock)
	if !c.now().Equal(fixed) {
		t.Fatal("custom clock was not installed")
	}
	done := make(chan struct{})
	go func() {
		for range 1000 {
			c.SetNowFunc(nil)
			c.SetNowFunc(clock)
		}
		close(done)
	}()
	for range 1000 {
		if c.now().IsZero() {
			t.Fatal("unexpected zero time")
		}
	}
	<-done
	c.SetNowFunc(nil)
	if c.now().Equal(fixed) {
		t.Fatal("nil clock did not restore time.Now")
	}
}

func TestConnectorClockCanReenter(t *testing.T) {
	c := new(ConnectorAtbus)
	called := false
	c.SetNowFunc(func() time.Time {
		called = true
		c.GetBusNode()
		return time.Now()
	})
	done := make(chan struct{})
	go func() {
		c.RemoveTopologyPeer(2)
		close(done)
	}()
	select {
	case <-done:
		if !called {
			t.Fatal("clock was skipped")
		}
	case <-time.After(time.Second):
		t.Fatal("clock callback deadlocked")
	}
}

func TestDrainSerializesBusEndpointCallbacks(t *testing.T) {
	c := new(ConnectorAtbus)
	if err := c.initNode(t.Context(), 1, &pb.AtappConfigure{}); err != nil {
		t.Fatal(err)
	}
	n := c.node
	ep := n.CreateEndpoint(2, n.GetHostname(), n.GetPid())
	add, remove := n.GetEventHandleOnAddEndpoint(), n.GetEventHandleOnRemoveEndpoint()
	d := &busDial{id: 2, forcedUnready: true}
	c.dials[2] = d
	done := make(chan []BusEvent, 1)
	go func() {
		// Disconnect can deliver the callback synchronously under the connector lock.
		c.mu.Lock()
		add(n, ep, ec.EN_ATBUS_ERR_SUCCESS)
		remove(n, ep, ec.EN_ATBUS_ERR_SUCCESS)
		if !d.forcedUnready || d.disconnected {
			t.Error("callback modified a dial before draining events")
		}
		c.mu.Unlock()
		done <- c.DrainEvents(time.Now())
	}()
	select {
	case events := <-done:
		defer c.Close()
		if len(events) != 2 || events[0].EndpointEvent != "app_connected" || events[1].EndpointEvent != "app_disconnected" ||
			d.forcedUnready || !d.disconnected {
			t.Fatal("endpoint events were lost or applied out of order")
		}
	case <-time.After(time.Second):
		t.Fatal("bus callback deadlocked")
	}
}

type pendingBusNode struct {
	regressionNode
	pending  bt.Endpoint
	attempts []string
}

func TestForwardCallbacksRejectIncompleteMessages(t *testing.T) {
	c := new(ConnectorAtbus)
	if err := c.initNode(t.Context(), 1, &pb.AtappConfigure{}); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	n := c.node
	request, response := n.GetEventHandleOnForwardRequest(), n.GetEventHandleOnForwardResponse()
	if code := response(n, nil, nil, nil); code != bt.ErrorType(app.EN_ATAPP_ERR_SEND_FAILED) {
		t.Error("nil response", code)
	}
	wrongBody := bt.NewMessage()
	wrongBody.MutableHead().SourceBusId = 2
	for _, msg := range []*bt.Message{new(bt.Message), bt.NewMessage(), wrongBody} {
		if code := request(n, nil, nil, msg, nil); code != ec.EN_ATBUS_ERR_BAD_DATA {
			t.Error("invalid request", code)
		}
		if code := response(n, nil, nil, msg); code != ec.EN_ATBUS_ERR_BAD_DATA {
			t.Error("invalid response", code)
		}
	}
	if len(c.DrainEvents(time.Now())) != 0 {
		t.Fatal("invalid messages were delivered")
	}
}

func (n *pendingBusNode) GetEndpoint(id bt.BusIdType) bt.Endpoint {
	if n.pending != nil && id == n.pending.GetId() {
		return n.pending
	}
	return n.Node.GetEndpoint(id)
}

func (n *pendingBusNode) Connect(addr string) bt.ErrorType {
	n.attempts = append(n.attempts, addr)
	return ec.EN_ATBUS_ERR_SUCCESS
}

type boundBusConnection struct {
	bt.Connection
	ep bt.Endpoint
}

func (conn boundBusConnection) GetBinding() bt.Endpoint { return conn.ep }
func (conn boundBusConnection) IsConnected() bool       { return true }

func TestPendingDirectEndpointWakesOnBoundConnection(t *testing.T) {
	c := new(ConnectorAtbus)
	if err := c.initNode(t.Context(), 1, &pb.AtappConfigure{}); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	n := &pendingBusNode{regressionNode: regressionNode{Node: c.node, available: map[bt.BusIdType]bool{9: true}}}
	n.pending = n.CreateEndpoint(2, n.GetHostname(), n.GetPid())
	n.upstream = n.CreateEndpoint(9, n.GetHostname(), n.GetPid())
	c.node = n
	h := NewConnectionHandle(c, 2)
	if code, ok := c.OnStartConnect(newRegressionDiscovery(2, "remote"), nil, "", h); code != OK || !ok || h.IsReady() || c.GetConnectionHandleProxyBusID(2) != 0 {
		t.Error("pending direct endpoint was bypassed", code, c.GetConnectionHandleDebugInfo(2))
	}
	conn := boundBusConnection{ep: n.pending}
	n.available[2] = true
	n.GetEventHandleOnRegister()(n, nil, conn, ec.EN_ATBUS_ERR_SUCCESS)
	c.DrainEvents(time.Now())
	if !h.IsReady() || c.GetConnectionHandleProxyBusID(2) != 0 {
		t.Error("registration ignored the connection binding")
	}
	h.SetUnready()
	if onNew := n.GetEventHandleOnNewConnection(); onNew != nil {
		onNew(n, conn)
	}
	if events := c.DrainEvents(time.Now()); len(events) != 0 || !h.IsReady() {
		t.Fatal("new data connection must wake the route without repeating the add-endpoint event")
	}
}

func TestLostTopologyAdvancesRetryDeadline(t *testing.T) {
	n := &pendingBusNode{regressionNode: regressionNode{Node: newRegressionNode(t, 1)}}
	conf := directConnectRule()
	conf.Bus.ReconnectMaxTryTimes = 2
	c := ConnectorAtbus{node: n, conf: conf, routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	defer c.Close()
	now := time.Unix(100, 0)
	c.SetNowFunc(func() time.Time { return now })
	h := NewConnectionHandle(&c, 2)
	dn := newRegressionDiscovery(2, n.GetHostname(), "ipv4://127.0.0.1:12345")
	if code, ok := c.OnStartConnect(dn, nil, "", h); code != OK || !ok || len(n.attempts) != 1 {
		t.Fatal("initial direct attempt", code, n.attempts)
	}
	first := c.GetConnectionHandleDebugInfo(2)
	c.DrainEvents(first.PendingTimerTimeout)
	second := c.GetConnectionHandleDebugInfo(2)
	if !second.PendingTimerTimeout.After(first.PendingTimerTimeout) || second.ReconnectRetryTimes != 2 || len(n.attempts) != 1 {
		t.Fatal("lost topology rescheduled an expired deadline or redialed", first, second, n.attempts)
	}
	c.DrainEvents(second.PendingTimerTimeout)
	if !h.IsClosing() || len(c.wakes) != 0 {
		t.Fatal("retry budget did not release the lost peer")
	}
}

func TestDirectConnectionWaitsForCurrentDiscovery(t *testing.T) {
	n := &pendingBusNode{regressionNode: regressionNode{Node: newRegressionNode(t, 1)}}
	c := ConnectorAtbus{node: n, conf: directConnectRule(), discovery: new(etcdcli.EtcdDiscoverySet), routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	defer c.Close()
	c.UpdateTopologyPeer(2, 0, nil)
	h := NewConnectionHandle(&c, 2)
	stale := newRegressionDiscovery(2, n.GetHostname(), "ipv4://127.0.0.1:12345")
	if code, ok := c.OnStartConnect(stale, nil, "", h); code != OK || !ok || len(n.attempts) != 0 || c.GetConnectionHandleDebugInfo(2).Flags&HandleFlagWaitingDiscovery == 0 {
		t.Error("dialed a removed discovery record", code, n.attempts)
	}
	current := newRegressionDiscovery(2, n.GetHostname(), "ipv4://127.0.0.1:12346")
	c.discovery.AddNode(current)
	c.OnDiscoveryEvent(etcdcli.WatchPut, current)
	if !slices.Equal(n.attempts, []string{"ipv4://127.0.0.1:12346"}) {
		t.Fatal("unexpected dial attempts", n.attempts)
	}

	// A direct retry must not switch to the local upstream when the new address is unusable.
	n.upstream = n.CreateEndpoint(9, n.GetHostname(), n.GetPid())
	n.available = map[bt.BusIdType]bool{9: true}
	c.discovery.RemoveNode(current)
	c.OnDiscoveryEvent(etcdcli.WatchDelete, current)
	other := newRegressionDiscovery(2, "another-host", "ipv4://127.0.0.1:12347")
	c.discovery.AddNode(other)
	c.OnDiscoveryEvent(etcdcli.WatchPut, other)
	if info := c.GetConnectionHandleDebugInfo(2); h.IsReady() || info.ProxyBusID != 0 || info.TimerHandleExpired {
		t.Fatal("direct retry switched to a proxy or lost its deadline", info)
	}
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
		c.GetBusNode().Proc(time.Now())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("custom command deadlocked while reentering connector APIs")
	}
	if commandCode != ec.EN_ATBUS_ERR_SUCCESS {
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
	c.DrainEvents(deadline)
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
	c.DrainEvents(time.Now())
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

func TestCommandAddressPriority(t *testing.T) {
	// Preserve the original address and choose the first candidate on ties.
	for _, tt := range []struct {
		name   string
		listen []string
		want   string
	}{
		{"empty", nil, ""},
		{"dns fallback", []string{"other://a", "dns://b"}, "dns://b"},
		{"ipv4 over dns", []string{"dns://a", "ipv4://b"}, "ipv4://b"},
		{"ipv6 first", []string{"ipv4://a", "IPv6://b", "atcp://c"}, "IPv6://b"},
		{"atcp first", []string{"atcp://a", "ipv6://b"}, "atcp://a"},
		{"local first", []string{"atcp://a", "pipe://b", "unix://c"}, "pipe://b"},
		{"unix over ipv6", []string{"ipv6://a", "unix://b"}, "unix://b"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := commandAddress(tt.listen); got != tt.want {
				t.Fatalf("commandAddress(%q) = %q, want %q", tt.listen, got, tt.want)
			}
		})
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
