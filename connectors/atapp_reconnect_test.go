package connectors

import (
	"slices"
	"testing"
	"time"

	"maps"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	bus "github.com/atframework/libatbus-go"
	ec "github.com/atframework/libatbus-go/error_code"
	bt "github.com/atframework/libatbus-go/types"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The two logical routes share one physical peer even if discovery has not arrived yet.
func TestSharedProxyReconnectBudget(t *testing.T) {
	c := ConnectorAtbus{dials: make(map[uint64]*busDial)}
	first, second := new(busRoute), new(busRoute)
	h1, h2 := &ConnectionHandle{TargetID: 11}, &ConnectionHandle{TargetID: 12}
	d := c.bind(first, h1, 7)
	if c.bind(second, h2, 7) != d || d.users != 2 {
		t.Fatal("separate dial budget")
	}
	conf := &pb.AtbusConfigure{ReconnectStartInterval: durationpb.New(time.Second), ReconnectMaxInterval: durationpb.New(3 * time.Second), ReconnectMaxTryTimes: 4}
	base := time.Unix(100, 0)
	var attempts []int
	for sec := 0; sec <= 9; sec++ {
		for _, route := range []*busRoute{first, second} {
			code := route.dial.retry(base.Add(time.Duration(sec)*time.Second), conf, func() { attempts = append(attempts, sec) })
			if (code == NoConnection) != (sec >= 9) {
				t.Fatalf("second %d, code %v", sec, code)
			}
		}
	}
	if !slices.Equal(attempts, []int{0, 1, 3, 6}) {
		t.Fatal(attempts)
	}
	c.bind(first, h1, 8)
	if d.users != 1 || second.proxy != 7 {
		t.Fatal("switching one target detached its sibling")
	}
	c.unbind(first)
	c.unbind(second)
	if len(c.dials) != 0 {
		t.Fatal("unreferenced physical peer retained")
	}
}

func TestTopologyGraceAndCommandLimit(t *testing.T) {
	if expiredAt(time.Time{}, time.Now()) || !expiredAt(time.Unix(2, 0), time.Unix(2, 0)) {
		t.Fatal("grace boundary")
	}
	got := limitCommandResponse([]string{"abcd", "efgh", "last"}, 23)
	if len(got) != 3 || got[0] != "abcd" || got[1] != "efg" || got[2] != "Response message size 12 is greater than size limit 23, some data will be truncated." {
		t.Fatal(got)
	}
	n := etcdcli.NewEtcdDiscoveryNode()
	var bus ConnectorAtbus
	bus.UpdateDiscovery(n)
	if (*ConnectorLoopback)(nil).GetAddressType("loopback://self") != AddressDuplex|AddressLocalProcess|AddressLocalHost {
		t.Fatal("loopback flags")
	}
}

// Use the real libatbus topology registry and control only physical reachability and time.
type topologyTestNode struct {
	bus.Node
	available map[bt.BusIdType]bool
}

func (n topologyTestNode) IsEndpointAvailable(id bt.BusIdType) bool { return n.available[id] }
func (n topologyTestNode) Proc(time.Time) (int32, bt.ErrorType)     { return 0, ec.EN_ATBUS_ERR_SUCCESS }
func TestReparentThenExpireSharedPhysicalPeer(t *testing.T) {
	real, rc := bus.CreateNode(1, nil)
	if rc != ec.EN_ATBUS_ERR_SUCCESS {
		t.Fatal(rc)
	}
	node := topologyTestNode{Node: real, available: map[bt.BusIdType]bool{2: true}}
	c := ConnectorAtbus{node: node, conf: &pb.AtappConfigure{Bus: &pb.AtbusConfigure{LostTopologyTimeout: durationpb.New(time.Second)}}, routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	defer c.Close()
	put := func(id, up uint64) { c.UpdateTopology(etcdcli.WatchPut, &pb.AtappTopologyInfo{Id: id, UpstreamId: up}) }
	put(1, 0)
	put(2, 1)
	put(3, 1)
	put(4, 2)
	put(5, 2)
	add := func(id uint64) *ConnectionHandle {
		n := etcdcli.NewEtcdDiscoveryNode()
		n.CopyFrom(&pb.AtappDiscovery{Id: id, Hostname: real.GetHostname()}, etcdcli.EtcdDataVersion{}, 1)
		ep := NewEndpoint(time.Second, 0, 0, nil)
		h := &ConnectionHandle{Connector: &c, TargetID: id}
		if code, ok := c.OnStartConnect(n, ep, "ipv4://127.0.0.1:1", h); code != OK || !ok {
			t.Fatal(id, code)
		}
		ep.AddConnectionHandle(h)
		return h
	}
	a, b := add(4), add(5)
	if d := c.GetConnectionHandleDebugInfo(2); !d.Exists || d.ProxyForCount != 2 || !c.IsConnectionHandleReady(4) || c.GetConnectionHandleProxyBusID(5) != 2 {
		t.Fatal(d)
	}
	c.SetHandleUnreadyByBusID(2)
	if c.IsConnectionHandleReady(5) || c.GetConnectionHandleReconnectRetryTimes(2) != 1 {
		t.Fatal(c.GetConnectionHandleDebugInfo(2))
	}
	c.SetHandleReadyByBusID(2)
	if !c.IsConnectionHandleReady(5) || c.GetConnectionHandleReconnectRetryTimes(2) != 0 {
		t.Fatal(c.GetConnectionHandleDebugInfo(2))
	}

	if c.routes[a].proxy != 2 || c.routes[b].dial != c.routes[a].dial || !a.IsReady() || !b.IsReady() {
		t.Fatal("initial shared downstream")
	}
	put(4, 3)
	c.DrainEvents(time.Now())
	if a.IsReady() || !b.IsReady() || c.routes[a].proxy != 3 {
		t.Fatal("reparent changed sibling readiness")
	}
	node.available[3] = true
	c.enqueue(BusEvent{EndpointEvent: "app_connected", PeerID: 3})
	c.DrainEvents(time.Now())
	if !a.IsReady() {
		t.Fatal("replacement next hop unavailable")
	}
	c.UpdateTopology(etcdcli.WatchDelete, &pb.AtappTopologyInfo{Id: 3})
	deadline := c.GetConnectionHandleDebugInfo(3).LostTopologyTimeout
	put(3, 1)
	c.DrainEvents(deadline)
	if !a.IsReady() || a.IsClosing() {
		t.Fatal("return before grace did not cancel expiry")
	}
	put(4, 3)
	put(5, 3)
	c.DrainEvents(time.Now())
	c.UpdateTopology(etcdcli.WatchDelete, &pb.AtappTopologyInfo{Id: 3})
	deadline = c.GetConnectionHandleDebugInfo(3).LostTopologyTimeout
	c.DrainEvents(deadline.Add(-time.Millisecond))
	if a.IsClosing() || b.IsClosing() {
		t.Fatal("removed before grace expired")
	}
	c.DrainEvents(deadline)
	if !a.IsClosing() || !b.IsClosing() || a.GetEndpoint() != nil || b.GetEndpoint() != nil || len(c.dials) != 0 || len(c.routes) != 0 {
		t.Fatal("expiry left a dependent bound")
	}
}

func TestTopologyReparentWhileOldProxyLost(t *testing.T) {
	node := topologyTestNode{Node: newRegressionNode(t, 1), available: map[bt.BusIdType]bool{2: true, 3: true}}
	c := ConnectorAtbus{node: node, conf: &pb.AtappConfigure{}, routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	defer c.Close()
	put := func(id, up uint64) {
		c.UpdateTopology(etcdcli.WatchPut, &pb.AtappTopologyInfo{Id: id, UpstreamId: up})
	}
	put(2, 1)
	put(3, 1)
	put(4, 2)
	add := func(id uint64) *ConnectionHandle {
		h := NewConnectionHandle(&c, id)
		if code, ok := c.OnStartConnect(newRegressionDiscovery(id, "remote"), nil, "", h); code != OK || !ok {
			t.Fatal(id, code)
		}
		return h
	}
	a, b := add(4), add(4)
	if got := c.GetConnectionHandleDebugInfo(2).ProxyForCount; got != 1 {
		t.Errorf("one target with two handles counted as %d targets", got)
	}
	a.Close()
	if c.GetConnectionHandleDebugInfo(2).ProxyForCount != 1 {
		t.Fatal("closing one handle removed the other binding")
	}
	c.UpdateTopology(etcdcli.WatchDelete, &pb.AtappTopologyInfo{Id: 2})
	deadline := c.GetConnectionHandleDebugInfo(2).LostTopologyTimeout
	if deadline.IsZero() {
		t.Fatal("missing grace period")
	}
	put(4, 3)
	if !b.IsReady() || c.GetConnectionHandleProxyBusID(4) != 3 || c.GetConnectionHandleDebugInfo(2).ProxyForCount != 0 {
		t.Fatal("target remained bound to the lost proxy", c.GetConnectionHandleDebugInfo(4))
	}
	c.DrainEvents(deadline)
	if b.IsClosing() || !b.IsReady() || c.GetConnectionHandleDebugInfo(3).ProxyForCount != 1 {
		t.Fatal("old proxy expiry affected the new binding")
	}
}

func TestProxyReadyPropagatesAcrossLevels(t *testing.T) {
	node := topologyTestNode{Node: newRegressionNode(t, 1), available: map[bt.BusIdType]bool{2: true}}
	c := ConnectorAtbus{node: node, conf: &pb.AtappConfigure{}, routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	defer c.Close()
	put := func(id, up uint64) {
		c.UpdateTopology(etcdcli.WatchPut, &pb.AtappTopologyInfo{Id: id, UpstreamId: up})
	}
	put(2, 1)
	put(3, 2)
	put(5, 1)
	put(4, 5)
	attach := func(id uint64) *ConnectionHandle {
		h := NewConnectionHandle(&c, id)
		if code, ok := c.OnStartConnect(newRegressionDiscovery(id, "remote"), nil, "", h); code != OK || !ok {
			t.Fatal(id, code)
		}
		return h
	}
	root, middle, leaf := attach(2), attach(3), attach(4)
	put(4, 3)
	if c.GetConnectionHandleProxyBusID(4) != 3 || !leaf.IsReady() {
		t.Fatal("did not bind to the ready intermediate peer")
	}
	c.SetHandleUnreadyByBusID(2)
	if root.IsReady() || middle.IsReady() || leaf.IsReady() {
		t.Fatal("disconnect did not reach all descendants")
	}
	c.SetHandleReadyByBusID(2)
	if !root.IsReady() || !middle.IsReady() || !leaf.IsReady() {
		t.Fatal("ready event did not reach all descendants")
	}
	c.RemoveTopologyPeer(2)
	c.DrainEvents(c.GetConnectionHandleDebugInfo(2).LostTopologyTimeout)
	if !root.IsClosing() || !middle.IsClosing() || !leaf.IsClosing() || len(c.peers) != 0 {
		t.Fatal("proxy timeout left downstream routes")
	}
}

func TestTopologyReparentProxyWithoutAppHandle(t *testing.T) {
	node := topologyTestNode{Node: newRegressionNode(t, 1), available: map[bt.BusIdType]bool{3: true}}
	c := ConnectorAtbus{node: node, conf: &pb.AtappConfigure{}, routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	defer c.Close()
	c.UpdateTopologyPeer(2, 1, nil)
	c.UpdateTopologyPeer(3, 1, nil)
	c.UpdateTopologyPeer(4, 2, nil)
	h := NewConnectionHandle(&c, 4)
	if code, ok := c.OnStartConnect(newRegressionDiscovery(4, "remote"), nil, "", h); code != OK || !ok || h.IsReady() {
		t.Fatal("expected to wait for proxy 2", code)
	}
	c.UpdateTopologyPeer(2, 3, nil)
	c.DrainEvents(time.Now())
	if !h.IsReady() || c.GetConnectionHandleProxyBusID(4) != 3 {
		t.Fatal("proxy-only peer did not refresh the downstream path", c.GetConnectionHandleDebugInfo(4))
	}

	target := newRegressionDiscovery(4, "remote")
	c.OnDiscoveryEvent(etcdcli.WatchDelete, target)
	c.UpdateTopologyPeer(4, 0, nil)
	if info := c.GetConnectionHandleDebugInfo(4); h.IsReady() || info.ProxyBusID != 0 || info.Flags&HandleFlagWaitingDiscovery == 0 || info.TimerHandleExpired {
		t.Fatal("detached route lost its discovery wait or retry timer", info)
	}
	node.available[4] = true
	c.OnDiscoveryEvent(etcdcli.WatchPut, target)
	if !h.IsReady() || !c.GetConnectionHandleDebugInfo(4).TimerHandleExpired {
		t.Fatal("target discovery did not resume the detached route")
	}
}

func TestClosingProxyDetachesDescendants(t *testing.T) {
	c := ConnectorAtbus{routes: map[*ConnectionHandle]*busRoute{}, dials: map[uint64]*busDial{}}
	attach := func(id, proxy uint64) *ConnectionHandle {
		ep := NewEndpoint(time.Second, 0, 0, nil)
		h := &ConnectionHandle{Connector: &c, TargetID: id}
		r := &busRoute{}
		c.routes[h] = r
		c.track(id, h, r)
		c.bind(r, h, proxy)
		ep.AddConnectionHandle(h)
		h.SetReady(true)
		return h
	}
	root := attach(2, 2)
	a := attach(3, 2)
	b := attach(4, 2)
	root.Close()
	root.Close()
	if !a.IsClosing() || !b.IsClosing() || a.GetEndpoint() != nil || b.GetEndpoint() != nil || len(c.routes) != 0 || len(c.dials) != 0 {
		t.Fatal("proxy retained dependent connections")
	}
}

type reloadPeer struct {
	bt.Endpoint
	labels   map[string]string
	gateways []bt.Gateway
}

func (p *reloadPeer) Reload(_, _ string, labels map[string]string, gateways []bt.Gateway) {
	p.labels, p.gateways = labels, gateways
}

type reloadNode struct {
	bus.Node
	peer *reloadPeer
}

func (n reloadNode) GetEndpoint(id bt.BusIdType) bt.Endpoint {
	if id == 2 {
		return n.peer
	}
	return n.Node.GetEndpoint(id)
}

func TestReloadInheritedLabelsOnConnectedPeer(t *testing.T) {
	real, rc := bus.CreateNode(1, nil)
	if rc != ec.EN_ATBUS_ERR_SUCCESS {
		t.Fatal(rc)
	}
	labels := map[string]string{"region": "west", "role": "proxy"}
	conf := &pb.AtappConfigure{Bus: &pb.AtbusConfigure{InheritedLabels: []string{"region"}}}
	peer := new(reloadPeer)
	c := ConnectorAtbus{node: reloadNode{real, peer}, conf: conf, discovery: &etcdcli.EtcdDiscoverySet{}}
	defer c.Close()
	n := etcdcli.NewEtcdDiscoveryNode()
	n.CopyFrom(&pb.AtappDiscovery{Id: 2, Metadata: &pb.AtappMetadata{Labels: labels}, Gateways: []*pb.AtappGateway{{Address: "ipv4://127.0.0.1:3", MatchLabels: labels}}}, etcdcli.EtcdDataVersion{ModifyRevision: 9}, 1)
	c.discovery.AddNode(n)
	c.UpdateDiscovery(n)
	if !maps.Equal(peer.labels, map[string]string{"region": "west"}) {
		t.Fatal(peer.labels)
	}
	next := conf.Clone()
	next.Bus.InheritedLabels = []string{"role"}
	if err := c.Reload(next); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"role": "proxy"}
	if !maps.Equal(peer.labels, want) || len(peer.gateways) != 1 || !maps.Equal(peer.gateways[0].MatchLabels, want) {
		t.Fatal(peer.labels, peer.gateways)
	}
	// Empty gateway entries leave the listen address as the only usable advertisement.
	info := n.GetDiscoveryInfo().ToMessage()
	info.Gateways[0].Address = ""
	info.Listen = []string{"ipv4://127.0.0.1:4"}
	info.Metadata.Scope = "internal"
	c.reloadPeerEndpoint(peer, info.AsReadonly())
	if len(peer.gateways) != 1 || peer.gateways[0].Address != info.Listen[0] || peer.gateways[0].MatchScope != "internal" {
		t.Fatal("missing listen fallback", peer.gateways)
	}
}
