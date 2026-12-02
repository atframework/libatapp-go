package connectors

import (
	"context"
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	app "github.com/atframework/libatapp-go/types"
	bus "github.com/atframework/libatbus-go"
	util "github.com/atframework/libatbus-go/channel/utility"
	ec "github.com/atframework/libatbus-go/error_code"
	wire "github.com/atframework/libatbus-go/protocol"
	bt "github.com/atframework/libatbus-go/types"
)

type busRoute struct {
	address   string
	endpoint  *Endpoint
	proxy     uint64
	lostUntil time.Time
	dial      *busDial
}

// Retries belong to the physical peer; every logical route through it observes the same deadline.
type busDial struct {
	id                    uint64
	users                 int
	next, lostUntil       time.Time
	tries                 uint32
	waiting, disconnected bool
	activeTarget          bool
}
type BusEvent struct {
	Message       app.Message
	Result        Code
	Response      bool
	EndpointEvent string
	PeerID        uint64
}
type ConnectorAtbus struct {
	topologyChanged atomic.Bool
	discovery       *etcdcli.EtcdDiscoverySet
	command         func([]string) ([]string, Code)
	mu              sync.Mutex
	node            bus.Node
	conf            *pb.AtappConfigure
	routes          map[*ConnectionHandle]*busRoute
	dials           map[uint64]*busDial
	policy          bt.TopologyPolicyRule
	eventMu         sync.Mutex
	events          []BusEvent
}

func stringSet(ss []string) map[string]struct{} {
	m := make(map[string]struct{}, len(ss))
	for _, s := range ss {
		m[s] = struct{}{}
	}
	return m
}
func (*ConnectorAtbus) Name() string { return "atapp::connector.atbus" }
func (c *ConnectorAtbus) GetSupportProtocols() []string {
	return []string{"mem", "shm", "unix", "pipe", "ipv4", "ipv6", "atcp", "dns"}
}
func inherited(labels map[string]string, keys []string) map[string]string {
	out := map[string]string{}
	for _, k := range keys {
		if v := labels[k]; v != "" {
			out[k] = v
		}
	}
	return out
}
func busGateways(gateways []*pb.AtappGateway, keys []string) []bt.Gateway {
	var out []bt.Gateway
	for _, g := range gateways {
		if g.GetAddress() == "" {
			continue
		}
		out = append(out, bt.Gateway{Address: g.Address, MatchScope: g.MatchScope, MatchHosts: stringSet(g.MatchHosts), MatchNamespaces: stringSet(g.MatchNamespaces), MatchLabels: inherited(g.MatchLabels, keys)})
	}
	return out
}
func nodeConfig(ctx context.Context, conf *pb.AtappConfigure) bt.NodeConfigure {
	var cfg bt.NodeConfigure
	bt.SetDefaultNodeConfigure(&cfg)
	b := conf.GetBus()
	cfg.EventLoopContext = ctx
	cfg.UpstreamAddress = b.GetProxy()
	cfg.TopologyLabels = maps.Clone(b.GetTopology().GetData().GetLabel())
	cfg.LoopTimes = b.GetLoopTimes()
	cfg.TTL = b.GetTtl()
	cfg.BackLog = b.GetBacklog()
	cfg.Scope = conf.GetMetadata().GetScope()
	cfg.NamespaceName = conf.GetMetadata().GetNamespaceName()
	cfg.NodeLabels = inherited(conf.GetMetadata().GetLabels(), b.GetInheritedLabels())
	cfg.Gateway = busGateways(b.GetGateways(), b.GetInheritedLabels())
	cfg.FirstIdleTimeout = b.GetFirstIdleTimeout().AsDuration()
	cfg.PingInterval = b.GetPingInterval().AsDuration()
	cfg.RetryInterval = b.GetRetryInterval().AsDuration()
	cfg.MaxRetryInterval = b.GetReconnectMaxInterval().AsDuration()
	cfg.FaultTolerant = uint32(b.GetFaultTolerant())
	cfg.AccessTokenMaxNumber = uint32(b.GetAccessTokenMaxNumber())
	for _, token := range b.GetAccessTokens() {
		cfg.AccessTokens = append(cfg.AccessTokens, []byte(token))
	}
	cfg.OverwriteListenPath = b.GetOverwriteListenPath()
	cfg.MessageSize = b.GetMessageSize()
	cfg.RecvBufferSize = b.GetReceiveBufferSize()
	cfg.SendBufferSize = b.GetSendBufferSize()
	cfg.SendBufferNumber = b.GetSendBufferNumber()
	if crypto := b.GetCrypto(); crypto != nil {
		cfg.CryptoKeyExchangeType = wire.ATBUS_CRYPTO_KEY_EXCHANGE_TYPE(crypto.KeyExchangeType)
		cfg.CryptoKeyRefreshInterval = crypto.GetKeyRefreshInterval().AsDuration()
		cfg.CryptoAllowAlgorithms = nil
		for _, a := range crypto.Algorithm {
			cfg.CryptoAllowAlgorithms = append(cfg.CryptoAllowAlgorithms, wire.ATBUS_CRYPTO_ALGORITHM_TYPE(a))
		}
	}
	if comp := b.GetCompression(); comp != nil {
		cfg.CompressionLevel = wire.ATBUS_COMPRESSION_LEVEL(comp.Level)
		cfg.CompressionAllowAlgorithms = nil
		for _, a := range comp.Algorithm {
			cfg.CompressionAllowAlgorithms = append(cfg.CompressionAllowAlgorithms, wire.ATBUS_COMPRESSION_ALGORITHM_TYPE(a))
		}
	}
	return cfg
}
func (c *ConnectorAtbus) Start(ctx context.Context, id uint64, conf *pb.AtappConfigure) error {
	return c.StartWithListener(ctx, id, conf, c.OnStartListen)
}

func (c *ConnectorAtbus) StartWithListener(ctx context.Context, id uint64, conf *pb.AtappConfigure, listen func(string) Code) error {
	if err := c.initNode(ctx, id, conf); err != nil {
		return err
	}
	var ret Code
	for _, addr := range conf.GetBus().GetListen() {
		code := listen(addr)
		if code < 0 && (runtime.GOOS != "windows" || code != Code(ec.EN_ATBUS_ERR_SHM_GET_FAILED)) {
			ret = code
		}
	}
	if ret == OK {
		c.mu.Lock()
		if c.node == nil {
			ret = NotInitialized
		} else {
			ret = Code(c.node.Start())
		}
		c.mu.Unlock()
	}
	if ret != OK {
		c.Close()
	}
	return ret.Err()
}

func (c *ConnectorAtbus) OnStartListen(addr string) Code {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return Code(-1101)
	}
	return Code(c.node.Listen(addr))
}

func (c *ConnectorAtbus) initNode(ctx context.Context, id uint64, conf *pb.AtappConfigure) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg := nodeConfig(ctx, conf)
	n, code := bus.CreateNode(bt.BusIdType(id), &cfg)
	if code != 0 {
		return Code(code)
	}

	n.SetEventHandleOnCustomCommandRequest(func(_ bt.Node, _ bt.Endpoint, _ bt.Connection, _ bt.BusIdType, argv [][]byte) (bt.ErrorType, [][]byte) {
		if c.command == nil {
			return bt.ErrorType(-1), nil
		}
		args := make([]string, len(argv))
		for i, s := range argv {
			args[i] = string(s)
		}
		out, code := c.command(args)
		out = limitCommandResponse(out, uint64(n.GetConfigure().MessageSize))
		response := make([][]byte, len(out))
		for i, s := range out {
			response[i] = []byte(s)
		}
		return bt.ErrorType(code), response
	})
	n.SetEventHandleOnAddEndpoint(func(_ bt.Node, ep bt.Endpoint, status bt.ErrorType) bt.ErrorType {
		if ep != nil {
			if status == 0 && c.discovery != nil {
				if n := c.discovery.GetNodeByID(uint64(ep.GetId())); n != nil {
					c.reloadPeerEndpoint(ep, n.GetDiscoveryInfo())
				}
			}
			c.enqueue(BusEvent{EndpointEvent: "app_connected", PeerID: uint64(ep.GetId()), Result: Code(status)})
		}
		return 0
	})
	n.SetEventHandleOnRemoveEndpoint(func(_ bt.Node, ep bt.Endpoint, status bt.ErrorType) bt.ErrorType {
		if ep != nil {
			id := uint64(ep.GetId())
			if d := c.dials[id]; d != nil {
				d.disconnected = true
				for h, r := range c.routes {
					if r.dial == d {
						h.SetReady(false)
					}
				}
			}
			c.enqueue(BusEvent{EndpointEvent: "app_disconnected", PeerID: id, Result: Code(status)})
		}
		return 0
	})
	n.SetEventHandleOnTopologyUpdateUpstream(func(_ bt.Node, _, _ bt.TopologyPeer, _ *bt.TopologyData) bt.ErrorType {
		c.topologyChanged.Store(true)
		return 0
	})
	n.SetEventHandleOnForwardRequest(func(_ bt.Node, _ bt.Endpoint, _ bt.Connection, m *bt.Message, data []byte) bt.ErrorType {
		head := m.GetHead()
		c.enqueue(BusEvent{Message: app.Message{Type: head.GetType(), Sequence: head.GetSequence(), Data: slices.Clone(data), DirectSourceID: head.GetSourceBusId(), SourceId: m.GetBody().GetDataTransformReq().GetFrom()}})
		return 0
	})
	n.SetEventHandleOnForwardResponse(func(_ bt.Node, _ bt.Endpoint, _ bt.Connection, m *bt.Message) bt.ErrorType {
		head := m.GetHead()
		response := m.GetBody().GetDataTransformRsp()
		c.OnReceiveForwardResponse(head.GetSourceBusId(), response.GetFrom(), head.GetType(), head.GetSequence(), Code(head.GetResultCode()), response.GetContent(), nil)
		return 0
	})
	c.node = n
	c.conf = conf.Clone()
	c.routes = make(map[*ConnectionHandle]*busRoute)
	c.dials = make(map[uint64]*busDial)
	c.policy = topologyPolicy(conf)
	return nil
}
func (c *ConnectorAtbus) enqueue(event BusEvent) {
	c.eventMu.Lock()
	c.events = append(c.events, event)
	c.eventMu.Unlock()
}
func (c *ConnectorAtbus) Info() (listen []string, upstream uint64, active bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return
	}
	for _, a := range c.node.GetListenList() {
		listen = append(listen, a.GetAddress())
	}
	if up := c.node.GetUpstreamEndpoint(); up != nil {
		upstream = uint64(up.GetId())
	}
	return listen, upstream, true
}
func (c *ConnectorAtbus) UpdateTopology(t etcdcli.EtcdWatchEvent, p *pb.AtappTopologyInfo) {
	if p == nil || p.Id == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return
	}
	r := c.node.GetTopologyRegistry()
	if t == etcdcli.WatchDelete {
		r.RemovePeer(bt.BusIdType(p.Id))
	} else {
		r.UpdatePeer(bt.BusIdType(p.Id), bt.BusIdType(p.UpstreamId), &bt.TopologyData{Pid: p.Pid, Hostname: p.Hostname, Labels: maps.Clone(p.GetData().GetLabel())})
	}
	c.updateRouteTopology(p.Id, t == etcdcli.WatchDelete)
}
func (c *ConnectorAtbus) RemoveTopologyPeer(id uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updateRouteTopology(id, true)
}

// UpdateTopologyPeer is called after the bus topology registry has applied the peer change.
func (c *ConnectorAtbus) UpdateTopologyPeer(id, upstream uint64, data *bt.TopologyData) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updateRouteTopology(id, false)
}
func (c *ConnectorAtbus) updateRouteTopology(id uint64, removed bool) {
	now := time.Now()
	var grace time.Time
	if removed {
		delay := c.conf.GetBus().GetLostTopologyTimeout().AsDuration()
		if delay <= 0 {
			delay = 120 * time.Second
		}
		grace = now.Add(delay)
	}
	if d := c.dials[id]; d != nil && (grace.IsZero() || d.lostUntil.IsZero()) {
		d.lostUntil = grace
	}
	for h, route := range c.routes {
		if h.TargetID == id && (grace.IsZero() || route.lostUntil.IsZero()) {
			route.lostUntil = grace
			if !removed && c.node != nil {
				c.connect(h, route, now)
			}
		}
	}
}

func topologyPolicy(conf *pb.AtappConfigure) bt.TopologyPolicyRule {
	rule := conf.GetBus().GetTopology().GetRule()
	policy := bt.TopologyPolicyRule{RequireSameProcess: rule.GetRequireSameProcess(), RequireSameHostName: rule.GetRequireSameHost(), RequireLabelValues: map[string]map[string]struct{}{}}
	for key, values := range rule.GetMatchLabel() {
		policy.RequireLabelValues[key] = stringSet(values.GetValue())
	}
	return policy
}

func (c *ConnectorAtbus) unbind(r *busRoute) {
	if r == nil || r.dial == nil {
		return
	}
	d := r.dial
	r.dial = nil
	d.users--
	if d.users == 0 {
		delete(c.dials, d.id)
		if c.node != nil && !d.activeTarget {
			up := c.node.GetUpstreamEndpoint()
			if (up == nil || uint64(up.GetId()) != d.id) && c.node.GetEndpoint(bt.BusIdType(d.id)) != nil {
				c.node.Disconnect(bt.BusIdType(d.id))
			}
		}
	}
}

func (c *ConnectorAtbus) bind(r *busRoute, h *ConnectionHandle, id uint64) *busDial {
	if r.dial == nil || r.dial.id != id {
		c.unbind(r)
		d := c.dials[id]
		if d == nil {
			d = &busDial{id: id}
			c.dials[id] = d
		}
		d.users++
		r.dial = d
	}
	r.proxy = id
	if h.TargetID == id {
		r.dial.activeTarget = true
		r.proxy = 0
	}
	return r.dial
}

func (d *busDial) retry(now time.Time, b *pb.AtbusConfigure, connect func()) Code {
	if now.Before(d.next) {
		return OK
	}
	if maxTries := b.GetReconnectMaxTryTimes(); maxTries > 0 && d.tries >= maxTries {
		return NoConnection
	}
	delay := b.GetReconnectStartInterval().AsDuration()
	if delay <= 0 {
		delay = 8 * time.Second
	}
	limit := b.GetReconnectMaxInterval().AsDuration()
	if limit <= 0 {
		limit = 60 * time.Second
	}
	for i := uint32(0); i < d.tries && delay < limit; i++ {
		delay += min(delay, limit-delay)
	}
	d.next = now.Add(delay)
	if d.tries < ^uint32(0) {
		d.tries++
	}
	connect()
	return OK
}

func (c *ConnectorAtbus) via(h *ConnectionHandle, r *busRoute, id bt.BusIdType, active bool, now time.Time) Code {
	d := c.bind(r, h, uint64(id))
	if c.node.IsEndpointAvailable(id) {
		h.SetReady(true)
		d.tries = 0
		d.next = time.Time{}
		d.waiting = false
		d.disconnected = false
		return OK
	}
	h.SetReady(false)
	if !active || !d.lostUntil.IsZero() {
		if d.disconnected {
			return d.retry(now, c.conf.GetBus(), func() {})
		}
		return OK
	}
	return d.retry(now, c.conf.GetBus(), func() {
		addr := r.address
		if c.discovery != nil {
			info := c.discovery.GetNodeByID(uint64(id))
			d.waiting = info == nil
			if info == nil {
				return
			}
			addr = c.ingressAddress(info)
		}
		if addr != "" {
			c.node.Connect(addr)
		}
	})
}

func (c *ConnectorAtbus) connect(h *ConnectionHandle, r *busRoute, now time.Time) Code {
	n := c.node
	id := bt.BusIdType(h.TargetID)
	if id == 0 {
		return InvalidID
	}
	if id == n.GetId() {
		c.bind(r, h, uint64(id))
		h.SetReady(true)
		return OK
	}
	if n.IsEndpointAvailable(id) {
		return c.via(h, r, id, false, now)
	}
	// Keep a previously selected physical peer while its topology is in the grace period.
	if r.dial != nil && (!r.lostUntil.IsZero() || !r.dial.lostUntil.IsZero()) {
		return c.via(h, r, bt.BusIdType(r.dial.id), false, now)
	}
	relation, nextHop := n.GetTopologyRelation(id)
	rule := c.conf.GetBus().GetTopology().GetRule()
	switch relation {
	case bt.TopologyRelationType_ImmediateUpstream, bt.TopologyRelationType_TransitiveUpstream, bt.TopologyRelationType_ImmediateDownstream, bt.TopologyRelationType_TransitiveDownstream:
		if nextHop != nil {
			return c.via(h, r, nextHop.GetBusId(), false, now)
		}
	case bt.TopologyRelationType_SameUpstreamPeer, bt.TopologyRelationType_OtherUpstreamPeer, bt.TopologyRelationType_Invalid:
		if rule.GetAllowDirectConnection() && (!rule.GetRequireSameUpstream() || relation == bt.TopologyRelationType_SameUpstreamPeer) {
			reg := n.GetTopologyRegistry()
			p := reg.GetPeer(id)
			if p == nil {
				if relation != bt.TopologyRelationType_Invalid {
					return TopologyUnknown
				}
				return c.via(h, r, id, true, now)
			}
			self := reg.GetPeer(n.GetId())
			seen := map[bt.BusIdType]bool{}
			for ; p != nil; p = p.GetUpstream() {
				pid := p.GetBusId()
				if seen[pid] || pid == n.GetId() {
					break
				}
				seen[pid] = true
				if self != nil && reg.CheckPolicy(&c.policy, self.GetTopologyData(), p.GetTopologyData()) {
					// Skip an advertised ancestor with no gateway available to this app.
					if !n.IsEndpointAvailable(pid) && c.discovery != nil {
						if info := c.discovery.GetNodeByID(uint64(pid)); info != nil && c.ingressAddress(info) == "" {
							continue
						}
					}
					return c.via(h, r, pid, true, now)
				}
			}
		}
	}
	if up := n.GetUpstreamEndpoint(); up != nil {
		return c.via(h, r, up.GetId(), false, now)
	}
	if r.dial != nil && r.dial.disconnected {
		return c.via(h, r, bt.BusIdType(r.dial.id), false, now)
	}
	h.SetReady(false)
	return NoAvailableAddress
}
func (c *ConnectorAtbus) SetDiscoverySet(set *etcdcli.EtcdDiscoverySet) {
	c.mu.Lock()
	c.discovery = set
	c.mu.Unlock()
}

func checkAddressConnectable(addr, hostname string, info *pb.AtappDiscovery) bool {
	return !util.IsSimplexAddress(addr) && (!util.IsLocalProcessAddress(addr) || info.GetPid() == int32(os.Getpid())) && (!util.IsLocalHostAddress(addr) || info.GetHostname() == hostname)
}
func CheckAddressConnectable(addr string, n *etcdcli.EtcdDiscoveryNode) bool {
	return n != nil && checkAddressConnectable(addr, bus.NewNode().GetHostname(), n.GetDiscoveryInfo())
}

func (c *ConnectorAtbus) ingressAddress(n *etcdcli.EtcdDiscoveryNode) string {
	info := n.GetDiscoveryInfo()
	n.ResetIngressIndex()
	for range n.GetIngressSize() {
		g := n.NextIngressGateway()
		if !MatchGateway(g, c.node.GetHostname(), c.conf.GetMetadata()) || !checkAddressConnectable(g.Address, c.node.GetHostname(), info) {
			continue
		}
		return g.Address
	}
	return ""
}

func (c *ConnectorAtbus) OnStartConnect(discovery *etcdcli.EtcdDiscoveryNode, ep *Endpoint, addr string, h *ConnectionHandle) (Code, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return NotInitialized, false
	}
	if discovery == nil {
		return Code(-1), false
	}
	info := discovery.GetDiscoveryInfo()
	if !checkAddressConnectable(addr, c.node.GetHostname(), info) {
		return TryNext, false
	}
	r := &busRoute{address: addr, endpoint: ep}
	now := time.Now()
	code := c.connect(h, r, now)
	if code == OK && c.node.GetTopologyRegistry().GetPeer(bt.BusIdType(h.TargetID)) == nil {
		delay := c.conf.GetBus().GetLostTopologyTimeout().AsDuration()
		if delay <= 0 {
			delay = 120 * time.Second
		}
		r.lostUntil = now.Add(delay)
		if r.dial != nil && r.dial.id == h.TargetID && r.dial.lostUntil.IsZero() {
			r.dial.lostUntil = r.lostUntil
		}
	}
	if code != OK && code != TopologyUnknown {
		c.unbind(r)
		return code, false
	}
	h.SetPrivateDataU64(h.TargetID)
	c.routes[h] = r
	return OK, true
}
func (c *ConnectorAtbus) OnCloseConnection(h *ConnectionHandle) {
	if h == nil {
		return
	}
	c.mu.Lock()
	pending := []*ConnectionHandle{h}
	var dependents []*ConnectionHandle
	for len(pending) > 0 {
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		route := c.routes[current]
		if route == nil {
			continue
		}
		delete(c.routes, current)
		c.unbind(route)
		current.SetReady(false)
		for child, r := range c.routes {
			if r.proxy == current.TargetID {
				pending = append(pending, child)
				dependents = append(dependents, child)
			}
		}
	}
	c.mu.Unlock()
	for _, child := range dependents {
		child.Close()
	}
}
func (c *ConnectorAtbus) OnSendForwardRequest(h *ConnectionHandle, msg *app.Message) Code {
	if h == nil {
		return NotInitialized
	}
	if msg == nil || h.TargetID == 0 {
		return InvalidID
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return NotInitialized
	}
	var opts bt.NodeSendDataOptions
	opts.SetSequence(msg.Sequence)
	err := c.node.SendDataWithOptions(bt.BusIdType(h.TargetID), msg.Type, msg.Data, &opts)
	msg.Sequence = opts.GetSequence()
	if Code(err) == NoConnection || Code(err) == InvalidID {
		h.SetReady(false)
		// Routes through this target share the failed physical connection.
		for dependent, r := range c.routes {
			if r.proxy == h.TargetID {
				dependent.SetReady(false)
			}
		}
	}
	return Code(err)
}
func expiredAt(at, now time.Time) bool { return !at.IsZero() && !now.Before(at) }

func (c *ConnectorAtbus) Process(now time.Time) []BusEvent {
	var expired map[*ConnectionHandle]*Endpoint
	c.mu.Lock()
	if c.node != nil {
		c.node.Proc(now)
		for h, r := range c.routes {
			if expiredAt(r.lostUntil, now) || r.dial != nil && expiredAt(r.dial.lostUntil, now) || c.connect(h, r, now) == NoConnection {
				h.SetReady(false)
				c.unbind(r)
				delete(c.routes, h)
				if expired == nil {
					expired = make(map[*ConnectionHandle]*Endpoint)
				}
				expired[h] = r.endpoint
			}
		}
	}
	c.mu.Unlock()
	for h, ep := range expired {
		if ep != nil {
			ep.RemoveConnectionHandle(h)
		}
	}
	c.eventMu.Lock()
	events := c.events
	c.events = nil
	c.eventMu.Unlock()
	return events
}
func (c *ConnectorAtbus) Close() {
	c.mu.Lock()
	if c.node != nil {
		c.node.Reset()
		c.node = nil
	}
	c.routes = nil
	c.dials = nil
	c.mu.Unlock()
	c.eventMu.Lock()
	c.events = nil
	c.eventMu.Unlock()
}

func (c *ConnectorAtbus) OnDiscoveryEvent(event etcdcli.EtcdWatchEvent, n *etcdcli.EtcdDiscoveryNode) {
	if event == etcdcli.WatchPut {
		c.UpdateDiscovery(n)
	}
}

func (c *ConnectorAtbus) UpdateDiscovery(n *etcdcli.EtcdDiscoveryNode) {
	if n == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return
	}
	info := n.GetDiscoveryInfo()
	if d := c.dials[info.Id]; d != nil && d.waiting {
		d.next = time.Time{}
		d.waiting = false
	}
	if ep := c.node.GetEndpoint(bt.BusIdType(info.Id)); ep != nil {
		c.reloadPeerEndpoint(ep, info)
	}
}

func (c *ConnectorAtbus) reloadPeerEndpoint(ep bt.Endpoint, info *pb.AtappDiscovery) {
	keys := c.conf.GetBus().GetInheritedLabels()
	gateways := busGateways(info.Gateways, keys)
	meta := info.Metadata
	if len(info.Gateways) == 0 {
		for _, addr := range info.Listen {
			if addr == "" {
				continue
			}
			g := bt.Gateway{Address: addr, MatchScope: meta.GetScope()}
			if ns := meta.GetNamespaceName(); ns != "" {
				g.MatchNamespaces = stringSet([]string{ns})
			}
			gateways = append(gateways, g)
		}
	}
	ep.Reload(meta.GetScope(), meta.GetNamespaceName(), inherited(meta.GetLabels(), keys), gateways)
}
func (c *ConnectorAtbus) Reload(conf *pb.AtappConfigure) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return nil
	}
	cfg := nodeConfig(c.node.GetConfigure().EventLoopContext, conf)
	if rc := c.node.ReloadCrypto(cfg.CryptoKeyExchangeType, cfg.CryptoKeyRefreshInterval, cfg.CryptoAllowAlgorithms); rc != 0 {
		return Code(rc)
	}
	if rc := c.node.ReloadCompression(cfg.CompressionAllowAlgorithms, cfg.CompressionLevel); rc != 0 {
		return Code(rc)
	}
	c.node.ReloadSelfEndpoint(cfg.Scope, cfg.NamespaceName, cfg.NodeLabels, cfg.Gateway)
	changed := !slices.Equal(c.conf.GetBus().GetInheritedLabels(), conf.GetBus().GetInheritedLabels())
	c.conf = conf.Clone()
	c.policy = topologyPolicy(conf)
	if changed && c.discovery != nil {
		for _, n := range c.discovery.GetSortedNodes(nil) {
			info := n.GetDiscoveryInfo()
			if info.Id != uint64(c.node.GetId()) {
				if ep := c.node.GetEndpoint(bt.BusIdType(info.Id)); ep != nil {
					c.reloadPeerEndpoint(ep, info)
				}
			}
		}
	}
	return nil
}

func (c *ConnectorAtbus) SetCommandHandler(fn func([]string) ([]string, Code)) {
	c.mu.Lock()
	c.command = fn
	c.mu.Unlock()
}

func (c *ConnectorAtbus) TakeTopologyChanged() bool { return c.topologyChanged.Swap(false) }

func (*ConnectorAtbus) GetAddressType(addr string) AddressType {
	flags := AddressSimplex
	if util.IsDuplexAddress(addr) {
		flags = AddressDuplex
	}
	if util.IsLocalHostAddress(addr) {
		flags |= AddressLocalHost
	}
	if util.IsLocalProcessAddress(addr) {
		flags |= AddressLocalProcess
	}
	return flags
}

func (c *ConnectorAtbus) Disconnect(id uint64) Code {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return NotInitialized
	}
	return Code(c.node.Disconnect(bt.BusIdType(id)))
}

func limitCommandResponse(out []string, limit uint64) []string {
	var used, total uint64
	end := len(out)
	truncated := false
	for i, part := range out {
		size := uint64(len(part))
		total += size
		if truncated {
			continue
		}
		if used+8+size >= limit {
			end = i
			if used+8 < limit {
				out[i] = part[:limit-used-8]
				end++
			}
			truncated = true
		} else {
			used += size + 8
		}
	}
	if truncated {
		return append(out[:end], fmt.Sprintf("Response message size %d is greater than size limit %d, some data will be truncated.", total, limit))
	}
	return out
}

func (c *ConnectorAtbus) OnReceiveForwardResponse(directSourceID, id uint64, messageType int32, sequence uint64, result Code, data []byte, metadata *pb.AtappMetadata) {
	c.enqueue(BusEvent{Response: true, Result: result, Message: app.Message{DirectSourceID: directSourceID, SourceId: id, Type: messageType, Sequence: sequence, Data: slices.Clone(data), ProtocolMetadata: metadata.Clone()}})
}

// ConnectionHandleDebugInfo reports the logical route and its current physical retry timer.
type ConnectionHandleDebugInfo struct {
	Exists                                                           bool
	Flags, ReconnectRetryTimes                                       uint32
	PendingTimerTimeout, LostTopologyTimeout, ReconnectNextTimepoint time.Time
	TimerHandleExpired                                               bool
	ProxyBusID                                                       uint64
	ProxyForCount                                                    int
	LastUpdateTimerError                                             Code
}

const (
	handleActive uint32 = 1 << iota
	handleWaitingDiscovery
	handleLostTopology
	handleReady
)

func (c *ConnectorAtbus) GetConnectionHandleDebugInfo(id uint64) ConnectionHandleDebugInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	info := ConnectionHandleDebugInfo{TimerHandleExpired: true}
	d := c.dials[id]
	if d != nil {
		info.Exists = true
		info.LostTopologyTimeout = d.lostUntil
		if c.node != nil && c.node.IsEndpointAvailable(bt.BusIdType(id)) && !d.disconnected {
			info.Flags |= handleReady
		}
	}
	for h, r := range c.routes {
		if r.proxy == id && id != 0 {
			info.ProxyForCount++
		}
		if h.TargetID != id {
			continue
		}
		info.Exists = true
		info.Flags |= handleActive
		info.Flags &^= handleReady
		if h.IsReady() {
			info.Flags |= handleReady
		}
		info.ProxyBusID = r.proxy
		if !r.lostUntil.IsZero() {
			info.LostTopologyTimeout = r.lostUntil
		}
		if d == nil {
			d = r.dial
		}
	}
	if d != nil {
		info.ReconnectRetryTimes = d.tries
		info.ReconnectNextTimepoint = d.next
		if d.waiting {
			info.Flags |= handleWaitingDiscovery
		}
	}
	if !info.LostTopologyTimeout.IsZero() {
		info.Flags |= handleLostTopology
	}
	info.PendingTimerTimeout = info.ReconnectNextTimepoint
	if !info.LostTopologyTimeout.IsZero() && (info.PendingTimerTimeout.IsZero() || info.LostTopologyTimeout.Before(info.PendingTimerTimeout)) {
		info.PendingTimerTimeout = info.LostTopologyTimeout
	}
	info.TimerHandleExpired = info.PendingTimerTimeout.IsZero()
	return info
}
func (c *ConnectorAtbus) GetConnectionHandleProxyBusID(id uint64) uint64 {
	return c.GetConnectionHandleDebugInfo(id).ProxyBusID
}
func (c *ConnectorAtbus) HasConnectionHandle(id uint64) bool {
	return c.GetConnectionHandleDebugInfo(id).Exists
}
func (c *ConnectorAtbus) IsConnectionHandleReady(id uint64) bool {
	return c.GetConnectionHandleDebugInfo(id).Flags&handleReady != 0
}
func (c *ConnectorAtbus) HasLostTopologyFlag(id uint64) bool {
	return c.GetConnectionHandleDebugInfo(id).Flags&handleLostTopology != 0
}
func (c *ConnectorAtbus) GetConnectionHandleReconnectRetryTimes(id uint64) uint32 {
	return c.GetConnectionHandleDebugInfo(id).ReconnectRetryTimes
}
func (c *ConnectorAtbus) SetHandleReadyByBusID(id uint64)   { c.setHandleReadyByBusID(id, true) }
func (c *ConnectorAtbus) SetHandleUnreadyByBusID(id uint64) { c.setHandleReadyByBusID(id, false) }
func (c *ConnectorAtbus) setHandleReadyByBusID(id uint64, ready bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d := c.dials[id]; d != nil {
		d.disconnected = !ready
		if ready {
			d.tries = 0
			d.next = time.Time{}
		} else {
			d.retry(time.Now(), c.conf.GetBus(), func() {})
		}
	}
	for h, r := range c.routes {
		if h.TargetID == id || (id != 0 && r.proxy == id) {
			h.SetReady(ready)
		}
	}
}
