package connectors

import (
	"context"
	"fmt"
	"maps"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	utils_log "github.com/atframework/atframe-utils-go/log"
	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	app "github.com/atframework/libatapp-go/types"
	bus "github.com/atframework/libatbus-go"
	util "github.com/atframework/libatbus-go/channel/utility"
	ec "github.com/atframework/libatbus-go/error_code"
	wire "github.com/atframework/libatbus-go/protocol"
	bt "github.com/atframework/libatbus-go/types"
)

const (
	fallbackLostTopologyTimeout    = 120 * time.Second
	fallbackReconnectStartInterval = 8 * time.Second
	fallbackReconnectMaxInterval   = 60 * time.Second
)

// Each response part consumes this allowance in addition to its payload.
const commandPartOverheadBytes = 8

const osWindows = "windows"

type busRoute struct {
	discovery *etcdcli.EtcdDiscoveryNode
	proxy     uint64
	handle    *ConnectionHandle
	queued    bool
	dial      *busDial
}

// Retries belong to the physical peer; every logical route through it observes the same deadline.
type busDial struct {
	id                                   uint64
	users                                int
	next                                 time.Time
	tries                                uint32
	waiting, disconnected, forcedUnready bool
	activeTarget                         bool
}

type BusEvent struct {
	Message       app.Message
	Result        Code
	Response      bool
	EndpointEvent string
	PeerID        uint64
	BusEndpoint   bt.Endpoint
}

type ConnectorAtbus struct {
	topologyChanged atomic.Bool
	listenVersion   atomic.Uint64
	discovery       *etcdcli.EtcdDiscoverySet
	command         func([]string) ([]string, Code)
	nowFunc         atomic.Pointer[func() time.Time]
	logger          *utils_log.Logger
	mu              sync.Mutex
	node            bus.Node
	conf            *pb.AtappConfigure
	localMetadata   func() pb.Readonly_AtappMetadata
	routes          map[*ConnectionHandle]*busRoute
	peers           map[uint64]*busPeer
	labelPeers      map[uint64]struct{}
	wakes           busWakeHeap
	pending         []*ConnectionHandle
	dials           map[uint64]*busDial
	policy          bt.TopologyPolicyRule
	eventMu         sync.Mutex
	events          []BusEvent
	registered      []uint64
}

func stringSet(ss pb.ReadonlySlice[string]) map[string]struct{} {
	m := make(map[string]struct{}, ss.Len())
	for _, s := range ss.All() {
		m[s] = struct{}{}
	}
	return m
}

func (*ConnectorAtbus) Name() string { return connectorNameAtbus }

func (c *ConnectorAtbus) GetSupportProtocols() []string {
	return []string{SchemeUnix, SchemePipe, SchemeIPv4, SchemeIPv6, SchemeATCP, SchemeDNS}
}

func inherited(labels pb.ReadonlyMap[string, string], keys []string) map[string]string {
	out := map[string]string{}
	for _, k := range keys {
		if v, ok := labels.Get(k); ok && v != "" {
			out[k] = v
		}
	}
	return out
}
func busGateways(gateways pb.ReadonlySliceView[*pb.AtappGateway, pb.Readonly_AtappGateway], keys []string) []bt.Gateway {
	var out []bt.Gateway
	for _, g := range gateways.All() {
		if g.GetAddress() == "" {
			continue
		}
		out = append(out, bt.Gateway{
			Address: g.GetAddress(), MatchScope: g.GetMatchScope(),
			MatchHosts: stringSet(g.GetMatchHosts()), MatchNamespaces: stringSet(g.GetMatchNamespaces()),
			MatchLabels: inherited(g.GetMatchLabels(), keys),
		})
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
	cfg.NodeLabels = inherited(conf.GetMetadata().AsReadonly().GetLabels(), b.GetInheritedLabels())
	cfg.Gateway = busGateways(b.AsReadonly().GetGateways(), b.GetInheritedLabels())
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
		if code < OK && (runtime.GOOS != osWindows || code != Code(ec.EN_ATBUS_ERR_SHM_GET_FAILED)) {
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
	scheme, _, _ := strings.Cut(addr, ":")
	switch strings.ToLower(scheme) {
	case schemeMemory, schemeSharedMemory:
		return ChannelNotSupported
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return app.EN_ATAPP_ERR_SETUP_ATBUS
	}
	code := Code(c.node.Listen(addr))
	if code == OK {
		c.listenVersion.Add(1)
	}
	return code
}

func (c *ConnectorAtbus) initNode(ctx context.Context, id uint64, conf *pb.AtappConfigure) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	cfg := nodeConfig(ctx, conf)
	n, code := bus.CreateNode(bt.BusIdType(id), &cfg)
	if code != ec.EN_ATBUS_ERR_SUCCESS {
		return Code(code)
	}
	if c.logger != nil {
		n.SetLogger(c.logger)
	}

	n.SetEventHandleOnCustomCommandRequest(func(_ bt.Node, _ bt.Endpoint, _ bt.Connection, _ bt.BusIdType, argv [][]byte) (bt.ErrorType, [][]byte) {
		c.mu.Lock()
		command := c.command
		c.mu.Unlock()
		if command == nil {
			return ec.EN_ATBUS_ERR_PARAMS, nil
		}
		args := make([]string, len(argv))
		for i, s := range argv {
			args[i] = string(s)
		}
		out, code := command(args)
		out = limitCommandResponse(out, uint64(n.GetConfigure().MessageSize))
		response := make([][]byte, len(out))
		for i, s := range out {
			response[i] = []byte(s)
		}
		return bt.ErrorType(code), response
	})
	n.SetEventHandleOnAddEndpoint(func(_ bt.Node, ep bt.Endpoint, status bt.ErrorType) bt.ErrorType {
		if ep != nil {
			id := uint64(ep.GetId())
			c.enqueue(BusEvent{EndpointEvent: app.AppEventConnected, PeerID: id, BusEndpoint: ep, Result: Code(status)})
		}
		return ec.EN_ATBUS_ERR_SUCCESS
	})
	n.SetEventHandleOnRemoveEndpoint(func(_ bt.Node, ep bt.Endpoint, status bt.ErrorType) bt.ErrorType {
		if ep != nil {
			id := uint64(ep.GetId())
			c.enqueue(BusEvent{EndpointEvent: app.AppEventDisconnected, PeerID: id, BusEndpoint: ep, Result: Code(status)})
		}
		return ec.EN_ATBUS_ERR_SUCCESS
	})
	notifyBound := func(ep bt.Endpoint) {
		if ep != nil {
			c.eventMu.Lock()
			c.registered = append(c.registered, uint64(ep.GetId()))
			c.eventMu.Unlock()
		}
	}
	n.SetEventHandleOnNewConnection(func(_ bt.Node, conn bt.Connection) bt.ErrorType {
		if conn != nil && conn.IsConnected() {
			notifyBound(conn.GetBinding())
		}
		return ec.EN_ATBUS_ERR_SUCCESS
	})
	n.SetEventHandleOnRegister(func(_ bt.Node, ep bt.Endpoint, conn bt.Connection, status bt.ErrorType) bt.ErrorType {
		if status == ec.EN_ATBUS_ERR_SUCCESS {
			if ep == nil && conn != nil {
				ep = conn.GetBinding()
			}
			notifyBound(ep)
		}
		return ec.EN_ATBUS_ERR_SUCCESS
	})
	n.SetEventHandleOnShutdown(func(_ bt.Node, reason bt.ErrorType) bt.ErrorType {
		c.enqueue(BusEvent{EndpointEvent: app.AppEventShutdown, Result: Code(reason)})
		return ec.EN_ATBUS_ERR_SUCCESS
	})
	n.SetEventHandleOnTopologyUpdateUpstream(func(_ bt.Node, _, _ bt.TopologyPeer, _ *bt.TopologyData) bt.ErrorType {
		c.topologyChanged.Store(true)
		return ec.EN_ATBUS_ERR_SUCCESS
	})
	n.SetEventHandleOnForwardRequest(func(_ bt.Node, _ bt.Endpoint, _ bt.Connection, m *bt.Message, data []byte) bt.ErrorType {
		head := m.GetHead()
		if head.GetSourceBusId() == 0 || m.GetBodyType() != bt.MessageBodyTypeDataTransformReq {
			return ec.EN_ATBUS_ERR_BAD_DATA
		}
		c.enqueue(BusEvent{Message: app.Message{Type: head.GetType(), Sequence: head.GetSequence(), Data: slices.Clone(data), DirectSourceID: head.GetSourceBusId(), SourceId: m.GetBody().GetDataTransformReq().GetFrom()}})
		return ec.EN_ATBUS_ERR_SUCCESS
	})
	n.SetEventHandleOnForwardResponse(func(_ bt.Node, _ bt.Endpoint, _ bt.Connection, m *bt.Message) bt.ErrorType {
		if m == nil {
			return bt.ErrorType(app.EN_ATAPP_ERR_SEND_FAILED)
		}
		head := m.GetHead()
		if head.GetSourceBusId() == 0 || m.GetBodyType() != bt.MessageBodyTypeDataTransformRsp {
			return ec.EN_ATBUS_ERR_BAD_DATA
		}
		response := m.GetBody().GetDataTransformRsp()
		c.OnReceiveForwardResponse(head.GetSourceBusId(), response.GetFrom(), head.GetType(), head.GetSequence(), Code(head.GetResultCode()), response.GetContent(), nil)
		return ec.EN_ATBUS_ERR_SUCCESS
	})
	c.node = n
	c.listenVersion.Add(1)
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

// ListenVersion changes when the connector starts, adds a listener or closes.
func (c *ConnectorAtbus) ListenVersion() uint64 { return c.listenVersion.Load() }

// UpstreamID reads the current parent without copying the listen addresses.
func (c *ConnectorAtbus) UpstreamID() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.upstreamID()
}

func (c *ConnectorAtbus) upstreamID() uint64 {
	if c.node != nil {
		if up := c.node.GetUpstreamEndpoint(); up != nil {
			return uint64(up.GetId())
		}
	}
	return 0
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
	return listen, c.upstreamID(), true
}

func (c *ConnectorAtbus) UpdateTopology(t etcdcli.EtcdWatchEvent, p *pb.AtappTopologyInfo) {
	if p == nil || p.Id == 0 {
		return
	}
	if t == etcdcli.WatchDelete {
		c.RemoveTopologyPeer(p.Id)
		return
	}
	var data *bt.TopologyData
	if p.Data != nil {
		data = &bt.TopologyData{Pid: p.Pid, Hostname: p.Hostname, Labels: p.Data.Label}
	}
	c.UpdateTopologyPeer(p.Id, p.UpstreamId, data)
}

func (c *ConnectorAtbus) RemoveTopologyPeer(id uint64) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil || id == 0 || id == uint64(c.node.GetId()) {
		return
	}
	c.node.GetTopologyRegistry().RemovePeer(bt.BusIdType(id))
	c.markTopologyLost(id, now)
}

// UpdateTopologyPeer applies the registry change and updates affected routes under the same lock.
func (c *ConnectorAtbus) UpdateTopologyPeer(id, upstream uint64, data *bt.TopologyData) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil || id == 0 {
		return
	}
	reg := c.node.GetTopologyRegistry()
	if data != nil {
		data = &bt.TopologyData{Pid: data.Pid, Hostname: data.Hostname, Labels: maps.Clone(data.Labels)}
	}
	if !reg.UpdatePeer(bt.BusIdType(id), bt.BusIdType(upstream), data) {
		return
	}
	p := c.peers[id]
	if p == nil {
		return
	}
	p.lostUntil = time.Time{}
	changed := p.topologyUpstreamBusID != upstream
	p.topologyUpstreamBusID = upstream
	c.schedule(id)
	if len(p.targets) == 0 {
		// A proxy without an application handle is represented by its dependent routes.
		if changed && !c.endpointAvailable(bt.BusIdType(id)) {
			c.wakePeer(id)
		}
		return
	}
	for h, r := range p.targets {
		if !changed {
			if h.IsReady() || r.proxy != 0 || (r.dial != nil && r.dial.waiting) || !c.canReconnectDirectly(id) {
				continue
			}
		} else {
			if r.proxy != 0 {
				if upstream != 0 && c.onUpstreamPath(id, r.proxy) {
					continue
				}
				c.unbind(r)
			}
			if upstream != 0 && c.peers[upstream] != nil && !c.endpointAvailable(bt.BusIdType(id)) {
				c.via(h, r, bt.BusIdType(upstream), false, now)
				continue
			}
		}
		if c.connect(h, r, now, changed) == NoConnection {
			c.wakeRoute(h, r)
		}
		c.maybeMarkWaitingDiscoveryLocked(id, r)
	}
}

func (c *ConnectorAtbus) onUpstreamPath(id, proxy uint64) bool {
	for peer := c.node.GetTopologyRegistry().GetPeer(bt.BusIdType(id)); peer != nil; peer = peer.GetUpstream() {
		if uint64(peer.GetBusId()) == proxy {
			return true
		}
	}
	return false
}

func (c *ConnectorAtbus) now() time.Time {
	if fn := c.nowFunc.Load(); fn != nil {
		return (*fn)()
	}
	return time.Now()
}

// SetNowFunc installs a clock that may be called concurrently. Nil restores time.Now.
func (c *ConnectorAtbus) SetNowFunc(fn func() time.Time) {
	if fn == nil {
		c.nowFunc.Store(nil)
		return
	}
	c.nowFunc.Store(&fn)
}

func (c *ConnectorAtbus) SetLogger(l *utils_log.Logger) {
	c.mu.Lock()
	c.logger = l
	if c.node != nil {
		c.node.SetLogger(l)
	}
	c.mu.Unlock()
}

func (c *ConnectorAtbus) GetBusNode() bus.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.node
}

func (c *ConnectorAtbus) endpointAvailable(id bt.BusIdType) bool {
	if c.node == nil || !c.node.IsEndpointAvailable(id) {
		return false
	}
	if d := c.dials[uint64(id)]; d != nil && d.forcedUnready {
		return false
	}
	return true
}

func (c *ConnectorAtbus) maybeMarkWaitingDiscoveryLocked(id uint64, route *busRoute) {
	if c.node == nil || id == 0 || c.endpointAvailable(bt.BusIdType(id)) || !c.canReconnectDirectly(id) {
		return
	}
	// A physical proxy can outlive all direct application routes to its ID.
	if d := c.dials[id]; d != nil && c.routeDiscovery(route, id) == nil {
		d.waiting = true
	}
}

func (c *ConnectorAtbus) canReconnectDirectly(id uint64) bool {
	relation, _ := c.node.GetTopologyRelation(bt.BusIdType(id))
	switch relation {
	case bt.TopologyRelationType_ImmediateUpstream,
		bt.TopologyRelationType_TransitiveUpstream,
		bt.TopologyRelationType_ImmediateDownstream,
		bt.TopologyRelationType_TransitiveDownstream:
		return false
	}
	return true
}

func (c *ConnectorAtbus) initPeerTopology(id uint64, now time.Time) {
	if peer := c.node.GetTopologyRegistry().GetPeer(bt.BusIdType(id)); peer == nil {
		c.markTopologyLost(id, now)
	} else if up := peer.GetUpstream(); up != nil {
		c.peers[id].topologyUpstreamBusID = uint64(up.GetBusId())
	}
}

func (c *ConnectorAtbus) markTopologyLost(id uint64, now time.Time) {
	p := c.peers[id]
	if p == nil || !p.lostUntil.IsZero() {
		return
	}
	delay := c.conf.GetBus().GetLostTopologyTimeout().AsDuration()
	if delay <= 0 {
		delay = fallbackLostTopologyTimeout
	}
	p.lostUntil = now.Add(delay)
	c.schedule(id)
}

func topologyPolicy(conf *pb.AtappConfigure) bt.TopologyPolicyRule {
	rule := conf.GetBus().GetTopology().GetRule()
	policy := bt.TopologyPolicyRule{RequireSameProcess: rule.GetRequireSameProcess(), RequireSameHostName: rule.GetRequireSameHost(), RequireLabelValues: map[string]map[string]struct{}{}}
	for key, values := range rule.GetMatchLabel() {
		policy.RequireLabelValues[key] = stringSet(values.AsReadonly().GetValue())
	}
	return policy
}

func (c *ConnectorAtbus) unbind(r *busRoute) {
	if r == nil || r.dial == nil {
		return
	}
	d := r.dial
	r.dial = nil
	if r.proxy != 0 {
		c.untrack(r.proxy, r.handle)
		r.proxy = 0
	}
	d.users--
	if d.users == 0 {
		delete(c.dials, d.id)
		c.schedule(d.id)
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
		r.handle = h
		if h.TargetID == id {
			d.activeTarget = true
		} else {
			r.proxy = id
			c.track(id, h, r)
		}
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
		delay = fallbackReconnectStartInterval
	}
	limit := b.GetReconnectMaxInterval().AsDuration()
	if limit <= 0 {
		limit = fallbackReconnectMaxInterval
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

func (c *ConnectorAtbus) routeDiscovery(r *busRoute, id uint64) *etcdcli.EtcdDiscoveryNode {
	if c.discovery != nil {
		return c.discovery.GetNodeByID(id)
	}
	if r != nil && r.discovery != nil {
		if target, _, _, active := r.discovery.GetRoutingKey(); active && target == id {
			return r.discovery
		}
	}
	return nil
}

func (c *ConnectorAtbus) via(h *ConnectionHandle, r *busRoute, id bt.BusIdType, active bool, now time.Time) Code {
	ready := c.endpointAvailable(id)
	var addr string
	waiting := false
	if active && !ready && c.node.GetEndpoint(id) == nil {
		if info := c.routeDiscovery(r, uint64(id)); info != nil {
			addr = c.ingressAddress(info)
			if addr == "" {
				return NoAvailableAddress
			}
		} else {
			waiting = true
		}
	}
	newProxy := uint64(id) != h.TargetID && c.peers[uint64(id)] == nil
	d := c.bind(r, h, uint64(id))
	if newProxy {
		c.initPeerTopology(d.id, now)
	}
	defer c.schedule(d.id)
	if !ready && r.proxy != 0 {
		for parent, route := range c.peers[r.proxy].targets {
			if route.proxy != 0 && parent.IsReady() {
				ready = true
				break
			}
		}
	}
	c.setRouteReady(h, ready)
	if ready {
		d.tries = 0
		d.next = time.Time{}
		d.waiting = false
		d.disconnected = false
		return OK
	}
	if !active || !c.lostUntil(d.id).IsZero() {
		if d.disconnected || !d.next.IsZero() {
			return d.retry(now, c.conf.GetBus(), func() {})
		}
		return OK
	}
	return d.retry(now, c.conf.GetBus(), func() {
		d.waiting = waiting
		if addr != "" {
			c.node.Connect(addr)
		}
	})
}

func (c *ConnectorAtbus) connect(h *ConnectionHandle, r *busRoute, now time.Time, allowProxy bool) Code {
	n := c.node
	id := bt.BusIdType(h.TargetID)
	if id == 0 {
		return InvalidID
	}
	if id == n.GetId() {
		c.bind(r, h, uint64(id))
		c.setRouteReady(h, true)
		return OK
	}
	if n.GetEndpoint(id) != nil || c.endpointAvailable(id) {
		return c.via(h, r, id, false, now)
	}
	// Keep a previously selected physical peer while its topology is in the grace period.
	if r.dial != nil && (!c.lostUntil(h.TargetID).IsZero() || !c.lostUntil(r.dial.id).IsZero()) {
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
		// A new intermediate peer does not invalidate a connected ancestor.
		if r.proxy != 0 && c.endpointAvailable(bt.BusIdType(r.proxy)) && c.onUpstreamPath(h.TargetID, r.proxy) {
			return c.via(h, r, bt.BusIdType(r.proxy), false, now)
		}
		if rule.GetAllowDirectConnection() && (!rule.GetRequireSameUpstream() || relation == bt.TopologyRelationType_SameUpstreamPeer) {
			reg := n.GetTopologyRegistry()
			p := reg.GetPeer(id)
			if p == nil {
				if relation != bt.TopologyRelationType_Invalid {
					return TopologyUnknown
				}
				if code := c.via(h, r, id, true, now); code != NoAvailableAddress {
					return code
				}
				break
			}
			self := reg.GetPeer(n.GetId())
			seen := map[bt.BusIdType]bool{}
			for ; p != nil; p = p.GetUpstream() {
				pid := p.GetBusId()
				if (!allowProxy && pid != id) || seen[pid] || pid == n.GetId() {
					break
				}
				seen[pid] = true
				if self != nil && reg.CheckPolicy(&c.policy, self.GetTopologyData(), p.GetTopologyData()) {
					if code := c.via(h, r, pid, true, now); code != NoAvailableAddress {
						return code
					}
				}
			}
		}
	}
	if up := n.GetUpstreamEndpoint(); allowProxy && up != nil {
		return c.via(h, r, up.GetId(), false, now)
	}
	if r.dial != nil && r.dial.disconnected {
		return c.via(h, r, bt.BusIdType(r.dial.id), false, now)
	}
	c.setRouteReady(h, false)
	if c.routes[h] == r {
		// Keep an accepted route reachable by discovery and retry events after losing its proxy.
		d := c.bind(r, h, h.TargetID)
		d.waiting = c.routeDiscovery(r, h.TargetID) == nil
		code := d.retry(now, c.conf.GetBus(), func() {})
		c.schedule(d.id)
		return code
	}
	return NoAvailableAddress
}

func (c *ConnectorAtbus) SetDiscoverySet(set *etcdcli.EtcdDiscoverySet) {
	c.mu.Lock()
	c.discovery = set
	c.mu.Unlock()
}

func checkAddressConnectable(addr, hostname string, info pb.Readonly_AtappDiscovery) bool {
	return !util.IsSimplexAddress(addr) && (!util.IsLocalProcessAddress(addr) || info.GetPid() == int32(os.Getpid())) && (!util.IsLocalHostAddress(addr) || info.GetHostname() == hostname)
}

func CheckAddressConnectable(addr string, n *etcdcli.EtcdDiscoveryNode) bool {
	return n != nil && checkAddressConnectable(addr, bus.NewNode().GetHostname(), n.GetDiscoveryInfo())
}

// SetLocalMetadataSource provides the current immutable metadata for gateway
// selection. The source runs under the connector lock and must not reenter it.
func (c *ConnectorAtbus) SetLocalMetadataSource(source func() pb.Readonly_AtappMetadata) {
	c.mu.Lock()
	c.localMetadata = source
	c.mu.Unlock()
}

func (c *ConnectorAtbus) ingressAddress(n *etcdcli.EtcdDiscoveryNode) string {
	info := n.GetDiscoveryInfo()
	hostname := c.node.GetHostname()
	metadata := c.conf.GetMetadata().AsReadonly()
	if c.localMetadata != nil {
		if current := c.localMetadata(); !current.IsNil() {
			metadata = current
		}
	}
	for g := range n.IngressGateways {
		if !MatchGateway(g, hostname, metadata) || !checkAddressConnectable(g.GetAddress(), hostname, info) {
			continue
		}
		return g.GetAddress()
	}
	return ""
}

func (c *ConnectorAtbus) OnStartConnect(discovery *etcdcli.EtcdDiscoveryNode, ep *Endpoint, _ string, h *ConnectionHandle) (Code, bool) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return NotInitialized, false
	}
	if discovery == nil {
		return InvalidParams, false
	}
	r := new(busRoute)
	if c.discovery == nil {
		r.discovery = discovery
	}
	code := c.connect(h, r, now, true)
	if code != OK && code != TopologyUnknown {
		c.unbind(r)
		return code, false
	}
	h.SetPrivateDataU64(h.TargetID)
	c.routes[h] = r
	newPeer := c.peers[h.TargetID] == nil
	c.track(h.TargetID, h, r)
	if newPeer {
		c.initPeerTopology(h.TargetID, now)
	}
	c.schedule(h.TargetID)
	return OK, true
}

func (c *ConnectorAtbus) OnCloseConnection(h *ConnectionHandle) {
	if h == nil {
		return
	}
	c.mu.Lock()
	dependents := c.detachRoutes(h, nil)
	c.mu.Unlock()
	for _, child := range dependents {
		child.Close()
	}
}

func (c *ConnectorAtbus) detachRoutes(h *ConnectionHandle, dependents []*ConnectionHandle) []*ConnectionHandle {
	pending := []*ConnectionHandle{h}
	for len(pending) > 0 {
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		route := c.routes[current]
		if route == nil {
			continue
		}
		delete(c.routes, current)
		c.untrack(current.TargetID, current)
		c.unbind(route)
		current.SetReady(false)
		if p := c.peers[current.TargetID]; p != nil && len(p.targets) == 0 {
			for child := range p.proxyRoutes {
				pending = append(pending, child)
				dependents = append(dependents, child)
			}
		}
	}
	return dependents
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
		c.setRouteReady(h, false)
		c.wakePeer(h.TargetID)
	}
	return Code(err)
}

func expiredAt(at, now time.Time) bool { return !at.IsZero() && !now.Before(at) }

// Bus callbacks can run both inside Disconnect under mu and during Proc without it.
// Apply their changes in queue order before evaluating routes.
func (c *ConnectorAtbus) applyEndpointEventLocked(event *BusEvent) {
	id := event.PeerID
	switch event.EndpointEvent {
	case app.AppEventConnected:
		if event.Result != OK {
			return
		}
		if d := c.dials[id]; d != nil {
			d.forcedUnready = false
			d.disconnected = false
		}
		if c.discovery != nil {
			if dn := c.discovery.GetNodeByID(id); dn != nil {
				c.reloadPeerEndpoint(event.BusEndpoint, dn.GetDiscoveryInfo())
			}
		}
	case app.AppEventDisconnected:
		delete(c.labelPeers, id)
		if d := c.dials[id]; d != nil {
			d.disconnected = true
			for h, r := range c.peers[id].routes {
				if r.dial == d {
					c.setRouteReady(h, false)
				}
			}
		}
	default:
		return
	}
	c.wakePeer(id)
}

// DrainEvents applies queued bus notifications and due deadlines after the application's node.Proc.
func (c *ConnectorAtbus) DrainEvents(now time.Time) []BusEvent {
	var expired []*ConnectionHandle
	c.mu.Lock()
	c.eventMu.Lock()
	events, registered := c.events, c.registered
	c.events, c.registered = nil, nil
	c.eventMu.Unlock()
	if c.node != nil {
		for i := range events {
			c.applyEndpointEventLocked(&events[i])
		}
		for _, id := range registered {
			c.wakePeer(id)
		}
		c.wakeDue(now)
		for _, h := range c.pending {
			r := c.routes[h]
			if r == nil {
				continue
			}
			r.queued = false
			if expiredAt(c.lostUntil(h.TargetID), now) || r.proxy != 0 && expiredAt(c.lostUntil(r.proxy), now) ||
				c.connect(h, r, now, r.proxy != 0) == NoConnection {
				expired = c.detachRoutes(h, append(expired, h))
			}
		}
		clear(c.pending)
		c.pending = c.pending[:0]
	}
	c.mu.Unlock()
	for _, h := range expired {
		h.Close()
	}
	return events
}

func (c *ConnectorAtbus) Close() {
	c.mu.Lock()
	node := c.node
	c.node = nil
	c.listenVersion.Add(1)
	bound := c.routes
	c.routes = nil
	c.dials = nil
	c.peers, c.wakes, c.pending = nil, nil, nil
	c.labelPeers = nil
	c.mu.Unlock()
	if node != nil {
		node.Reset()
	}
	for h := range bound {
		h.Close()
	}
	c.eventMu.Lock()
	c.events, c.registered = nil, nil
	c.eventMu.Unlock()
}

func (c *ConnectorAtbus) OnDiscoveryEvent(event etcdcli.EtcdWatchEvent, n *etcdcli.EtcdDiscoveryNode) {
	if n == nil {
		return
	}
	if event == etcdcli.WatchPut {
		c.UpdateDiscovery(n)
		return
	}
	if event == etcdcli.WatchDelete {
		var key pb.AtappDiscovery
		n.CopyKeyTo(&key)
		id := key.Id
		c.mu.Lock()
		if p := c.peers[id]; p != nil {
			for _, r := range p.targets {
				r.discovery = nil
			}
		}
		c.maybeMarkWaitingDiscoveryLocked(id, nil)
		c.mu.Unlock()
	}
}

func (c *ConnectorAtbus) ReloadEndpointDiscovery(n *etcdcli.EtcdDiscoveryNode) {
	if n == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return
	}
	id, _, _, active := n.GetRoutingKey()
	if !active || id == 0 {
		return
	}
	if ep := c.node.GetEndpoint(bt.BusIdType(id)); ep != nil {
		c.reloadPeerEndpoint(ep, n.GetDiscoveryInfo())
	}
}

func (c *ConnectorAtbus) UpdateDiscovery(n *etcdcli.EtcdDiscoveryNode) {
	if n == nil {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil {
		return
	}
	id, _, _, active := n.GetRoutingKey()
	if !active || id == 0 {
		return
	}
	if d := c.dials[id]; d != nil && d.waiting {
		d.next = time.Time{}
		d.waiting = false
		for h, r := range c.peers[id].routes {
			if r.dial == d {
				if c.connect(h, r, now, r.proxy != 0) == NoConnection {
					c.wakeRoute(h, r)
				}
			}
		}
		c.schedule(id)
	}
	if ep := c.node.GetEndpoint(bt.BusIdType(id)); ep != nil {
		c.reloadPeerEndpoint(ep, n.GetDiscoveryInfo())
	}
}

func (c *ConnectorAtbus) reloadPeerEndpoint(ep bt.Endpoint, info pb.Readonly_AtappDiscovery) {
	if c.labelPeers == nil {
		c.labelPeers = make(map[uint64]struct{})
	}
	c.labelPeers[info.GetId()] = struct{}{}
	keys := c.conf.GetBus().GetInheritedLabels()
	gateways := busGateways(info.GetGateways(), keys)
	meta := info.GetMetadata()
	if len(gateways) == 0 {
		for _, addr := range info.GetListen().All() {
			if addr == "" {
				continue
			}
			g := bt.Gateway{Address: addr, MatchScope: meta.GetScope()}
			if ns := meta.GetNamespaceName(); ns != "" {
				g.MatchNamespaces = map[string]struct{}{ns: {}}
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
	if rc := c.node.ReloadCrypto(cfg.CryptoKeyExchangeType, cfg.CryptoKeyRefreshInterval, cfg.CryptoAllowAlgorithms); rc != ec.EN_ATBUS_ERR_SUCCESS {
		return Code(rc)
	}
	if rc := c.node.ReloadCompression(cfg.CompressionAllowAlgorithms, cfg.CompressionLevel); rc != ec.EN_ATBUS_ERR_SUCCESS {
		return Code(rc)
	}
	c.node.ReloadSelfEndpoint(cfg.Scope, cfg.NamespaceName, cfg.NodeLabels, cfg.Gateway)
	if registry := c.node.GetTopologyRegistry(); registry != nil {
		selfID := c.node.GetId()
		var upstream bt.BusIdType
		if self := registry.GetPeer(selfID); self != nil && self.GetUpstream() != nil {
			upstream = self.GetUpstream().GetBusId()
		} else if up := c.node.GetUpstreamEndpoint(); up != nil {
			upstream = up.GetId()
		}
		registry.UpdatePeer(selfID, upstream, &bt.TopologyData{
			Pid:      c.node.GetSelfPid(),
			Hostname: c.node.GetSelfHostname(),
			Labels:   maps.Clone(cfg.TopologyLabels),
		})
	}
	changed := !slices.Equal(c.conf.GetBus().GetInheritedLabels(), conf.GetBus().GetInheritedLabels())
	c.conf = conf.Clone()
	c.policy = topologyPolicy(conf)
	if changed && c.discovery != nil {
		for id := range c.labelPeers {
			if id == uint64(c.node.GetId()) {
				continue
			}
			if n := c.discovery.GetNodeByID(id); n != nil {
				if ep := c.node.GetEndpoint(bt.BusIdType(id)); ep != nil {
					c.reloadPeerEndpoint(ep, n.GetDiscoveryInfo())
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
		if used+commandPartOverheadBytes+size >= limit {
			end = i
			if used+commandPartOverheadBytes < limit {
				out[i] = part[:limit-used-commandPartOverheadBytes]
				end++
			}
			truncated = true
		} else {
			used += size + commandPartOverheadBytes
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

	HandleFlagActive           = handleActive
	HandleFlagWaitingDiscovery = handleWaitingDiscovery
	HandleFlagLostTopology     = handleLostTopology
	HandleFlagReady            = handleReady
)

func (c *ConnectorAtbus) GetConnectionHandleDebugInfo(id uint64) ConnectionHandleDebugInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	info := ConnectionHandleDebugInfo{TimerHandleExpired: true}
	info.LostTopologyTimeout = c.lostUntil(id)
	d := c.dials[id]
	if d != nil {
		info.Exists = true
		if c.endpointAvailable(bt.BusIdType(id)) && !d.disconnected {
			info.Flags |= handleReady
		}
	}
	if p := c.peers[id]; p != nil {
		info.ProxyForCount = len(p.proxyForBusID)
		for h, r := range p.targets {
			info.Exists = true
			info.Flags |= handleActive
			info.Flags &^= handleReady
			if h.IsReady() {
				info.Flags |= handleReady
			}
			info.ProxyBusID = r.proxy
			if d == nil {
				d = r.dial
			}
			break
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

func (c *ConnectorAtbus) SetHandleReadyByBusID(id uint64) { c.setHandleReadyByBusID(id, true) }

func (c *ConnectorAtbus) SetHandleUnreadyByBusID(id uint64) { c.setHandleReadyByBusID(id, false) }

func (c *ConnectorAtbus) setHandleReadyByBusID(id uint64, ready bool) {
	var now time.Time
	if !ready {
		now = c.now()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if d := c.dials[id]; d != nil {
		d.disconnected = !ready
		d.forcedUnready = !ready
		if ready {
			d.tries = 0
			d.next = time.Time{}
			d.waiting = false
		} else {
			d.retry(now, c.conf.GetBus(), func() {
				c.maybeMarkWaitingDiscoveryLocked(id, nil)
			})
		}
	}
	c.schedule(id)
	for h := range c.peers[id].routes {
		c.setRouteReady(h, ready)
	}
}

func (c *ConnectorAtbus) setRouteReady(h *ConnectionHandle, ready bool) {
	if h.IsReady() == ready || h.IsClosing() {
		return
	}
	h.SetReady(ready)
	if p := c.peers[h.TargetID]; p != nil {
		for child := range p.proxyRoutes {
			c.setRouteReady(child, ready)
		}
	}
}
