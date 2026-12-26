package libatapp

import (
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	"github.com/atframework/libatapp-go/modules"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	types "github.com/atframework/libatapp-go/types"
	wire "github.com/atframework/libatbus-go/protocol"
	"google.golang.org/protobuf/proto"
)

type appTransport struct {
	processing atomic.Bool
	mu         sync.RWMutex
	protocols  map[string]connectors.Connector
	registered []connectors.Connector
	waker      *connectors.EndpointWaker
	ids        map[uint64]*connectors.Endpoint
	names      map[string]*connectors.Endpoint
	keys       map[*connectors.Endpoint]endpointKey
	bus        connectors.ConnectorAtbus
	loop       connectors.ConnectorLoopback
	local      localDiscoveryCache // In-flight edits can outlive transport shutdown.
	self       atomic.Pointer[localEndpoint]
	closed     bool
}

// A local endpoint shares the lifetime of the ID and name indexes. Its discovery
// can be replaced without closing the loopback handle.
type localEndpoint struct {
	endpointKey
	ep   *connectors.Endpoint
	node *etcdcli.EtcdDiscoveryNode
}

type localDiscoveryCache struct {
	mu      sync.Mutex
	current atomic.Pointer[localDiscoverySnapshot]
}

type localDiscoverySnapshot struct {
	discovery     *pb.AtappDiscovery
	topology      *pb.AtappTopologyInfo
	node          *etcdcli.EtcdDiscoveryNode
	listenVersion uint64
}

type endpointKey struct {
	id   uint64
	name string
}

// A lookup can supply only an ID or a name. Every supplied key must agree.
func (k endpointKey) matches(id uint64, name string) bool {
	return (id != 0 || name != "") && (id == 0 || id == k.id) && (name == "" || name == k.name)
}

func (k endpointKey) overlaps(id uint64, name string) bool {
	return id != 0 && id == k.id || name != "" && name == k.name
}

func NewAppInstance() *AppInstance { return CreateAppInstance() }

func (app *AppInstance) GetServiceDiscoveryModule() *modules.ServiceDiscoveryModule {
	return app.discovery
}

func (app *AppInstance) AddConnector(c connectors.Connector) {
	if c == nil {
		return
	}
	protocols := c.GetSupportProtocols()
	app.transport.mu.Lock()
	defer app.transport.mu.Unlock()
	if app.transport.closed {
		return
	}
	app.transport.registered = append(app.transport.registered, c)
	for _, s := range protocols {
		app.transport.protocols[strings.ToLower(s)] = c
	}
}

func (app *AppInstance) listen(addr string) connectors.Code {
	scheme, _, _ := strings.Cut(addr, ":")
	t := &app.transport
	t.mu.RLock()
	listener, ok := t.protocols[strings.ToLower(scheme)].(interface{ OnStartListen(string) connectors.Code })
	t.mu.RUnlock()
	if !ok {
		return connectors.ChannelNotSupported
	}
	before := t.bus.ListenVersion()
	code := listener.OnStartListen(addr)
	if code == connectors.OK && t.bus.ListenVersion() != before {
		app.discovery.SetMaybeUpdateKeepaliveDiscoveryValue()
		app.refreshSelfEndpoint()
	}
	return code
}

func (app *AppInstance) Listen(addr string) error { return app.listen(addr).Err() }

func (c *localDiscoveryCache) owns(n *etcdcli.EtcdDiscoveryNode) bool {
	s := c.current.Load()
	return s != nil && s.node == n
}

func (c *localDiscoveryCache) publish(s *localDiscoverySnapshot) {
	if s.node == nil {
		s.node = etcdcli.NewLocalDiscoveryNode(s.discovery)
	}
	c.current.Store(s)
}

func (app *AppInstance) localDiscovery() *localDiscoverySnapshot {
	c := &app.transport.local
	if s := c.current.Load(); s != nil && s.listenVersion == app.transport.bus.ListenVersion() {
		return s
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.current.Load()
	if s == nil || s.listenVersion != app.transport.bus.ListenVersion() {
		s = app.buildLocalDiscovery(app.runtimeConfig(), s)
		c.publish(s)
	}
	return s
}

// Configuration publication is the only place that compares full discovery records.
// Reset retired endpoints after releasing the configuration locks.
func (app *AppInstance) publishRuntimeConfig(state *runtimeConfig) (retired []*connectors.Endpoint) {
	c := &app.transport.local
	c.mu.Lock()
	defer c.mu.Unlock()
	previous, old := app.liveConfig.Load(), c.current.Load()
	next := app.buildLocalDiscovery(*state, nil)
	if old != nil && previous != nil &&
		previous.inheritedLabelsHash == state.inheritedLabelsHash && proto.Equal(old.discovery, next.discovery) {
		next.discovery = old.discovery
		next.node = old.node
	}
	// Setup can assign an ID or name after a connector has already cached a
	// peer. Retire those handles before the new identity becomes routable.
	if previous == nil || previous.id != state.id || previous.name != state.name {
		t := &app.transport
		t.mu.Lock()
		defer t.mu.Unlock()
		self := t.self.Load()
		if self == nil || self.id != state.id || self.name != state.name {
			if self != nil {
				t.forgetEndpoint(self.ep)
				retired = append(retired, self.ep)
			}
			if ep := t.ids[state.id]; ep != nil {
				t.forgetEndpoint(ep)
				retired = append(retired, ep)
			}
			if ep := t.names[state.name]; ep != nil {
				t.forgetEndpoint(ep)
				retired = append(retired, ep)
			}
		}
	}
	app.liveConfig.Store(state)
	c.publish(next)
	return retired
}

// Construct a fresh protobuf header without copying protobuf's internal state.
func (app *AppInstance) newDiscoveryRecord(state runtimeConfig) *pb.AtappDiscovery {
	cfg := state.pb
	return &pb.AtappDiscovery{
		Id:                      state.id,
		Name:                    state.name,
		Hostname:                state.host,
		Pid:                     int32(os.Getpid()),
		Identity:                cfg.GetIdentity(),
		HashCode:                state.hash,
		TypeId:                  cfg.GetTypeId(),
		TypeName:                cfg.GetTypeName(),
		Version:                 app.config.AppVersion,
		AtbusProtocolVersion:    uint64(wire.ATBUS_PROTOCOL_CONST_ATBUS_PROTOCOL_VERSION),
		AtbusProtocolMinVersion: uint64(wire.ATBUS_PROTOCOL_CONST_ATBUS_PROTOCOL_MINIMAL_VERSION),
	}
}

// A listener or version change preserves runtime edits. Only configuration
// publication imports metadata and area from the loaded protobuf.
func (app *AppInstance) buildLocalDiscovery(state runtimeConfig, previous *localDiscoverySnapshot) *localDiscoverySnapshot {
	cfg := state.pb
	d := app.newDiscoveryRecord(state)
	listenVersion := app.transport.bus.ListenVersion()
	listen, upstream, active := app.transport.bus.Info()
	if !active {
		listen = slices.Clone(cfg.GetBus().GetListen())
	}
	if previous == nil {
		d.Area = cfg.GetArea()
		d.Metadata = cfg.GetMetadata()
		d.Gateways = cfg.GetBus().GetGateways()
		d = d.Clone()
		d.MutableMetadata()
		d.Runtime = &pb.AtappDiscoveryRuntime{StatefulPodIndex: statefulPodIndex(d.Metadata.Name)}
	} else {
		old := previous.discovery
		d.Area, d.Metadata, d.Runtime, d.Gateways = old.Area, old.Metadata, old.Runtime, old.Gateways
	}
	d.Listen = listen
	topology := &pb.AtappTopologyInfo{
		Id: d.Id, Name: d.Name, Hostname: d.Hostname, Pid: d.Pid, Identity: d.Identity, Version: d.Version,
		UpstreamId: upstream,
	}
	topology.Data = cfg.GetBus().GetTopology().GetData()
	if old := app.transport.local.current.Load(); old != nil && proto.Equal(old.topology, topology) {
		topology = old.topology
	} else if topology.Data != nil {
		topology.Data = topology.Data.Clone()
	}
	return &localDiscoverySnapshot{
		discovery: d, topology: topology,
		listenVersion: listenVersion,
	}
}

// PackDiscovery returns a zero-copy view. Call ToMessage for an editable copy.
func (app *AppInstance) PackDiscovery() pb.Readonly_AtappDiscovery {
	return app.localDiscovery().discovery.AsReadonly()
}

// PackTopology returns a zero-copy view. Call ToMessage for an editable copy.
func (app *AppInstance) PackTopology() pb.Readonly_AtappTopologyInfo {
	c := &app.transport.local
	for {
		s := c.current.Load()
		if s == nil {
			s = app.localDiscovery()
		}
		upstream := app.transport.bus.UpstreamID()
		if s.topology.UpstreamId == upstream {
			return s.topology.AsReadonly()
		}
		// Upstream changes independently of configuration. Keep the old record
		// intact for lastTopology and share its immutable label data.
		next := *s
		t := s.topology
		next.topology = &pb.AtappTopologyInfo{
			Id: t.Id, Name: t.Name, Hostname: t.Hostname, Pid: t.Pid, Identity: t.Identity,
			Version: t.Version, Data: t.Data, UpstreamId: upstream,
		}
		if c.current.CompareAndSwap(s, &next) {
			return next.topology.AsReadonly()
		}
	}
}

func (app *AppInstance) setupTransport() {
	t := &app.transport
	t.waker = connectors.NewEndpointWaker(app)
	t.protocols = make(map[string]connectors.Connector)
	t.ids = make(map[uint64]*connectors.Endpoint)
	t.names = make(map[string]*connectors.Endpoint)
	t.keys = make(map[*connectors.Endpoint]endpointKey)
	app.AddConnector(&t.loop)
	app.AddConnector(&t.bus)
	t.bus.SetNowFunc(app.GetSysNow)
	// The connector holds its mutex while selecting a gateway. Rebuilding a
	// snapshot here would call bus.Info and acquire that same mutex again.
	t.bus.SetLocalMetadataSource(func() pb.Readonly_AtappMetadata {
		if s := t.local.current.Load(); s != nil {
			return s.discovery.Metadata.AsReadonly()
		}
		return pb.Readonly_AtappMetadata{}
	})
	t.bus.SetCommandHandler(app.discoveryCommand)
	app.discovery = modules.NewServiceDiscoveryModule(app)
	t.bus.SetDiscoverySet(app.discovery.GetGlobalDiscoverySet())
	app.discovery.AddOnTopologyInfoEvent(func(e modules.TopologyEvent) { t.bus.UpdateTopology(e.Type, e.Info) })
	app.discovery.AddOnNodeDiscoveryEvent(func(change modules.NodeEvent) {
		app.handleDiscoveryEvent(change.Type, change.Node)
	})
	_ = AtappAddModule(app, app.discovery) // The constructor registers the built-in module before Init.
}

func (app *AppInstance) handleDiscoveryEvent(event etcdcli.EtcdWatchEvent, n *etcdcli.EtcdDiscoveryNode) {
	if n == nil {
		return
	}
	t := &app.transport
	t.mu.Lock()
	registered := slices.Clone(t.registered)
	var ep, stale *connectors.Endpoint
	if event == etcdcli.WatchPut {
		id, name, _, active := n.GetRoutingKey()
		state := app.runtimeConfig()
		own := endpointKey{state.id, state.name}
		// Reserve both local keys even before the first loopback send. A
		// conflicting publication can invalidate a peer, never take over self.
		if active && own.overlaps(id, name) {
			if id != 0 && id != own.id && app.GetDiscoveryNodeByID(id) == n {
				stale = t.ids[id]
			} else if name != "" && name != own.name && app.GetDiscoveryNodeByName(name) == n {
				stale = t.names[name]
			}
			if stale != nil {
				t.forgetEndpoint(stale)
			}
		} else if active && (id == 0 || t.ids[id] != nil || (t.names[name] != nil && app.GetDiscoveryNodeByName(name) == n)) {
			ep, stale = t.stageCachedEndpoint(id, name, n)
		}
	}
	t.mu.Unlock()
	if stale != nil {
		stale.Reset()
	}
	if ep != nil {
		ep.FlushDiscovery()
	}
	for _, c := range registered {
		if observer, ok := c.(interface {
			OnDiscoveryEvent(etcdcli.EtcdWatchEvent, *etcdcli.EtcdDiscoveryNode)
		}); ok {
			observer.OnDiscoveryEvent(event, n)
		}
	}
}

func (app *AppInstance) GetEndpointByID(id uint64) *connectors.Endpoint {
	t := &app.transport
	if self := t.self.Load(); self != nil && id != 0 && self.id == id {
		return app.currentSelfEndpoint(self)
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.ids[id]
}

func (app *AppInstance) GetEndpointByName(name string) *connectors.Endpoint {
	t := &app.transport
	if self := t.self.Load(); self != nil && name != "" && self.name == name {
		return app.currentSelfEndpoint(self)
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.names[name]
}

func (app *AppInstance) GetDiscoveryNodeByID(id uint64) *etcdcli.EtcdDiscoveryNode {
	return app.discovery.GetGlobalDiscoverySet().GetNodeByID(id)
}

func (app *AppInstance) GetDiscoveryNodeByName(name string) *etcdcli.EtcdDiscoveryNode {
	return app.discovery.GetGlobalDiscoverySet().GetNodeByName(name)
}

func (app *AppInstance) MatchGateway(g pb.Readonly_AtappGateway) bool {
	d := app.PackDiscovery()
	return connectors.MatchGateway(g, d.GetHostname(), d.GetMetadata())
}

func (app *AppInstance) MutableEndpoint(n *etcdcli.EtcdDiscoveryNode) *connectors.Endpoint {
	return app.mutableEndpoint(n, app.transport.local.owns(n))
}

// Keep the origin of a local snapshot even if a concurrent reload publishes a newer one.
func (app *AppInstance) mutableEndpoint(n *etcdcli.EtcdDiscoveryNode, local bool) *connectors.Endpoint {
	if n == nil {
		return nil
	}
	t := &app.transport
	t.mu.RLock()
	id, name, version, active := n.GetRoutingKey()
	if !active {
		t.mu.RUnlock()
		return nil
	}
	var cached *connectors.Endpoint
	if id != 0 {
		cached = t.ids[id]
	} else {
		cached = t.names[name]
	}
	if app.IsClosing() {
		// During shutdown a sender may reuse a connection, but cannot rename
		// its destination or initiate a new one.
		if cached == nil || !t.keys[cached].matches(id, name) || !cached.HasConnectionHandle() {
			cached = nil
		}
		t.mu.RUnlock()
		return cached
	}
	if self := t.self.Load(); self != nil && self.overlaps(id, name) {
		t.mu.RUnlock()
		if !self.matches(id, name) {
			return nil
		}
		return app.currentSelfEndpoint(self)
	}
	if cached != nil && version != (etcdcli.EtcdDataVersion{}) &&
		cached.HasAppliedDiscovery(n, name, version, app.GetBusInheritedLabelsHash()) {
		t.mu.RUnlock()
		return cached
	}
	if cached != nil && !local && (id == 0 || t.keys[cached].name == name) {
		// An unversioned node can change without a watch notification.
		cached.StageDiscovery(n)
		t.mu.RUnlock()
		cached.FlushDiscovery()
		return cached
	}
	t.mu.RUnlock()

	// Re-read after acquiring the write lock. A watch can replace a worker's
	// selection or update the same discovery object between the two locks.
	t.mu.Lock()
	id, name, _, active = n.GetRoutingKey()
	if t.closed || !active || app.IsClosing() {
		t.mu.Unlock()
		return nil
	}
	state := app.runtimeConfig()
	own := endpointKey{state.id, state.name}
	if own.overlaps(id, name) {
		if !own.matches(id, name) {
			t.mu.Unlock()
			return nil
		}
		local = true
	}
	var stale *connectors.Endpoint
	if local {
		if self := t.self.Load(); self != nil {
			t.mu.Unlock()
			return app.currentSelfEndpoint(self)
		}
		// A publisher may have finished while we waited for the write lock.
		s := t.local.current.Load()
		if s == nil || s.listenVersion != t.bus.ListenVersion() {
			t.mu.Unlock()
			return app.mutableEndpoint(app.selfNode(), true)
		}
		n, id, name = s.node, s.discovery.Id, s.discovery.Name
	} else {
		cached, stale = t.stageCachedEndpoint(id, name, n)
		if cached != nil {
			t.mu.Unlock()
			if stale != nil {
				stale.Reset()
			}
			cached.FlushDiscovery()
			return cached
		}
	}
	var e *connectors.Endpoint
	e = connectors.NewEndpoint(0, 0, 0, func(m Message, c connectors.Code) {
		m.DirectSourceID = app.GetId()
		m.SourceId = e.GetID()
		m.SourceName = e.GetName()
		app.dispatchTransport(connectors.BusEvent{Message: m, Result: c, Response: true})
	}, t.waker)
	e.SetOnUpdateDiscovery(t.bus.ReloadEndpointDiscovery)
	e.SetOnConnect(app.connectEndpoint)
	e.StageDiscovery(n)
	gc := e.ReloadLimits(state.pb)
	e.SetGCTimepoint(app.GetSysNow().Add(gc))
	t.indexEndpoint(e, id, name)
	if local {
		t.self.Store(&localEndpoint{endpointKey: t.keys[e], ep: e, node: n})
	}
	t.mu.Unlock()
	if stale != nil {
		stale.Reset()
	}
	if local && !t.local.owns(n) {
		// Publication may have raced the first t.self.Store and seen no binding.
		app.refreshSelfEndpoint()
	}
	e.FlushDiscovery()
	return e
}

// connectEndpoint runs outside the endpoint and transport locks. FlushDiscovery
// serializes the initial attempt with retries triggered by subsequent PUTs.
func (app *AppInstance) connectEndpoint(e *connectors.Endpoint, n *etcdcli.EtcdDiscoveryNode) {
	if app.IsClosing() {
		return
	}
	t := &app.transport
	id := e.GetID()
	if target, _, _, active := n.GetRoutingKey(); !active || target != 0 && target != id {
		return
	}
	if self := t.self.Load(); self != nil && self.ep == e {
		h := connectors.NewConnectionHandle(&t.loop, id)
		if code, accepted := t.loop.OnStartConnect(n, e, connectors.SchemeLoopback+"://"+app.GetAppName(), h); code == connectors.OK && accepted {
			e.AddConnectionHandle(h)
		}
		return
	}
	triedAtbus := false
	for g := range n.IngressGateways {
		if !app.MatchGateway(g) {
			continue
		}
		scheme, _, _ := strings.Cut(g.GetAddress(), ":")
		t.mu.RLock()
		c := t.protocols[strings.ToLower(scheme)]
		t.mu.RUnlock()
		if c == nil {
			continue
		}
		// Atbus evaluates all ingress addresses while resolving the topology.
		if c == &t.bus && id != 0 {
			if triedAtbus {
				continue
			}
			triedAtbus = true
		}
		h := connectors.NewConnectionHandle(c, id)
		if code, accepted := c.OnStartConnect(n, e, g.GetAddress(), h); code == connectors.OK && accepted {
			e.AddConnectionHandle(h)
			break
		}
	}
}

func (app *AppInstance) SendMessageToNode(n *etcdcli.EtcdDiscoveryNode, msg *Message) error {
	if !app.IsInited() {
		return connectors.NotInitialized
	}
	if n == nil || msg == nil {
		return connectors.InvalidParams
	}
	return app.sendMessageToNode(n, msg, app.transport.local.owns(n))
}

func (app *AppInstance) sendMessageToNode(n *etcdcli.EtcdDiscoveryNode, msg *Message, local bool) error {
	e := app.mutableEndpoint(n, local)
	if e == nil {
		return connectors.NodeNotFound
	}
	return app.sendToEndpoint(e, msg)
}

func (app *AppInstance) selfNode() *etcdcli.EtcdDiscoveryNode {
	return app.localDiscovery().node
}

// Run after releasing the configuration locks. Discovery callbacks can reenter the app.
func (app *AppInstance) refreshSelfEndpoint(retired ...*connectors.Endpoint) {
	for _, ep := range retired {
		ep.Reset()
	}
	if self := app.transport.self.Load(); self != nil {
		app.currentSelfEndpoint(self)
	}
}

func (app *AppInstance) currentSelfEndpoint(self *localEndpoint) *connectors.Endpoint {
	n := app.selfNode()
	if n == self.node {
		return self.ep
	}
	// A watch, removal or another reader may have replaced the binding while we packed.
	t := &app.transport
	t.mu.Lock()
	if t.self.Load() != self || !t.local.owns(n) {
		t.mu.Unlock()
		return self.ep
	}
	self.ep.StageDiscovery(n)
	t.self.Store(&localEndpoint{endpointKey: self.endpointKey, ep: self.ep, node: n})
	t.mu.Unlock()
	self.ep.FlushDiscovery()
	return self.ep
}

func (app *AppInstance) SendMessage(id uint64, typ int32, data []byte) error {
	return app.SendMessageByIDWithOptions(id, &Message{Type: typ, Data: data})
}

func (app *AppInstance) SendMessageByIDWithOptions(id uint64, msg *Message) error {
	if !app.IsInited() {
		return connectors.NotInitialized
	}
	if msg == nil {
		return connectors.InvalidParams
	}
	if e := app.GetEndpointByID(id); e != nil {
		return app.sendToEndpoint(e, msg)
	}
	if id == app.GetId() {
		return app.sendMessageToNode(app.selfNode(), msg, true)
	}
	if n := app.discovery.GetGlobalDiscoverySet().GetNodeByID(id); n != nil {
		return app.SendMessageToNode(n, msg)
	}
	if app.CheckFlag(types.AppFlagDisableAtbusFallback) {
		return connectors.NodeNotFound
	}
	return app.transport.bus.OnSendForwardRequest(&connectors.ConnectionHandle{TargetID: id}, msg).Err()
}

func (app *AppInstance) SendMessageByName(name string, typ int32, data []byte) error {
	return app.SendMessageByNameWithOptions(name, &Message{Type: typ, Data: data})
}

func (app *AppInstance) SendMessageByNameWithOptions(name string, msg *Message) error {
	if !app.IsInited() {
		return connectors.NotInitialized
	}
	if msg == nil {
		return connectors.InvalidParams
	}
	if e := app.GetEndpointByName(name); e != nil {
		return app.sendToEndpoint(e, msg)
	}
	if name == app.GetAppName() {
		return app.sendMessageToNode(app.selfNode(), msg, true)
	}
	n := app.discovery.GetGlobalDiscoverySet().GetNodeByName(name)
	if n == nil {
		return connectors.NodeNotFound
	}
	return app.SendMessageToNode(n, msg)
}

func (app *AppInstance) sendToEndpoint(e *connectors.Endpoint, msg *Message) error {
	if app.IsClosing() && !e.HasConnectionHandle() {
		return connectors.NodeNotFound
	}
	return e.PushForwardMessage(msg, app.GetSysNow()).Err()
}

func (app *AppInstance) dispatchTransport(e connectors.BusEvent) int32 {
	if e.EndpointEvent != "" {
		var ret int32
		switch e.EndpointEvent {
		case AppEventShutdown:
			_ = app.Stop()
			return 0
		case AppEventConnected:
			if fn := app.GetEvtOnAppConnected(); fn != nil {
				ret = fn(app, e.BusEndpoint, int32(e.Result))
			}
		case AppEventDisconnected:
			if fn := app.GetEvtOnAppDisconnected(); fn != nil {
				ret = fn(app, e.BusEndpoint, int32(e.Result))
			}
		}
		if res := app.TriggerEvent(e.EndpointEvent, &AppActionSender{Data: AppActionData{App: app, PrivateData: e}}); res != 0 && ret == 0 {
			ret = int32(res)
		}
		return ret
	}
	var remote *connectors.Endpoint
	if e.Message.SourceId != 0 {
		remote = app.GetEndpointByID(e.Message.SourceId)
	}
	if remote == nil && e.Message.SourceName != "" {
		remote = app.GetEndpointByName(e.Message.SourceName)
	}
	if e.Message.SourceName == "" && remote != nil {
		e.Message.SourceName = remote.GetName()
	}
	sender := AppMessageSender{
		DirectSourceID: e.Message.DirectSourceID,
		ID:             e.Message.SourceId,
		Name:           e.Message.SourceName,
		Remote:         remote,
	}
	var ret int32
	name := AppEventForwardRequest
	if e.Response {
		name = AppEventForwardResponse
		if fn := app.GetEvtOnForwardResponse(); fn != nil {
			ret = fn(app, sender, e.Message, int32(e.Result))
		}
	} else {
		if fn := app.GetEvtOnForwardRequest(); fn != nil {
			ret = fn(app, sender, e.Message)
		}
	}
	if res := app.TriggerEvent(name, &AppActionSender{Data: AppActionData{App: app, MessageData: e.Message.Data, PrivateData: e}}); res != 0 && ret == 0 {
		ret = int32(res)
	}
	return ret
}

func (app *AppInstance) processTransport() {
	app.processTransportCount()
}

func (app *AppInstance) processTransportCount() int {
	t := &app.transport
	if !t.processing.CompareAndSwap(false, true) {
		return 0
	}
	defer t.processing.Store(false)
	now := app.GetSysNow()
	count := 0
	if node := t.bus.GetBusNode(); node != nil {
		processed, _ := node.Proc(now)
		count = int(processed)
	}
	events := t.bus.DrainEvents(now)
	// Bus I/O and the callbacks it produced can describe the same event.
	count = max(count, len(events))
	for _, ev := range events {
		app.dispatchTransport(ev)
	}
	if t.bus.TakeTopologyChanged() {
		app.discovery.SetMaybeUpdateKeepaliveTopologyValue()
	}
	limit := int(app.runtimeConfig().pb.GetBus().GetLoopTimes())
	for _, e := range t.waker.PopDue(now) {
		count += e.RetryPendingMessages(now, limit)
		if e.NeedsGC(now) {
			app.RemoveEndpoint(e)
		}
	}
	count += t.loop.Process(limit, func(msg Message) {
		msg.DirectSourceID = app.GetId()
		msg.SourceId = app.GetId()
		msg.SourceName = app.GetAppName()
		app.dispatchTransport(connectors.BusEvent{Message: msg})
	})
	return count
}

func (t *appTransport) reloadLimits(cfg *pb.AtappConfigure) {
	t.loop.SetBufferLimits(cfg.GetBus().GetSendBufferNumber(), cfg.GetBus().GetSendBufferSize())
	t.mu.RLock()
	defer t.mu.RUnlock()
	for e := range t.keys {
		e.ReloadLimits(cfg)
	}
}

func (app *AppInstance) closeTransport() {
	t := &app.transport
	t.mu.Lock()
	t.closed = true
	t.self.Store(nil)
	endpoints, registered := t.keys, t.registered
	t.registered = nil
	t.protocols = nil
	t.ids = nil
	t.names = nil
	t.keys = nil
	t.mu.Unlock()
	for e := range endpoints {
		e.Reset()
	}
	for _, c := range registered {
		if closer, ok := c.(interface{ Close() }); ok {
			closer.Close()
		}
	}
}

func (app *AppInstance) RemoveEndpointByID(id uint64) { app.RemoveEndpoints(id, "") }

func (app *AppInstance) RemoveEndpointByName(name string) {
	app.RemoveEndpoints(0, name)
}

// RemoveEndpoints detaches both matches before cancellation callbacks can reenter the app.
func (app *AppInstance) RemoveEndpoints(id uint64, name string) {
	t := &app.transport
	t.mu.Lock()
	byID := t.ids[id]
	if byID != nil {
		t.forgetEndpoint(byID)
	}
	byName := t.names[name]
	if byName != nil {
		t.forgetEndpoint(byName)
	}
	t.mu.Unlock()
	if byID != nil {
		byID.Reset()
	}
	if byName != nil {
		byName.Reset()
	}
}

func (app *AppInstance) RemoveEndpoint(ep *connectors.Endpoint) {
	if ep == nil {
		return
	}
	t := &app.transport
	t.mu.Lock()
	t.forgetEndpoint(ep)
	t.mu.Unlock()
	ep.Reset()
}

// Only remote peers may change indexes in place. Handles remain bound to the published bus ID.
// The caller holds t.mu and must reset the stale endpoint after unlocking.
func (t *appTransport) stageCachedEndpoint(id uint64, name string, n *etcdcli.EtcdDiscoveryNode) (cached, stale *connectors.Endpoint) {
	if id == 0 {
		// A name-only record carries no new bus binding.
		cached = t.names[name]
	} else {
		cached = t.ids[id]
		if cached == nil || t.keys[cached].name != name {
			if stale = t.names[name]; stale != nil {
				t.forgetEndpoint(stale)
			}
			if cached != nil {
				t.indexEndpoint(cached, id, name)
			}
		}
	}
	if cached != nil {
		cached.StageDiscovery(n)
	}
	return cached, stale
}

func (t *appTransport) indexEndpoint(ep *connectors.Endpoint, id uint64, name string) {
	if id == 0 && name == "" {
		return
	}
	key := endpointKey{id, name}
	if old, ok := t.keys[ep]; ok {
		if old == key {
			return
		}
		t.forgetEndpoint(ep)
	}
	if id != 0 {
		t.ids[id] = ep
	}
	if name != "" {
		t.names[name] = ep
	}
	t.keys[ep] = key
}

func (t *appTransport) forgetEndpoint(ep *connectors.Endpoint) {
	if self := t.self.Load(); self != nil && self.ep == ep {
		t.self.Store(nil)
	}
	key := t.keys[ep]
	if t.ids[key.id] == ep {
		delete(t.ids, key.id)
	}
	if t.names[key.name] == ep {
		delete(t.names, key.name)
	}
	delete(t.keys, ep)
}

func statefulPodIndex(podName string) int32 {
	const unknownPodIndex int32 = -1
	index := unknownPodIndex

	// 这里遵从K8S的Stateful Pod的规则
	if i := strings.LastIndexByte(podName, '-'); i >= 0 {
		if v, err := strconv.ParseUint(podName[i+1:], 10, 31); err == nil {
			index = int32(v)
		}
	}
	return index
}

func (app *AppInstance) GetRuntimeStatefulPodIndex() int32 {
	return app.localDiscovery().discovery.Runtime.StatefulPodIndex
}
