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
	closed     bool
}

type endpointKey struct {
	id   uint64
	name string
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
	return listener.OnStartListen(addr)
}

func (app *AppInstance) Listen(addr string) error { return app.listen(addr).Err() }

func (app *AppInstance) PackDiscovery() *pb.AtappDiscovery {
	state := app.runtimeConfig()
	cfg := state.pb
	index := statefulPodIndex(cfg.GetMetadata().GetName())
	out := &pb.AtappDiscovery{Id: state.id, Name: state.name, Hostname: state.host, Pid: int32(os.Getpid()), Identity: cfg.GetIdentity(), HashCode: state.hash, TypeId: cfg.GetTypeId(), TypeName: cfg.GetTypeName(), Version: app.GetAppVersion(), Runtime: &pb.AtappDiscoveryRuntime{StatefulPodIndex: index}, Metadata: cfg.GetMetadata().Clone(), Listen: cfg.GetBus().GetListen(), Gateways: cfg.GetBus().GetGateways(), AtbusProtocolVersion: uint64(wire.ATBUS_PROTOCOL_CONST_ATBUS_PROTOCOL_VERSION), AtbusProtocolMinVersion: uint64(wire.ATBUS_PROTOCOL_CONST_ATBUS_PROTOCOL_MINIMAL_VERSION)}
	if cfg.GetArea() != nil {
		out.Area = cfg.Area
	}
	if listen, _, ok := app.transport.bus.Info(); ok {
		out.Listen = listen
	}
	return out.Clone()
}

func (app *AppInstance) PackTopology() *pb.AtappTopologyInfo {
	state := app.runtimeConfig()
	cfg := state.pb
	_, up, _ := app.transport.bus.Info()
	out := &pb.AtappTopologyInfo{Id: state.id, Name: state.name, Pid: int32(os.Getpid()), Hostname: state.host, Identity: cfg.GetIdentity(), Version: app.GetAppVersion(), UpstreamId: up, Data: cfg.GetBus().GetTopology().GetData()}
	return out.Clone()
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
		id, name, _, _ := n.GetRoutingKey()
		// Only a published replacement can evict a connected peer by name alone.
		if id == 0 || t.ids[id] != nil || (t.names[name] != nil && app.GetDiscoveryNodeByName(name) == n) {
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
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.ids[id]
}

func (app *AppInstance) GetEndpointByName(name string) *connectors.Endpoint {
	t := &app.transport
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

func (app *AppInstance) MatchGateway(g *pb.AtappGateway) bool {
	state := app.runtimeConfig()
	return connectors.MatchGateway(g, state.host, state.pb.GetMetadata())
}

func (app *AppInstance) MutableEndpoint(n *etcdcli.EtcdDiscoveryNode) *connectors.Endpoint {
	if app.IsClosing() || n == nil {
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
	// A versioned hit only needs the primary lookup. The watch maintains both indexes.
	if cached != nil && version != (etcdcli.EtcdDataVersion{}) &&
		cached.HasAppliedDiscovery(n, name, version, app.GetBusInheritedLabelsHash()) {
		t.mu.RUnlock()
		return cached
	}
	if cached != nil && (id == 0 || t.keys[cached].name == name) {
		// A local, unversioned node can change without a watch notification.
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
	if t.closed || !active {
		t.mu.Unlock()
		return nil
	}
	cached, stale := t.stageCachedEndpoint(id, name, n)
	if cached != nil {
		t.mu.Unlock()
		if stale != nil {
			stale.Reset()
		}
		cached.FlushDiscovery()
		return cached
	}
	cfg := app.runtimeConfig().pb
	var e *connectors.Endpoint
	e = connectors.NewEndpoint(0, 0, 0, func(m Message, c connectors.Code) {
		m.DirectSourceID = app.GetId()
		m.SourceId = e.GetID()
		m.SourceName = e.GetName()
		app.dispatchTransport(connectors.BusEvent{Message: m, Result: c, Response: true})
	}, t.waker)
	e.SetOnUpdateDiscovery(t.bus.ReloadEndpointDiscovery)
	e.StageDiscovery(n)
	gc := e.ReloadLimits(cfg)
	e.SetGCTimepoint(app.GetSysNow().Add(gc))
	t.indexEndpoint(e, id, name)
	t.mu.Unlock()
	if stale != nil {
		stale.Reset()
	}
	e.FlushDiscovery()
	if (id == 0 || id == app.GetId()) && (name == "" || name == app.GetAppName()) {
		h := connectors.NewConnectionHandle(&t.loop, id)
		if code, accepted := t.loop.OnStartConnect(n, e, "loopback://"+app.GetAppName(), h); code == connectors.OK && accepted {
			e.AddConnectionHandle(h)
		}
		return e
	}
	triedAtbus := false
	for g := range n.IngressGateways {
		if !connectors.MatchGateway(g, app.runtimeConfig().host, cfg.GetMetadata()) {
			continue
		}
		scheme, _, _ := strings.Cut(g.Address, ":")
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
		if code, accepted := c.OnStartConnect(n, e, g.Address, h); code == connectors.OK && accepted {
			e.AddConnectionHandle(h)
			break
		}
	}
	return e
}

func (app *AppInstance) SendMessageToNode(n *etcdcli.EtcdDiscoveryNode, msg *Message) error {
	if !app.IsInited() {
		return connectors.NotInitialized
	}
	if n == nil {
		return connectors.InvalidParams
	}
	e := app.MutableEndpoint(n)
	if e == nil {
		return connectors.NodeNotFound
	}
	return e.PushForwardMessage(msg, app.GetSysNow()).Err()
}

func (app *AppInstance) selfNode() *etcdcli.EtcdDiscoveryNode {
	n := etcdcli.NewEtcdDiscoveryNode()
	n.CopyFrom(app.PackDiscovery(), etcdcli.EtcdDataVersion{}, 0)
	return n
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
		return e.PushForwardMessage(msg, app.GetSysNow()).Err()
	}
	if id == app.GetId() {
		return app.SendMessageToNode(app.selfNode(), msg)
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
		return e.PushForwardMessage(msg, app.GetSysNow()).Err()
	}
	if name == app.GetAppName() {
		return app.SendMessageToNode(app.selfNode(), msg)
	}
	n := app.discovery.GetGlobalDiscoverySet().GetNodeByName(name)
	if n == nil {
		return connectors.NodeNotFound
	}
	return app.SendMessageToNode(n, msg)
}

func (app *AppInstance) dispatchTransport(e connectors.BusEvent) int32 {
	if e.EndpointEvent != "" {
		var ret int32
		switch e.EndpointEvent {
		case "app_shutdown":
			_ = app.Stop()
			return 0
		case "app_connected":
			if fn := app.GetEvtOnAppConnected(); fn != nil {
				ret = fn(app, e.BusEndpoint, int32(e.Result))
			}
		case "app_disconnected":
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
	name := "forward_request"
	if e.Response {
		name = "forward_response"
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

// Handles are bound to the published bus ID, even if the discovery node changes in place.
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
	index := int32(-1)

	if i := strings.LastIndexByte(podName, '-'); i >= 0 {
		if v, err := strconv.ParseUint(podName[i+1:], 10, 31); err == nil {
			index = int32(v)
		}
	}
	return index
}

func (app *AppInstance) GetRuntimeStatefulPodIndex() int32 {
	return statefulPodIndex(app.runtimeConfig().pb.GetMetadata().GetName())
}
