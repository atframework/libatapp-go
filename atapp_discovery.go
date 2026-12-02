package libatapp

import (
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/atframework/libatapp-go/connectors"
	"github.com/atframework/libatapp-go/etcdcli"
	"github.com/atframework/libatapp-go/modules"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	types "github.com/atframework/libatapp-go/types"
	wire "github.com/atframework/libatbus-go/protocol"
)

type appTransport struct {
	mu         sync.RWMutex
	protocols  map[string]connectors.Connector
	registered []connectors.Connector
	waker      *connectors.EndpointWaker
	ids        map[uint64]*connectors.Endpoint
	names      map[string]*connectors.Endpoint
	bus        connectors.ConnectorAtbus
	loop       connectors.ConnectorLoopback
	closed     bool
}

func NewAppInstance() *AppInstance { return CreateAppInstance().(*AppInstance) }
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
		return connectors.Code(-105)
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
	app.AddConnector(&t.loop)
	app.AddConnector(&t.bus)
	t.bus.SetCommandHandler(app.discoveryCommand)
	app.discovery = modules.NewServiceDiscoveryModule(app)
	t.bus.SetDiscoverySet(app.discovery.GetGlobalDiscoverySet())
	app.discovery.AddOnTopologyInfoEvent(func(e modules.TopologyEvent) { t.bus.UpdateTopology(e.Type, e.Info) })
	app.discovery.AddOnNodeDiscoveryEvent(func(change modules.NodeEvent) {
		event, n := change.Type, change.Node
		info := n.GetDiscoveryInfo()
		t.mu.RLock()
		registered := slices.Clone(t.registered)
		ep := t.ids[info.Id]
		if ep == nil {
			ep = t.names[info.Name]
		}
		t.mu.RUnlock()
		if ep != nil {
			if event == etcdcli.WatchDelete {
				app.RemoveEndpoint(ep)
			} else {
				ep.UpdateDiscovery(n)
			}
		}
		for _, c := range registered {
			if observer, ok := c.(interface {
				OnDiscoveryEvent(etcdcli.EtcdWatchEvent, *etcdcli.EtcdDiscoveryNode)
			}); ok {
				observer.OnDiscoveryEvent(event, n)
			}
		}
	})
	_ = AtappAddModule(app, app.discovery) // The constructor registers the built-in module before Init.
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
	info := n.GetDiscoveryInfo()
	if info == nil {
		return nil
	}
	t := &app.transport
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	e := t.ids[info.Id]
	var displaced *connectors.Endpoint
	if named := t.names[info.Name]; named != nil && named != e {
		displaced, e = e, named
	}
	if e != nil {
		if displaced != nil {
			t.forgetEndpoint(displaced)
		}
		if info.Id != 0 {
			t.ids[info.Id] = e
		}
		if info.Name != "" {
			t.names[info.Name] = e
		}
		e.UpdateDiscovery(n)
		t.mu.Unlock()
		if displaced != nil {
			displaced.Reset()
		}
		return e
	}
	cfg := app.runtimeConfig().pb
	e = connectors.NewEndpoint(cfg.GetTimer().GetMessageTimeout().AsDuration(), cfg.GetBus().GetSendBufferSize(), cfg.GetBus().GetSendBufferNumber(), func(m Message, c connectors.Code) {
		app.dispatchTransport(connectors.BusEvent{Message: m, Result: c, Response: true})
	}, t.waker)
	e.UpdateDiscovery(n)
	gc := cfg.GetTimer().GetEndpointGcTimeout().AsDuration()
	if gc < 0 {
		gc = 60 * time.Second
	}
	e.SetGCTimepoint(time.Now().Add(gc))
	if info.Id != 0 {
		t.ids[info.Id] = e
	}
	if info.Name != "" {
		t.names[info.Name] = e
	}
	t.mu.Unlock()
	if (info.Id == 0 || info.Id == app.GetId()) && (info.Name == "" || info.Name == app.GetAppName()) {
		h := connectors.NewConnectionHandle(&t.loop, info.Id)
		h.SetReady(true)
		e.AddConnectionHandle(h)
		return e
	}
	n.ResetIngressIndex()
	for range n.GetIngressSize() {
		g := n.NextIngressGateway()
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
		h := connectors.NewConnectionHandle(c, info.Id)
		if code, accepted := c.OnStartConnect(n, e, g.Address, h); code == 0 && accepted {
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
		return connectors.Code(-1)
	}
	e := app.MutableEndpoint(n)
	if e == nil {
		return connectors.Closing
	}
	return e.PushForwardMessage(msg, time.Now()).Err()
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
		return connectors.Code(-1)
	}
	if e := app.GetEndpointByID(id); e != nil {
		return e.PushForwardMessage(msg, time.Now()).Err()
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
		return connectors.Code(-1)
	}
	if e := app.GetEndpointByName(name); e != nil {
		return e.PushForwardMessage(msg, time.Now()).Err()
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
func (app *AppInstance) dispatchTransport(e connectors.BusEvent) {
	if e.EndpointEvent != "" {
		app.TriggerEvent(e.EndpointEvent, &AppActionSender{Data: AppActionData{App: app, PrivateData: e}})
		return
	}
	if e.Message.SourceName == "" && e.Message.SourceId != 0 {
		if ep := app.GetEndpointByID(e.Message.SourceId); ep != nil {
			e.Message.SourceName = ep.GetName()
		}
	}
	name := "forward_request"
	if e.Response {
		name = "forward_response"
	}
	app.TriggerEvent(name, &AppActionSender{Data: AppActionData{App: app, MessageData: e.Message.Data, PrivateData: e}})
}
func (app *AppInstance) processTransport() {
	t := &app.transport
	now := time.Now()
	for _, ev := range t.bus.Process(now) {
		app.dispatchTransport(ev)
	}
	if t.bus.TakeTopologyChanged() {
		app.discovery.SetMaybeUpdateKeepaliveTopologyValue()
	}
	limit := int(app.runtimeConfig().pb.GetBus().GetLoopTimes())
	for _, e := range t.waker.PopDue(now) {
		e.RetryPendingMessages(now, limit)
		if e.NeedsGC(now) {
			app.RemoveEndpoint(e)
		}
	}
	t.loop.Process(limit, func(msg Message) {
		msg.DirectSourceID = app.GetId()
		msg.SourceId = app.GetId()
		msg.SourceName = app.GetAppName()
		app.dispatchTransport(connectors.BusEvent{Message: msg})
	})
}
func (app *AppInstance) closeTransport() {
	t := &app.transport
	t.mu.Lock()
	t.closed = true
	ids, names, registered := t.ids, t.names, t.registered
	t.registered = nil
	t.protocols = nil
	t.ids = nil
	t.names = nil
	t.mu.Unlock()
	for _, e := range ids {
		e.Reset()
	}
	for _, e := range names {
		e.Reset()
	}
	for _, c := range registered {
		if closer, ok := c.(interface{ Close() }); ok {
			closer.Close()
		}
	}
}

func (app *AppInstance) RemoveEndpointByID(id uint64) { app.RemoveEndpoint(app.GetEndpointByID(id)) }
func (app *AppInstance) RemoveEndpointByName(name string) {
	app.RemoveEndpoint(app.GetEndpointByName(name))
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

func (t *appTransport) forgetEndpoint(ep *connectors.Endpoint) {
	for id, e := range t.ids {
		if e == ep {
			delete(t.ids, id)
		}
	}
	for name, e := range t.names {
		if e == ep {
			delete(t.names, name)
		}
	}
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
