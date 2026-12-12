package connectors

import (
	"maps"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
	types "github.com/atframework/libatapp-go/types"
)

type Code = types.ErrorType

const (
	OK                 Code = types.EN_ATAPP_ERR_SUCCESS
	BufferLimit        Code = -4
	Closing            Code = -15
	NodeNotFound       Code = -65
	InvalidID          Code = -66
	NoConnection       Code = -67
	NodeTimeout        Code = -211
	NotInitialized     Code = types.EN_ATAPP_ERR_NOT_INITED
	TopologyUnknown    Code = types.EN_ATAPP_ERR_TOPOLOGY_UNKNOWN
	DiscoveryNotFound  Code = types.EN_ATAPP_ERR_DISCOVERY_NOT_FOUND
	TopologyDenied     Code = types.EN_ATAPP_ERR_TOPOLOGY_DENY
	NoAvailableAddress Code = types.EN_ATAPP_ERR_NO_AVAILABLE_ADDRESS
	TryNext            Code = types.EN_ATAPP_ERR_TRY_NEXT
)

type AddressType uint32

const (
	AddressNone   AddressType = 0
	AddressDuplex AddressType = 1 << (iota - 1)
	AddressSimplex
	AddressLocalHost
	AddressLocalProcess
)

type Connector interface {
	GetSupportProtocols() []string
	OnStartConnect(*etcdcli.EtcdDiscoveryNode, *Endpoint, string, *ConnectionHandle) (Code, bool)
	OnSendForwardRequest(*ConnectionHandle, *types.Message) Code
	OnCloseConnection(*ConnectionHandle)
}
type ConnectionHandle struct {
	Connector Connector
	TargetID  uint64
	closing   atomic.Bool
	ready     atomic.Bool
	types.PrivateData
	destroyMu sync.Mutex
	onDestroy func(*ConnectionHandle)
	allocated bool
	endpoint  atomic.Pointer[Endpoint]
}

func NewConnectionHandle(c Connector, id uint64) *ConnectionHandle {
	return &ConnectionHandle{Connector: c, TargetID: id, allocated: true}
}
func (h *ConnectionHandle) SetOnDestroy(fn func(*ConnectionHandle)) {
	h.destroyMu.Lock()
	defer h.destroyMu.Unlock()
	if h.allocated {
		if h.onDestroy == nil && fn != nil {
			runtime.SetFinalizer(h, (*ConnectionHandle).Destroy)
		}
		if h.onDestroy != nil && fn == nil {
			runtime.SetFinalizer(h, nil)
		}
	}
	h.onDestroy = fn
}
func (h *ConnectionHandle) ResetOnDestroy() { h.SetOnDestroy(nil) }
func (h *ConnectionHandle) GetOnDestroy() func(*ConnectionHandle) {
	h.destroyMu.Lock()
	defer h.destroyMu.Unlock()
	return h.onDestroy
}

// Destroy invokes the destruction hook before releasing the handle.
func (h *ConnectionHandle) Destroy() {
	h.destroyMu.Lock()
	fn := h.onDestroy
	h.onDestroy = nil
	if h.allocated && fn != nil {
		runtime.SetFinalizer(h, nil)
	}
	h.destroyMu.Unlock()
	defer h.Close()
	if fn != nil {
		fn(h)
	}
}
func (h *ConnectionHandle) SetReady(state ...bool) {
	ready := len(state) == 0 || state[0]
	if ready && h.closing.Load() {
		return
	}
	if h.ready.Swap(ready) != ready {
		if ep := h.endpoint.Load(); ep != nil {
			ep.reschedule()
		}
	}
}
func (h *ConnectionHandle) IsReady() bool          { return h != nil && !h.closing.Load() && h.ready.Load() }
func (h *ConnectionHandle) IsClosing() bool        { return h.closing.Load() }
func (h *ConnectionHandle) GetEndpoint() *Endpoint { return h.endpoint.Load() }
func (h *ConnectionHandle) GetConnector() Connector {
	if h.IsClosing() {
		return nil
	}
	return h.Connector
}
func (h *ConnectionHandle) SetUnready() { h.SetReady(false) }
func (h *ConnectionHandle) Close() {
	if h.closing.Swap(true) {
		return
	}
	h.SetReady(false)
	if ep := h.endpoint.Load(); ep != nil {
		ep.RemoveConnectionHandle(h)
	}
	if h.Connector != nil {
		h.Connector.OnCloseConnection(h)
	}
}

func MatchGateway(g *pb.AtappGateway, hostname string, m *pb.AtappMetadata) bool {
	if g.GetAddress() == "" || g.MatchScope != "" && g.MatchScope != m.GetScope() {
		return false
	}
	match := func(items []string, key string) bool {
		required := false
		for _, it := range items {
			if it == "" {
				continue
			}
			required = true
			if it == key {
				return true
			}
		}
		return !required
	}
	if !match(g.MatchHosts, hostname) || !match(g.MatchNamespaces, m.GetNamespaceName()) {
		return false
	}
	for k, v := range g.MatchLabels {
		if k != "" && v != "" && m.GetLabels()[k] != v {
			return false
		}
	}
	return true
}

type pendingMessage struct {
	msg     types.Message
	expires time.Time
}
type Endpoint struct {
	waker                      *EndpointWaker
	discovery                  *etcdcli.EtcdDiscoveryNode
	appliedVersion             etcdcli.EtcdDataVersion
	appliedInheritedLabelsHash uint64
	onUpdateDiscovery          func(*etcdcli.EtcdDiscoveryNode)
	gc, wake                   time.Time
	mu                         sync.Mutex
	handles                    []*ConnectionHandle
	queue                      []pendingMessage
	bytes, maxBytes, maxCount  uint64
	timeout                    time.Duration
	gcTimeout                  time.Duration
	closed, sending            bool
	response                   func(types.Message, Code)
}

func NewEndpoint(timeout time.Duration, maxBytes, maxCount uint64, response func(types.Message, Code), wakers ...*EndpointWaker) *Endpoint {
	e := &Endpoint{timeout: timeout, gcTimeout: 60 * time.Second, maxBytes: maxBytes, maxCount: maxCount, response: response}
	if len(wakers) != 0 {
		e.waker = wakers[0]
	}
	return e
}

// ReloadLimits applies limits to future sends and returns the GC delay without moving existing deadlines.
func (e *Endpoint) ReloadLimits(cfg *pb.AtappConfigure) time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.maxBytes, e.maxCount = cfg.GetBus().GetSendBufferSize(), cfg.GetBus().GetSendBufferNumber()
	e.timeout = cfg.GetTimer().GetMessageTimeout().AsDuration()
	if e.timeout <= 0 {
		e.timeout = 5 * time.Second
	}
	gc := cfg.GetTimer().GetEndpointGcTimeout()
	e.gcTimeout = gc.AsDuration()
	if gc == nil || e.gcTimeout < 0 {
		e.gcTimeout = 60 * time.Second
	}
	return e.gcTimeout
}

func (e *Endpoint) AddConnectionHandle(h *ConnectionHandle) {
	if h == nil || h.Connector == nil {
		return
	}
	e.mu.Lock()
	if !e.closed && !h.IsClosing() {
		if !h.endpoint.CompareAndSwap(nil, e) {
			e.mu.Unlock()
			return
		}
		if h.IsClosing() {
			h.endpoint.CompareAndSwap(e, nil)
			e.mu.Unlock()
			return
		}
		e.handles = append(e.handles, h)
		e.mu.Unlock()
		e.reschedule()
		return
	}
	e.mu.Unlock()
	h.Close()
}
func (e *Endpoint) ready() *ConnectionHandle {
	for _, h := range e.handles {
		if h.IsReady() {
			return h
		}
	}
	return nil
}
func (e *Endpoint) GetReadyConnectionHandle() *ConnectionHandle {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ready()
}
func cloneMessage(m types.Message) types.Message {
	m.Data = slices.Clone(m.Data)
	m.Metadata = maps.Clone(m.Metadata)
	if m.ProtocolMetadata != nil {
		m.ProtocolMetadata = m.ProtocolMetadata.Clone()
	}
	return m
}
func (e *Endpoint) failed(m types.Message, c Code) {
	if e.response != nil {
		e.response(m, c)
	}
}
func (e *Endpoint) PushForwardMessage(msg *types.Message, now time.Time) Code {
	if msg == nil {
		return InvalidID
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		e.failed(*msg, Closing)
		return Closing
	}
	if len(msg.Data) == 0 {
		e.mu.Unlock()
		return OK
	}
	h := e.ready()
	direct := len(e.queue) == 0 && !e.sending && h != nil
	if direct {
		e.sending = true
		e.mu.Unlock()
		code := h.Connector.OnSendForwardRequest(h, msg)
		e.mu.Lock()
		e.sending = false
		if code != InvalidID && code != NoConnection {
			e.mu.Unlock()
			if code != OK {
				e.failed(*msg, code)
			}
			return code
		}
		if e.closed {
			e.mu.Unlock()
			e.failed(*msg, Closing)
			return Closing
		}
	}
	size := uint64(len(msg.Data))
	if e.maxCount > 0 && uint64(len(e.queue)) >= e.maxCount || e.maxBytes > 0 && (size > e.maxBytes || e.bytes > e.maxBytes-size) {
		e.mu.Unlock()
		e.failed(*msg, BufferLimit)
		return BufferLimit
	}
	item := pendingMessage{cloneMessage(*msg), now.Add(e.timeout)}
	if direct {
		e.queue = slices.Insert(e.queue, 0, item)
	} else {
		e.queue = append(e.queue, item)
	}
	e.bytes += size
	e.mu.Unlock()
	e.reschedule()
	return OK
}
func (e *Endpoint) RetryPendingMessages(now time.Time, maxCount int) int {
	e.mu.Lock()
	if e.sending || e.closed {
		e.mu.Unlock()
		return 0
	}
	e.sending = true
	count := 0
	sent := 0
	for remaining := len(e.queue); remaining > 0 && len(e.queue) > 0 && !e.closed; remaining-- {
		h := e.ready()
		if maxCount > 0 && sent >= maxCount {
			break
		}
		send := h != nil
		item := e.queue[0]
		if !send && now.Before(item.expires) {
			break
		}
		e.queue[0] = pendingMessage{}
		e.queue = e.queue[1:]
		e.bytes -= uint64(len(item.msg.Data))
		e.mu.Unlock()
		code := NodeTimeout
		if send {
			sent++
			code = h.Connector.OnSendForwardRequest(h, &item.msg)
		}
		if code != OK {
			e.failed(item.msg, code)
		}
		count++
		e.mu.Lock()
	}
	e.sending = false
	e.mu.Unlock()
	e.reschedule()
	return count
}
func (e *Endpoint) CancelPendingMessages() {
	e.mu.Lock()
	q := e.queue
	notify := e.ready() != nil
	e.queue = nil
	e.bytes = 0
	e.mu.Unlock()
	e.reschedule()
	if notify {
		for _, p := range q {
			e.failed(p.msg, Closing)
		}
	}
}
func (e *Endpoint) Reset() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	e.mu.Unlock()
	e.CancelPendingMessages()
	e.mu.Lock()
	handles := e.handles
	e.handles = nil
	e.mu.Unlock()
	for _, h := range handles {
		h.endpoint.CompareAndSwap(e, nil)
		h.SetReady(false)
		h.Close()
	}
}
func (e *Endpoint) GetPendingMessageCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.queue)
}

func (e *Endpoint) SetOnUpdateDiscovery(fn func(*etcdcli.EtcdDiscoveryNode)) {
	e.mu.Lock()
	e.onUpdateDiscovery = fn
	e.mu.Unlock()
}

func (e *Endpoint) now() time.Time {
	if owner := e.GetOwner(); owner != nil {
		return owner.GetSysNow()
	}
	return time.Now()
}

func (e *Endpoint) UpdateDiscovery(n *etcdcli.EtcdDiscoveryNode) {
	var currentInheritedHash uint64
	if owner, ok := e.GetOwner().(interface{ GetBusInheritedLabelsHash() uint64 }); ok {
		currentInheritedHash = owner.GetBusInheritedLabelsHash()
	}
	e.mu.Lock()
	e.discovery = n
	if n == nil {
		e.appliedVersion = etcdcli.EtcdDataVersion{}
		e.appliedInheritedLabelsHash = 0
		e.mu.Unlock()
		return
	}
	ver := n.GetVersion()
	if (ver.CreateRevision != 0 || ver.ModifyRevision != 0 || ver.Version != 0) &&
		e.appliedVersion == ver &&
		e.appliedInheritedLabelsHash == currentInheritedHash {
		e.mu.Unlock()
		return
	}
	e.appliedVersion = ver
	e.appliedInheritedLabelsHash = currentInheritedHash
	hook := e.onUpdateDiscovery
	e.mu.Unlock()
	if hook != nil {
		hook(n)
	}
}
func (e *Endpoint) GetDiscovery() *etcdcli.EtcdDiscoveryNode {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.discovery
}
func (e *Endpoint) GetID() uint64 {
	if n := e.GetDiscovery(); n != nil {
		return n.GetDiscoveryInfo().Id
	}
	return 0
}
func (e *Endpoint) GetName() string {
	if n := e.GetDiscovery(); n != nil {
		return n.GetDiscoveryInfo().Name
	}
	return ""
}
func (e *Endpoint) GetPendingMessageSize() uint64 { e.mu.Lock(); defer e.mu.Unlock(); return e.bytes }
func (e *Endpoint) SetGCTimeout(timeout time.Duration) {
	e.mu.Lock()
	e.gcTimeout = timeout
	e.mu.Unlock()
}
func (e *Endpoint) SetGCTimepoint(t time.Time) { e.mu.Lock(); e.gc = t; e.mu.Unlock(); e.reschedule() }
func (e *Endpoint) NeedsGC(now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.handles) == 0 && !e.gc.IsZero() && !now.Before(e.gc)
}
func (e *Endpoint) RemoveConnectionHandle(h *ConnectionHandle) {
	e.mu.Lock()
	i := slices.Index(e.handles, h)
	if i >= 0 {
		e.handles = slices.Delete(e.handles, i, i+1)
		h.endpoint.CompareAndSwap(e, nil)
		if len(e.handles) == 0 {
			e.gc = e.now().Add(e.gcTimeout)
		}
	}
	e.mu.Unlock()
	if i >= 0 {
		e.reschedule()
		h.SetReady(false)
		h.Close()
	}
}

func (e *Endpoint) HasConnectionHandle() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.handles) > 0
}
func (e *Endpoint) GetOwner() types.AppImpl {
	if e.waker == nil {
		return nil
	}
	return e.waker.owner
}
func (e *Endpoint) GetGCTimepoint() time.Time { e.mu.Lock(); defer e.mu.Unlock(); return e.gc }
func (e *Endpoint) GetNextPendingMessageTimeout() time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.queue) == 0 {
		return time.Time{}
	}
	return e.queue[0].expires
}
func (e *Endpoint) AddWaker(at time.Time) {
	e.mu.Lock()
	if e.wake.IsZero() || at.Before(e.wake) {
		e.wake = at
	}
	e.mu.Unlock()
	e.reschedule()
}
