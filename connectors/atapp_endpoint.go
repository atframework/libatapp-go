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
	ec "github.com/atframework/libatbus-go/error_code"
)

const (
	defaultEndpointGCTimeout = 60 * time.Second
	fallbackMessageTimeout   = 5 * time.Second
)

type Code = types.ErrorType

const (
	OK                  Code = types.EN_ATAPP_ERR_SUCCESS
	InvalidParams            = Code(ec.EN_ATBUS_ERR_PARAMS)
	BufferLimit              = Code(ec.EN_ATBUS_ERR_BUFF_LIMIT)
	Closing                  = Code(ec.EN_ATBUS_ERR_CLOSING)
	NodeNotFound             = Code(ec.EN_ATBUS_ERR_ATNODE_NOT_FOUND)
	InvalidID                = Code(ec.EN_ATBUS_ERR_ATNODE_INVALID_ID)
	NoConnection             = Code(ec.EN_ATBUS_ERR_ATNODE_NO_CONNECTION)
	ChannelNotSupported      = Code(ec.EN_ATBUS_ERR_CHANNEL_NOT_SUPPORT)
	NodeTimeout              = Code(ec.EN_ATBUS_ERR_NODE_TIMEOUT)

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

func (h *ConnectionHandle) IsReady() bool { return h != nil && !h.closing.Load() && h.ready.Load() }

func (h *ConnectionHandle) IsClosing() bool { return h.closing.Load() }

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

func MatchGateway(g pb.Readonly_AtappGateway, hostname string, m pb.Readonly_AtappMetadata) bool {
	if g.GetAddress() == "" || g.GetMatchScope() != "" && g.GetMatchScope() != m.GetScope() {
		return false
	}
	match := func(items pb.ReadonlySlice[string], key string) bool {
		required := false
		for _, it := range items.All() {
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
	if !match(g.GetMatchHosts(), hostname) || !match(g.GetMatchNamespaces(), m.GetNamespaceName()) {
		return false
	}
	for k, v := range g.GetMatchLabels().All() {
		if label, _ := m.GetLabels().Get(k); k != "" && v != "" && label != v {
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
	appliedID                  uint64
	appliedName                string
	appliedVersion             etcdcli.EtcdDataVersion
	appliedInheritedLabelsHash uint64
	onUpdateDiscovery          func(*etcdcli.EtcdDiscoveryNode)
	onConnect                  func(*Endpoint, *etcdcli.EtcdDiscoveryNode)
	notifyPending, notifying   bool
	gc, wake                   time.Time
	mu                         sync.Mutex
	handles                    []*ConnectionHandle
	queue                      []pendingMessage
	bytes, maxBytes, maxCount  uint64
	retryBytes                 uint64
	timeout                    time.Duration
	gcTimeout                  time.Duration
	closed, sending            bool
	response                   func(types.Message, Code)
}

func NewEndpoint(timeout time.Duration, maxBytes, maxCount uint64, response func(types.Message, Code), wakers ...*EndpointWaker) *Endpoint {
	e := &Endpoint{timeout: timeout, gcTimeout: defaultEndpointGCTimeout, maxBytes: maxBytes, maxCount: maxCount, response: response}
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
		e.timeout = fallbackMessageTimeout
	}
	gc := cfg.GetTimer().GetEndpointGcTimeout()
	e.gcTimeout = gc.AsDuration()
	if gc == nil || e.gcTimeout < 0 {
		e.gcTimeout = defaultEndpointGCTimeout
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

func (e *Endpoint) failed(h *ConnectionHandle, m types.Message, c Code) {
	if h != nil {
		if receiver, ok := h.GetConnector().(interface {
			OnReceiveForwardResponse(*ConnectionHandle, *types.Message, Code)
		}); ok {
			if owner := e.GetOwner(); owner != nil {
				m.DirectSourceID = owner.GetId()
			}
			receiver.OnReceiveForwardResponse(h, &m, c)
			return
		}
	}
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
		e.failed(nil, *msg, Closing)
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
		if len(e.queue) != 0 {
			// A tick may have consumed the new message's wakeup while sending was true.
			defer e.reschedule()
		}
		if code != InvalidID && code != NoConnection {
			e.mu.Unlock()
			if code != OK {
				e.failed(h, *msg, code)
			}
			return code
		}
		if e.closed {
			e.mu.Unlock()
			e.failed(h, *msg, Closing)
			return Closing
		}
	}
	size := uint64(len(msg.Data))
	if e.maxCount > 0 && uint64(e.pendingCount()) >= e.maxCount || e.maxBytes > 0 && (size > e.maxBytes || e.bytes > e.maxBytes-size) {
		e.mu.Unlock()
		e.failed(h, *msg, BufferLimit)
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
		// Detach before callbacks to avoid a second delivery during Reset, but keep the buffer charged.
		e.retryBytes = uint64(len(item.msg.Data))
		e.mu.Unlock()
		code := NodeTimeout
		if send {
			sent++
			code = h.Connector.OnSendForwardRequest(h, &item.msg)
		}
		if code != OK {
			e.failed(h, item.msg, code)
		}
		count++
		e.mu.Lock()
		e.bytes -= e.retryBytes
		e.retryBytes = 0
	}
	e.sending = false
	e.mu.Unlock()
	e.reschedule()
	return count
}

func (e *Endpoint) CancelPendingMessages() {
	e.mu.Lock()
	q := e.queue
	h := e.ready()
	e.queue = nil
	e.bytes = e.retryBytes
	e.mu.Unlock()
	e.reschedule()
	if h != nil {
		for _, p := range q {
			e.failed(h, p.msg, Closing)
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
	return e.pendingCount()
}

func (e *Endpoint) pendingCount() int {
	if e.retryBytes > 0 {
		return len(e.queue) + 1
	}
	return len(e.queue)
}

func (e *Endpoint) SetOnUpdateDiscovery(fn func(*etcdcli.EtcdDiscoveryNode)) {
	e.mu.Lock()
	e.onUpdateDiscovery = fn
	e.mu.Unlock()
}

// SetOnConnect installs the initial dial and discovery-driven retries. An
// existing handle owns its own reconnect policy, even while it is unready.
func (e *Endpoint) SetOnConnect(fn func(*Endpoint, *etcdcli.EtcdDiscoveryNode)) {
	e.mu.Lock()
	e.onConnect = fn
	e.mu.Unlock()
}

func (e *Endpoint) now() time.Time {
	if owner := e.GetOwner(); owner != nil {
		return owner.GetSysNow()
	}
	return time.Now()
}

func (e *Endpoint) UpdateDiscovery(n *etcdcli.EtcdDiscoveryNode) {
	e.StageDiscovery(n)
	e.FlushDiscovery()
}

// HasAppliedDiscovery checks a versioned watch record against the last applied label policy.
func (e *Endpoint) HasAppliedDiscovery(n *etcdcli.EtcdDiscoveryNode, name string, version etcdcli.EtcdDataVersion, labelsHash uint64) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.discovery == n && e.appliedName == name && e.appliedVersion == version && e.appliedInheritedLabelsHash == labelsHash
}

// StageDiscovery updates the node while the caller maintains its endpoint indexes.
// Call FlushDiscovery after releasing the index lock.
func (e *Endpoint) StageDiscovery(n *etcdcli.EtcdDiscoveryNode) {
	var currentInheritedHash uint64
	if owner, ok := e.GetOwner().(interface{ GetBusInheritedLabelsHash() uint64 }); ok {
		currentInheritedHash = owner.GetBusInheritedLabelsHash()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}
	sameNode := e.discovery == n
	e.discovery = n
	if n == nil {
		e.appliedID, e.appliedName = 0, ""
		e.appliedVersion = etcdcli.EtcdDataVersion{}
		e.appliedInheritedLabelsHash = 0
		e.notifyPending = false
		return
	}
	// A node can be republished in place before the old handle is closed.
	// Keep the bound identity for cancellation and name-only notifications.
	id, name, ver, _ := n.GetRoutingKey()
	if id != 0 || e.appliedName != name {
		e.appliedID = id
	}
	e.appliedName = name
	if sameNode && (ver != (etcdcli.EtcdDataVersion{}) || e.notifying) &&
		e.appliedVersion == ver &&
		e.appliedInheritedLabelsHash == currentInheritedHash {
		return
	}
	e.appliedVersion = ver
	e.appliedInheritedLabelsHash = currentInheritedHash
	e.notifyPending = e.onUpdateDiscovery != nil || e.onConnect != nil
}

// FlushDiscovery serializes callbacks and coalesces reentrant updates to the latest node.
func (e *Endpoint) FlushDiscovery() {
	e.mu.Lock()
	if e.notifying || !e.notifyPending || e.closed {
		e.mu.Unlock()
		return
	}
	e.notifying = true
	defer func() {
		e.notifying = false
		e.mu.Unlock()
	}()
	for e.notifyPending && !e.closed {
		e.notifyPending = false
		n := e.discovery
		if hook := e.onUpdateDiscovery; hook != nil {
			e.mu.Unlock()
			func() {
				defer e.mu.Lock()
				hook(n)
			}()
		}
		// A reentrant hook can remove the endpoint, attach a handle or
		// publish a replacement. Only dial for the latest pending record.
		if connect := e.onConnect; connect != nil && !e.closed && !e.notifyPending && e.discovery == n && len(e.handles) == 0 {
			e.mu.Unlock()
			func() {
				defer e.mu.Lock()
				connect(e, n)
			}()
		}
	}
}

func (e *Endpoint) GetDiscovery() *etcdcli.EtcdDiscoveryNode {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.discovery
}

func (e *Endpoint) GetID() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.appliedID
}

func (e *Endpoint) GetName() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.appliedName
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
	temporary := false
	i := slices.Index(e.handles, h)
	if i >= 0 {
		e.handles = slices.Delete(e.handles, i, i+1)
		h.endpoint.CompareAndSwap(e, nil)
		if len(e.handles) == 0 {
			// An anonymous command endpoint has no index through which it
			// could be reused. Release its queue and wakeup with its last handle.
			temporary = e.discovery != nil && e.appliedID == 0 && e.appliedName == ""
			if temporary {
				e.closed = true
			} else {
				e.gc = e.now().Add(e.gcTimeout)
			}
		}
	}
	e.mu.Unlock()
	if i >= 0 {
		if temporary {
			e.CancelPendingMessages()
		} else {
			e.reschedule()
		}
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
