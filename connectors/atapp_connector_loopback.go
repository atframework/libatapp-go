package connectors

import (
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/atframework/libatapp-go/etcdcli"
	types "github.com/atframework/libatapp-go/types"
)

const defaultLoopbackBatchSize = 1000

type ConnectorLoopback struct {
	mu                        sync.Mutex
	handles                   map[*ConnectionHandle]struct{}
	queue                     []types.Message
	maxCount, maxBytes, bytes uint64
	processing                bool
	closed                    atomic.Bool
	completed                 atomic.Int64 // Completed callbacks not yet removed from the queue.
}

func (*ConnectorLoopback) Name() string                    { return connectorNameLoopback }
func (c *ConnectorLoopback) OnStartListen(string) Code     { return OK }
func (c *ConnectorLoopback) GetSupportProtocols() []string { return []string{SchemeLoopback} }
func (c *ConnectorLoopback) OnStartConnect(_ *etcdcli.EtcdDiscoveryNode, _ *Endpoint, _ string, h *ConnectionHandle) (Code, bool) {
	if h == nil {
		return OK, false
	}
	c.mu.Lock()
	if c.closed.Load() || h.IsClosing() {
		c.mu.Unlock()
		return Closing, false
	}
	if c.handles == nil {
		c.handles = make(map[*ConnectionHandle]struct{})
	}
	c.handles[h] = struct{}{}
	h.SetPrivateDataUPtr(uintptr(unsafe.Pointer(h)))
	c.mu.Unlock()
	h.SetReady(true)
	return OK, true
}
func (c *ConnectorLoopback) OnCloseConnection(h *ConnectionHandle) {
	c.mu.Lock()
	delete(c.handles, h)
	c.mu.Unlock()
	h.SetReady(false)
}
func (c *ConnectorLoopback) OnSendForwardRequest(h *ConnectionHandle, msg *types.Message) Code {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return Closing
	}
	if h == nil {
		return NotInitialized
	}
	if msg == nil {
		return InvalidParams
	}
	if len(msg.Data) == 0 {
		return OK
	}
	size := uint64(len(msg.Data))
	if c.processing && (c.maxCount > 0 || c.maxBytes > 0) && c.completed.Load() != 0 {
		c.releaseCompleted(int(c.completed.Swap(0)))
	}
	if c.maxCount > 0 && uint64(len(c.queue)) >= c.maxCount || c.maxBytes > 0 && (size > c.maxBytes || c.bytes > c.maxBytes-size) {
		return BufferLimit
	}
	c.bytes += size
	c.queue = append(c.queue, cloneMessage(*msg))
	return OK
}

// releaseCompleted runs under mu. Only the prefix whose callbacks returned can be reclaimed.
func (c *ConnectorLoopback) releaseCompleted(n int) {
	if n == len(c.queue) {
		c.queue = nil
		c.bytes = 0
		return
	}
	for i := range n {
		c.bytes -= uint64(len(c.queue[i].Data))
	}
	clear(c.queue[:n])
	c.queue = c.queue[n:]
}

func (c *ConnectorLoopback) Process(maxCount int, fn func(types.Message)) int {
	c.mu.Lock()
	if c.processing || len(c.queue) == 0 {
		c.mu.Unlock()
		return 0
	}
	if maxCount <= 0 {
		maxCount = defaultLoopbackBatchSize
	}
	// Keep the original prefix stable while callbacks and concurrent senders append to the tail.
	batch := c.queue[:min(len(c.queue), maxCount)]
	if fn == nil {
		c.releaseCompleted(len(batch))
		c.mu.Unlock()
		return len(batch)
	}
	c.processing = true
	c.mu.Unlock()
	n := 0
	defer func() {
		c.mu.Lock()
		remaining := n
		if len(batch) > 1 {
			remaining = int(c.completed.Swap(0))
		}
		if !c.closed.Load() {
			c.releaseCompleted(remaining)
		}
		c.processing = false
		c.mu.Unlock()
	}()
	for n < len(batch) && !c.closed.Load() {
		fn(batch[n])
		n++
		if len(batch) > 1 {
			c.completed.Add(1)
		}
	}
	return n
}

func (c *ConnectorLoopback) Close() {
	c.mu.Lock()
	c.closed.Store(true)
	handles := c.handles
	c.handles = nil
	c.queue = nil
	c.bytes = 0
	c.mu.Unlock()
	for h := range handles {
		h.Close()
	}
}

func (c *ConnectorLoopback) SetBufferLimits(count, size uint64) {
	c.mu.Lock()
	c.maxCount = count
	c.maxBytes = size
	c.mu.Unlock()
}

func (*ConnectorLoopback) GetAddressType(string) AddressType {
	return AddressDuplex | AddressLocalHost | AddressLocalProcess
}
