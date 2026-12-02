package connectors

import (
	"sync"

	"github.com/atframework/libatapp-go/etcdcli"
	types "github.com/atframework/libatapp-go/types"
)

type ConnectorLoopback struct {
	mu                        sync.Mutex
	queue                     []types.Message
	maxCount, maxBytes, bytes uint64
	closed                    bool
}

func (*ConnectorLoopback) Name() string                    { return "atapp::connector.loopback" }
func (c *ConnectorLoopback) OnStartListen(string) Code     { return OK }
func (c *ConnectorLoopback) GetSupportProtocols() []string { return []string{"loopback"} }
func (c *ConnectorLoopback) OnStartConnect(_ *etcdcli.EtcdDiscoveryNode, _ *Endpoint, _ string, h *ConnectionHandle) (Code, bool) {
	h.SetReady(true)
	return OK, true
}
func (c *ConnectorLoopback) OnCloseConnection(h *ConnectionHandle) { h.SetReady(false) }
func (c *ConnectorLoopback) OnSendForwardRequest(h *ConnectionHandle, msg *types.Message) Code {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return Closing
	}
	if h == nil {
		return NotInitialized
	}
	if msg == nil {
		return Code(-1)
	}
	if len(msg.Data) == 0 {
		return OK
	}
	size := uint64(len(msg.Data))
	if c.maxCount > 0 && uint64(len(c.queue)) >= c.maxCount || c.maxBytes > 0 && (size > c.maxBytes || c.bytes > c.maxBytes-size) {
		return BufferLimit
	}
	c.bytes += size
	c.queue = append(c.queue, cloneMessage(*msg))
	return OK
}
func (c *ConnectorLoopback) Process(maxCount int, fn func(types.Message)) int {
	c.mu.Lock()
	n := len(c.queue)
	if maxCount > 0 {
		n = min(n, maxCount)
	}
	batch := c.queue[:n:n]
	for _, m := range batch {
		c.bytes -= uint64(len(m.Data))
	}
	c.queue = c.queue[n:]
	if len(c.queue) == 0 {
		c.queue = nil
	}
	c.mu.Unlock()
	for i := range batch {
		if fn != nil {
			fn(batch[i])
		}
		batch[i] = types.Message{}
	}
	return n
}
func (c *ConnectorLoopback) Close() {
	c.mu.Lock()
	c.closed = true
	c.queue = nil
	c.bytes = 0
	c.mu.Unlock()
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
