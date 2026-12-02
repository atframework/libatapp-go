package libatapp_types

import (
	"sync"
	"unsafe"
)

// PrivateData holds the application-owned value on a discovery node or connection handle.
type PrivateData struct {
	mu      sync.RWMutex
	number  uint64
	pointer unsafe.Pointer
}

func (n *PrivateData) SetPrivateDataU64(value uint64) {
	n.mu.Lock()
	n.number = value
	n.pointer = nil
	n.mu.Unlock()
}
func (n *PrivateData) GetPrivateDataU64() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.number
}
func (n *PrivateData) SetPrivateDataI64(value int64)    { n.SetPrivateDataU64(uint64(value)) }
func (n *PrivateData) GetPrivateDataI64() int64         { return int64(n.GetPrivateDataU64()) }
func (n *PrivateData) SetPrivateDataUPtr(value uintptr) { n.SetPrivateDataU64(uint64(value)) }
func (n *PrivateData) GetPrivateDataUPtr() uintptr      { return uintptr(n.GetPrivateDataU64()) }

// Keep a Go pointer reachable for the entire lifetime of its registration.
func (n *PrivateData) SetPrivateDataPtr(value unsafe.Pointer) {
	n.mu.Lock()
	n.pointer = value
	n.number = uint64(uintptr(value))
	n.mu.Unlock()
}
func (n *PrivateData) GetPrivateDataPtr() unsafe.Pointer {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.pointer
}

func (n *PrivateData) SetPrivateDataIPtr(value int) { n.SetPrivateDataI64(int64(value)) }
func (n *PrivateData) GetPrivateDataIPtr() int      { return int(n.GetPrivateDataI64()) }
