package modules

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/atframework/libatapp-go/etcdcli"
	pb "github.com/atframework/libatapp-go/protocol/atframe"
)

type subscription[T any] struct {
	callback func(T)
	active   atomic.Bool
}
type callbacks[T any] struct {
	mu      sync.Mutex
	entries []*subscription[T]
}

func (c *callbacks[T]) add(fn func(T)) func() {
	if fn == nil {
		return func() {}
	}
	entry := &subscription[T]{callback: fn}
	entry.active.Store(true)
	c.mu.Lock()
	c.entries = append(c.entries, entry)
	c.mu.Unlock()
	return func() {
		if !entry.active.Swap(false) {
			return
		}
		c.mu.Lock()
		c.entries = slices.DeleteFunc(c.entries, func(s *subscription[T]) bool { return s == entry })
		c.mu.Unlock()
	}
}
func (c *callbacks[T]) notify(value T) {
	c.mu.Lock()
	entries := slices.Clone(c.entries)
	c.mu.Unlock()
	for _, s := range entries {
		if s.active.Load() {
			s.callback(value)
		}
	}
}

type NodeEvent struct {
	Type etcdcli.EtcdWatchEvent
	Node *etcdcli.EtcdDiscoveryNode
}
type TopologyEvent struct {
	Type    etcdcli.EtcdWatchEvent
	Info    *pb.AtappTopologyInfo
	Version etcdcli.EtcdDataVersion
}
type discoveryEvents struct {
	nodes                                                          callbacks[NodeEvent]
	peers                                                          callbacks[TopologyEvent]
	beforeDiscovery, afterDiscovery, beforeTopology, afterTopology callbacks[*ServiceDiscoveryModule]
}

func (m *ServiceDiscoveryModule) AddOnNodeDiscoveryEvent(fn func(NodeEvent)) func() {
	return m.events.nodes.add(fn)
}
func (m *ServiceDiscoveryModule) AddOnTopologyInfoEvent(fn func(TopologyEvent)) func() {
	return m.events.peers.add(fn)
}
func (m *ServiceDiscoveryModule) AddOnLoadDiscoverySnapshot(fn func(*ServiceDiscoveryModule)) func() {
	return m.events.beforeDiscovery.add(fn)
}
func (m *ServiceDiscoveryModule) AddOnDiscoverySnapshotLoaded(fn func(*ServiceDiscoveryModule)) func() {
	return m.events.afterDiscovery.add(fn)
}
func (m *ServiceDiscoveryModule) AddOnLoadTopologySnapshot(fn func(*ServiceDiscoveryModule)) func() {
	return m.events.beforeTopology.add(fn)
}
func (m *ServiceDiscoveryModule) AddOnTopologySnapshotLoaded(fn func(*ServiceDiscoveryModule)) func() {
	return m.events.afterTopology.add(fn)
}
func (m *ServiceDiscoveryModule) hasSnapshot(slot snapshotSlot) bool {
	c := m.GetClusterContext()
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.snapshots[slot]) != 0
}
func (m *ServiceDiscoveryModule) HasDiscoverySnapshot() bool {
	return m.hasSnapshot(snapshotSlotDiscovery)
}
func (m *ServiceDiscoveryModule) HasTopologySnapshot() bool {
	return m.hasSnapshot(snapshotSlotTopology)
}
func (m *ServiceDiscoveryModule) GetGlobalDiscovery() *etcdcli.EtcdDiscoverySet { return &m.nodes }
