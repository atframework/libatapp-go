package connectors

import (
	"maps"

	bt "github.com/atframework/libatbus-go/types"
)

// topologyView serializes access to the event loop's registry. User callbacks run without the connector lock.
type topologyView struct{ c *ConnectorAtbus }
type peerView struct {
	topologyView
	id bt.BusIdType
}

func (c *ConnectorAtbus) GetTopologyRegistry() bt.TopologyRegistry {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.node == nil || c.node.GetTopologyRegistry() == nil {
		return nil
	}
	return topologyView{c}
}
func (v topologyView) with(fn func(bt.TopologyRegistry)) {
	v.c.mu.Lock()
	defer v.c.mu.Unlock()
	if v.c.node != nil {
		if reg := v.c.node.GetTopologyRegistry(); reg != nil {
			fn(reg)
		}
	}
}
func (v topologyView) peer(p bt.TopologyPeer) bt.TopologyPeer {
	if p == nil {
		return nil
	}
	return peerView{v, p.GetBusId()}
}
func (v topologyView) GetPeer(id bt.BusIdType) (p bt.TopologyPeer) {
	v.with(func(r bt.TopologyRegistry) { p = v.peer(r.GetPeer(id)) })
	return
}
func (v topologyView) RemovePeer(id bt.BusIdType) {
	v.with(func(r bt.TopologyRegistry) { r.RemovePeer(id) })
}
func (v topologyView) UpdatePeer(id, up bt.BusIdType, d *bt.TopologyData) (ok bool) {
	if d != nil {
		copy := *d
		copy.Labels = maps.Clone(d.Labels)
		d = &copy
	}
	v.with(func(r bt.TopologyRegistry) { ok = r.UpdatePeer(id, up, d) })
	return
}
func (v topologyView) GetRelation(from, to bt.BusIdType) (rel bt.TopologyRelationType, next bt.TopologyPeer) {
	v.with(func(r bt.TopologyRegistry) { raw, peer := r.GetRelation(from, to); rel, next = raw, v.peer(peer) })
	return
}
func (v topologyView) CheckPolicy(rule *bt.TopologyPolicyRule, from, to *bt.TopologyData) (ok bool) {
	v.with(func(r bt.TopologyRegistry) { ok = r.CheckPolicy(rule, from, to) })
	return
}
func visitPeers(list []bt.TopologyPeer, fn func(bt.TopologyPeer) bool) bool {
	if fn != nil {
		for _, peer := range list {
			if !fn(peer) {
				return false
			}
		}
	}
	return true
}
func (v topologyView) ForeachPeer(fn func(bt.TopologyPeer) bool) bool {
	var list []bt.TopologyPeer
	v.with(func(r bt.TopologyRegistry) {
		r.ForeachPeer(func(p bt.TopologyPeer) bool { list = append(list, v.peer(p)); return true })
	})
	return visitPeers(list, fn)
}
func (p peerView) GetBusId() bt.BusIdType { return p.id }
func (p peerView) withPeer(fn func(bt.TopologyPeer)) {
	p.with(func(r bt.TopologyRegistry) {
		if peer := r.GetPeer(p.id); peer != nil {
			fn(peer)
		}
	})
}
func (p peerView) GetUpstream() (up bt.TopologyPeer) {
	p.withPeer(func(t bt.TopologyPeer) { up = p.peer(t.GetUpstream()) })
	return
}
func (p peerView) GetTopologyData() (out *bt.TopologyData) {
	p.withPeer(func(t bt.TopologyPeer) {
		if d := t.GetTopologyData(); d != nil {
			copy := *d
			copy.Labels = maps.Clone(d.Labels)
			out = &copy
		}
	})
	return
}
func (p peerView) ContainsDownstream(id bt.BusIdType) (ok bool) {
	p.withPeer(func(t bt.TopologyPeer) { ok = t.ContainsDownstream(id) })
	return
}
func (p peerView) ForeachDownstream(fn func(bt.TopologyPeer) bool) bool {
	var list []bt.TopologyPeer
	p.withPeer(func(t bt.TopologyPeer) {
		t.ForeachDownstream(func(d bt.TopologyPeer) bool { list = append(list, p.peer(d)); return true })
	})
	return visitPeers(list, fn)
}
func (c *ConnectorAtbus) GetTopologyPolicyRule() bt.TopologyPolicyRule {
	c.mu.Lock()
	defer c.mu.Unlock()
	return topologyPolicy(c.conf)
}
