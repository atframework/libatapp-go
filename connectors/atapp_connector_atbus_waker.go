package connectors

import (
	"container/heap"
	"time"
)

const unscheduledPeerIndex = -1

// A bus ID indexes its logical handles and the handles using it as a proxy.
// All of them share a single wakeup for retry or topology expiry.
type busPeer struct {
	id                    uint64
	targets               map[*ConnectionHandle]*busRoute
	topologyUpstreamBusID uint64
	// Like C++ proxy_for_bus_id, count each downstream ID once even with multiple handles.
	proxyForBusID map[uint64]map[*ConnectionHandle]*busRoute
	lostUntil     time.Time
	at            time.Time
	index         int
}

type busWakeHeap []*busPeer

func (q busWakeHeap) Len() int           { return len(q) }
func (q busWakeHeap) Less(i, j int) bool { return q[i].at.Before(q[j].at) }
func (q busWakeHeap) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
	q[i].index, q[j].index = i, j
}
func (q *busWakeHeap) Push(v any) {
	p := v.(*busPeer)
	p.index = len(*q)
	*q = append(*q, p)
}
func (q *busWakeHeap) Pop() any {
	last := len(*q) - 1
	p := (*q)[last]
	(*q)[last] = nil
	*q = (*q)[:last]
	p.index = unscheduledPeerIndex
	return p
}

func (c *ConnectorAtbus) track(id uint64, h *ConnectionHandle, r *busRoute) {
	p := c.peers[id]
	if p == nil {
		if c.peers == nil {
			c.peers = make(map[uint64]*busPeer)
		}
		p = &busPeer{id: id, index: unscheduledPeerIndex}
		c.peers[id] = p
	}
	if id == h.TargetID {
		if p.targets == nil {
			p.targets = make(map[*ConnectionHandle]*busRoute)
		}
		p.targets[h] = r
		return
	}
	if p.proxyForBusID == nil {
		p.proxyForBusID = make(map[uint64]map[*ConnectionHandle]*busRoute)
	}
	if p.proxyForBusID[h.TargetID] == nil {
		p.proxyForBusID[h.TargetID] = make(map[*ConnectionHandle]*busRoute)
	}
	p.proxyForBusID[h.TargetID][h] = r
}

func (c *ConnectorAtbus) untrack(id uint64, h *ConnectionHandle) {
	p := c.peers[id]
	if p == nil {
		return
	}
	if id == h.TargetID {
		delete(p.targets, h)
	} else {
		group := p.proxyForBusID[h.TargetID]
		delete(group, h)
		if len(group) == 0 {
			delete(p.proxyForBusID, h.TargetID)
		}
	}
	if len(p.targets) == 0 && len(p.proxyForBusID) == 0 {
		if p.index > unscheduledPeerIndex {
			heap.Remove(&c.wakes, p.index)
		}
		delete(c.peers, id)
	}
}

func (p *busPeer) routes(yield func(*ConnectionHandle, *busRoute) bool) {
	if p == nil {
		return
	}
	for h, r := range p.targets {
		if !yield(h, r) {
			return
		}
	}
	p.proxyRoutes(yield)
}

func (p *busPeer) proxyRoutes(yield func(*ConnectionHandle, *busRoute) bool) {
	for _, group := range p.proxyForBusID {
		for h, r := range group {
			if !yield(h, r) {
				return
			}
		}
	}
}

func (c *ConnectorAtbus) lostUntil(id uint64) time.Time {
	if p := c.peers[id]; p != nil {
		return p.lostUntil
	}
	return time.Time{}
}

func (c *ConnectorAtbus) schedule(id uint64) {
	p := c.peers[id]
	if p == nil {
		return
	}
	at := p.lostUntil
	if d := c.dials[id]; d != nil && !d.next.IsZero() && (at.IsZero() || d.next.Before(at)) {
		at = d.next
	}
	if at.IsZero() {
		if p.index > unscheduledPeerIndex {
			heap.Remove(&c.wakes, p.index)
		}
	} else if p.index <= unscheduledPeerIndex {
		p.at = at
		heap.Push(&c.wakes, p)
	} else if !p.at.Equal(at) {
		p.at = at
		heap.Fix(&c.wakes, p.index)
	}
}

func (c *ConnectorAtbus) wakePeer(id uint64) {
	for h, r := range c.peers[id].routes {
		c.wakeRoute(h, r)
	}
}

func (c *ConnectorAtbus) wakeRoute(h *ConnectionHandle, r *busRoute) {
	if !r.queued {
		r.queued = true
		c.pending = append(c.pending, h)
	}
}

func (c *ConnectorAtbus) wakeDue(now time.Time) {
	for len(c.wakes) != 0 && !c.wakes[0].at.After(now) {
		p := heap.Pop(&c.wakes).(*busPeer)
		c.wakePeer(p.id)
	}
}
