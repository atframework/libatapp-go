package connectors

import (
	"container/heap"
	types "github.com/atframework/libatapp-go/types"
	"sync"
	"time"
)

type endpointWake struct {
	ep    *Endpoint
	at    time.Time
	index int
}

type wakeHeap []*endpointWake

func (h wakeHeap) Len() int           { return len(h) }
func (h wakeHeap) Less(i, j int) bool { return h[i].at.Before(h[j].at) }
func (h wakeHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *wakeHeap) Push(v any) {
	w := v.(*endpointWake)
	w.index = len(*h)
	*h = append(*h, w)
}
func (h *wakeHeap) Pop() any {
	last := len(*h) - 1
	w := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return w
}

// EndpointWaker tracks the earliest pending message or GC deadline per endpoint.
func NewEndpointWaker(owner types.AppImpl) *EndpointWaker { return &EndpointWaker{owner: owner} }

type EndpointWaker struct {
	owner   types.AppImpl
	mu      sync.Mutex
	queue   wakeHeap
	entries map[*Endpoint]*endpointWake
}

func (e *Endpoint) reschedule() {
	w := e.waker
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	e.mu.Lock()
	var at time.Time
	if !e.closed {
		if len(e.handles) == 0 {
			at = e.gc
		}
		if !e.wake.IsZero() && (at.IsZero() || e.wake.Before(at)) {
			at = e.wake
		}
		if len(e.queue) > 0 {
			t := e.queue[0].expires
			if e.ready() != nil {
				t = time.Now()
			}
			if at.IsZero() || t.Before(at) {
				at = t
			}
		}
	}
	e.mu.Unlock()
	item := w.entries[e]
	if at.IsZero() {
		if item != nil {
			heap.Remove(&w.queue, item.index)
			delete(w.entries, e)
		}
		return
	}
	if item != nil {
		if !item.at.Equal(at) {
			item.at = at
			heap.Fix(&w.queue, item.index)
		}
		return
	}
	if w.entries == nil {
		w.entries = make(map[*Endpoint]*endpointWake)
	}
	item = &endpointWake{ep: e, at: at}
	w.entries[e] = item
	heap.Push(&w.queue, item)
}

// PopDue detaches the current batch so callbacks can schedule another wakeup.
func (w *EndpointWaker) PopDue(now time.Time) []*Endpoint {
	w.mu.Lock()
	defer w.mu.Unlock()
	var due []*Endpoint
	for len(w.queue) > 0 && !now.Before(w.queue[0].at) {
		item := heap.Pop(&w.queue).(*endpointWake)
		delete(w.entries, item.ep)
		item.ep.mu.Lock()
		if !item.ep.wake.After(now) {
			item.ep.wake = time.Time{}
		}
		item.ep.mu.Unlock()
		due = append(due, item.ep)
	}
	return due
}
